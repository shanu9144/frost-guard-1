"""Entrypoint for the FrostGuard telemetry simulator.

Startup
    * Validates every required environment variable (fail fast).
    * Starts a lightweight health/readiness HTTP endpoint for Kubernetes probes.

Runtime
    * Streams generated telemetry to Kafka keyed by ``vehicle_id``.

Shutdown
    * Handles SIGTERM/SIGINT, stops emitting new events, flushes and closes
      the producer, then stops the health server.
"""

from __future__ import annotations

import json
import logging
import signal
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Optional

from .config import Config, ConfigError, load_config
from .generator import ScenarioGenerator
from .producer import TelemetryProducer

logger = logging.getLogger("frostguard.simulator")


# ---------------------------------------------------------------------------
# Health endpoint (liveness / readiness)
# ---------------------------------------------------------------------------
class _HealthState:
    def __init__(self) -> None:
        self.ready = False
        self.confirmed = 0
        self.failed = 0
        self.lock = threading.Lock()

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "status": "ok" if self.ready else "starting",
                "ready": self.ready,
                "confirmed": self.confirmed,
                "failed": self.failed,
            }


class _HealthHandler(BaseHTTPRequestHandler):
    state: _HealthState = None  # injected

    def do_GET(self) -> None:  # noqa: N802 - stdlib naming
        if self.path in ("/health", "/healthz", "/ready", "/readyz"):
            body = json.dumps(self.state.snapshot()).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, *args) -> None:  # silence default stderr logging
        return


def start_health_server(port: int, state: _HealthState) -> HTTPServer:
    handler = type("_BoundHealthHandler", (_HealthHandler,), {"state": state})
    server = HTTPServer(("0.0.0.0", port), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True, name="health")
    thread.start()
    logger.info("health endpoint listening on :%d", port)
    return server


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------
class SimulatorRunner:
    """Owns the emit loop and coordinates graceful shutdown."""

    def __init__(
        self,
        config: Config,
        generator: ScenarioGenerator,
        producer: TelemetryProducer,
        state: _HealthState,
    ):
        self.config = config
        self.generator = generator
        self.producer = producer
        self.state = state
        self._stop = threading.Event()
        self._inject_interval = False  # disabled by default; tests may enable

    def request_stop(self, *_args) -> None:
        logger.info("stop requested; draining in-flight messages")
        self._stop.set()

    def run(self, max_events: Optional[int] = None) -> int:
        """Stream events until stopped or ``max_events`` are published."""
        published = 0
        try:
            for event in self.generator.stream():
                if self._stop.is_set():
                    break
                payload = event.to_dict()
                self.producer.publish(event.vehicle_id, payload)
                published += 1
                with self.state.lock:
                    self.state.confirmed = self.producer.confirmed
                    self.state.failed = self.producer.failed
                if max_events is not None and published >= max_events:
                    break
            self.state.ready = True
        except Exception as exc:  # pragma: no cover - surfaced to operator
            logger.error("emit loop failed: %s", exc)
            raise
        return published

    def shutdown(self) -> None:
        self.producer.shutdown()


def _configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level, logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def main(argv: Optional[list] = None) -> int:
    try:
        config = load_config()
    except ConfigError as exc:
        # Fail fast with a clear, credential-free error.
        print(f"configuration error: {exc}", file=sys.stderr)
        return 2

    _configure_logging(config.log_level)
    logger.info("starting frostguard simulator: %s", config.safe_summary())

    state = _HealthState()
    server = start_health_server(config.health_port, state)

    generator = ScenarioGenerator(config)
    try:
        producer = TelemetryProducer(config)
    except Exception as exc:  # pragma: no cover - connection/runtime failure
        logger.error("failed to initialise Kafka producer: %s", exc)
        server.shutdown()
        return 3

    runner = SimulatorRunner(config, generator, producer, state)
    signal.signal(signal.SIGTERM, runner.request_stop)
    signal.signal(signal.SIGINT, runner.request_stop)

    try:
        published = runner.run()
        logger.info("emitted %d events", published)
    finally:
        runner.shutdown()
        server.shutdown()
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
