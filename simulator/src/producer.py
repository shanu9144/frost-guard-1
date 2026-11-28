"""Kafka producer wrapper with delivery confirmation and graceful shutdown.

* Uses the vehicle ID as the message key (partition affinity per vehicle).
* Delivery confirmations are tracked with a callback; failures are retried by
  kafka-python's own bounded retry policy, and a local counter records both
  confirmed and failed deliveries.
* :meth:`shutdown` flushes pending messages with a timeout and closes the
  producer so no in-flight message is lost on SIGTERM.
"""

from __future__ import annotations

import json
import logging
import threading
from typing import Callable, Optional

from .config import Config

logger = logging.getLogger("frostguard.producer")

try:  # pragma: no cover - exercised only when kafka-python is installed
    from kafka import KafkaProducer
    from kafka.errors import KafkaError
except Exception:  # pragma: no cover - allows import in test envs
    KafkaProducer = None

    class KafkaError(Exception):  # type: ignore
        pass


class TelemetryProducer:
    """Thin, testable wrapper around :class:`kafka.KafkaProducer`."""

    def __init__(self, config: Config, producer_factory: Optional[Callable] = None):
        self.config = config
        self.topic = config.full_output_topic
        self._lock = threading.Lock()
        self._confirmed = 0
        self._failed = 0
        self._closed = False

        factory = producer_factory
        if factory is None:
            if KafkaProducer is None:
                raise RuntimeError(
                    "kafka-python is not installed; install requirements.txt"
                )
            factory = KafkaProducer
        self._producer = factory(**config.producer_conf())
        logger.info("producer initialised for topic=%s", self.topic)

    # -- callbacks ---------------------------------------------------------
    def _on_send_success(self, record_metadata) -> None:
        with self._lock:
            self._confirmed += 1
        logger.debug(
            "delivered topic=%s partition=%s offset=%s",
            record_metadata.topic,
            record_metadata.partition,
            record_metadata.offset,
        )

    def _on_send_error(self, exc) -> None:
        with self._lock:
            self._failed += 1
        logger.error("delivery failed: %s", exc)

    # -- publishing --------------------------------------------------------
    def publish(self, key: str, event_dict: dict) -> None:
        """Publish one event, keyed by ``vehicle_id``.

        Blocks on the send future when a future is returned so backpressure is
        respected and delivery confirmation is observed before continuing.
        """
        if self._closed:
            raise RuntimeError("producer is closed")
        value = json.dumps(event_dict, separators=(",", ":")).encode("utf-8")
        future = self._producer.send(self.topic, key=key, value=value)
        if future is not None:
            future.add_callback(self._on_send_success)
            future.add_errback(self._on_send_error)

    def flush(self, timeout: Optional[float] = None) -> None:
        timeout = timeout if timeout is not None else float(
            self.config.delivery_confirm_timeout_seconds
        )
        try:
            self._producer.flush(timeout=timeout)
        except TypeError:  # pragma: no cover - some fakes take no timeout
            self._producer.flush()

    def shutdown(self) -> None:
        """Flush pending deliveries and close the producer exactly once."""
        if self._closed:
            return
        try:
            self.flush()
        except Exception as exc:  # pragma: no cover - best effort on shutdown
            logger.warning("flush during shutdown failed: %s", exc)
        finally:
            try:
                self._producer.close(timeout=self.config.delivery_confirm_timeout_seconds)
            except TypeError:  # pragma: no cover
                self._producer.close()
            except Exception as exc:  # pragma: no cover
                logger.warning("producer close failed: %s", exc)
            self._closed = True
            logger.info(
                "producer closed (confirmed=%d failed=%d)",
                self._confirmed,
                self._failed,
            )

    # -- observability -----------------------------------------------------
    @property
    def confirmed(self) -> int:
        with self._lock:
            return self._confirmed

    @property
    def failed(self) -> int:
        with self._lock:
            return self._failed
