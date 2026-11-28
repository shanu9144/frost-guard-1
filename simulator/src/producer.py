"""Kafka producer wrapper with delivery confirmation and graceful shutdown.

Built on **confluent-kafka** (librdkafka). Key API differences from the
previously used kafka-python client, all handled here:

* :meth:`Producer.produce` is non-blocking and takes a ``callback=``; the
  callback receives ``(err, msg)`` where a truthy ``err`` is a failure.
* Delivery results are only served while the client is polled. ``poll(0)`` is
  called after each ``produce`` so callbacks fire promptly and the local queue
  applies backpressure instead of growing unbounded.
* ``flush()`` takes **no** per-call timeout — the delivery deadline is
  governed by ``delivery.timeout.ms`` (see :meth:`Config.producer_conf`).
* ``close()`` takes no timeout argument.
* No serializer hooks: values and keys are handed over as UTF-8 ``bytes``.

Behaviour preserved: the vehicle ID is the message key (partition affinity per
vehicle), delivery confirmations are counted, and :meth:`shutdown` flushes
pending messages and closes the producer exactly once so nothing in flight is
lost on SIGTERM.
"""

from __future__ import annotations

import json
import logging
import threading
from typing import Callable, Optional

from .config import Config

logger = logging.getLogger("frostguard.producer")

try:  # pragma: no cover - exercised only when confluent-kafka is installed
    from confluent_kafka import Producer

    _KAFKA_IMPORT_ERROR: Optional[BaseException] = None
except Exception as _exc:  # pragma: no cover - allows import in test envs
    Producer = None
    # Keep the *real* import failure so __init__ can report it verbatim
    # instead of a misleading "not installed" message.
    _KAFKA_IMPORT_ERROR = _exc


def _msg_field(msg, name):
    """Read a field from a confluent-kafka Message (attr or accessor)."""
    value = getattr(msg, name, None)
    return value() if callable(value) else value


class TelemetryProducer:
    """Thin, testable wrapper around :class:`confluent_kafka.Producer`."""

    def __init__(self, config: Config, producer_factory: Optional[Callable] = None):
        self.config = config
        self.topic = config.full_output_topic
        self._lock = threading.Lock()
        self._confirmed = 0
        self._failed = 0
        self._closed = False

        factory = producer_factory
        if factory is None:
            if Producer is None:
                detail = ""
                if _KAFKA_IMPORT_ERROR is not None:
                    detail = (
                        f" (import failed with "
                        f"{type(_KAFKA_IMPORT_ERROR).__name__}: {_KAFKA_IMPORT_ERROR})"
                    )
                raise RuntimeError(
                    "confluent-kafka could not be imported"
                    f"{detail}. Install it with "
                    "'python -m pip install -r requirements.txt -i "
                    "https://pypi.tuna.tsinghua.edu.cn/simple' using the "
                    "SAME interpreter you run the app with."
                )
            factory = Producer
        self._producer = factory(config.producer_conf())
        logger.info("producer initialised for topic=%s", self.topic)

    # -- callbacks ---------------------------------------------------------
    def _on_delivery(self, err, msg) -> None:
        """confluent-kafka delivery report: a truthy ``err`` means failure."""
        if err is not None:
            with self._lock:
                self._failed += 1
            logger.error("delivery failed: %s", err)
            return
        with self._lock:
            self._confirmed += 1
        logger.debug(
            "delivered topic=%s partition=%s offset=%s",
            _msg_field(msg, "topic"),
            _msg_field(msg, "partition"),
            _msg_field(msg, "offset"),
        )

    # -- publishing --------------------------------------------------------
    def publish(self, key: str, event_dict: dict) -> None:
        """Publish one event, keyed by ``vehicle_id``.

        ``produce`` is asynchronous; the delivery report is observed via
        :meth:`_on_delivery`. ``poll(0)`` is called straight after so callbacks
        are served and a full local queue raises ``BufferError`` (natural
        backpressure) rather than silently accumulating.
        """
        if self._closed:
            raise RuntimeError("producer is closed")
        value = json.dumps(event_dict, separators=(",", ":")).encode("utf-8")
        key_bytes = key.encode("utf-8") if isinstance(key, str) else key
        self._producer.produce(
            self.topic,
            key=key_bytes,
            value=value,
            callback=self._on_delivery,
        )
        self._producer.poll(0)

    def flush(self) -> None:
        """Block until all in-flight messages are delivered or time out.

        confluent-kafka's ``flush`` takes no per-call timeout argument; the
        delivery deadline comes from ``delivery.timeout.ms``.
        """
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

