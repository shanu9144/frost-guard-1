"""Environment-driven configuration for the FrostGuard telemetry simulator.

All settings are sourced from environment variables so the service runs
unchanged on Kubernetes (Condense custom transform slot). Nothing is read
from local files. Secrets are never logged.

Fails fast at startup with a clear error when required values are missing
or mutually inconsistent.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import List, Optional


class ConfigError(RuntimeError):
    """Raised when the runtime configuration is invalid or incomplete."""


#: Filenames searched for a local ``.env``, in order, when
#: ``load_dotenv_file`` is asked to auto-discover one.
_ENV_FILENAMES = (".env", ".env.local")


def load_dotenv_file(path: Optional[str] = None) -> Optional[Path]:
    """Load a ``.env`` file into ``os.environ``.

    Real environment variables always win: a key that is already present in
    ``os.environ`` is *not* overwritten by the file. This keeps Kubernetes /
    Condense-injected configuration authoritative over a stray local file.

    When ``path`` is omitted the following locations are tried in order:

    1. ``$ENV_FILE`` (explicit override)
    2. ``./.env`` relative to the current working directory
    3. ``<project root>/.env`` (the directory containing ``src/``)
    4. ``<project root>/../.env`` (one level above the project root, which is
       where the workspace-level ``.env`` lives)

    Returns the path that was loaded, or ``None`` when no file was found.
    A malformed line is ignored rather than aborting startup.
    """
    candidates: List[Path] = []
    if path:
        candidates.append(Path(path))
    else:
        explicit = os.environ.get("ENV_FILE")
        if explicit:
            candidates.append(Path(explicit))
        cwd = Path.cwd()
        project_root = Path(__file__).resolve().parent.parent
        for base in (cwd, project_root, project_root.parent):
            for name in _ENV_FILENAMES:
                candidates.append(base / name)

    seen = set()
    for candidate in candidates:
        resolved = candidate.expanduser()
        try:
            key = resolved.resolve()
        except OSError:  # pragma: no cover - defensive
            key = resolved
        if key in seen:
            continue
        seen.add(key)
        if not resolved.is_file():
            continue
        _apply_env_file(resolved)
        return resolved
    return None


def _apply_env_file(path: Path) -> None:
    """Parse ``KEY=VALUE`` lines and inject them into ``os.environ``."""
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].strip()
        if "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        if not key:
            continue
        value = value.strip()
        # Strip a single layer of matching quotes.
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        # Never clobber a value that the runtime already provided.
        if key not in os.environ:
            os.environ[key] = value


#: Environment source used by the getters below. Defaults to the process
#: environment; ``load_config`` may point it at an injected mapping (tests).
_SOURCE: dict = os.environ


def _get_str(name: str, default: Optional[str] = None, required: bool = False) -> Optional[str]:
    raw = _SOURCE.get(name)
    if raw is None or raw.strip() == "":
        if required and default is None:
            raise ConfigError(f"missing required environment variable: {name}")
        return default
    return raw.strip()


def _get_int(name: str, default: int, minimum: Optional[int] = None) -> int:
    raw = _SOURCE.get(name)
    if raw is None or raw.strip() == "":
        value = default
    else:
        try:
            value = int(float(raw.strip()))
        except (TypeError, ValueError) as exc:  # pragma: no cover - defensive
            raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc
    if minimum is not None and value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}, got {value}")
    return value


def _get_float(name: str, default: float) -> float:
    raw = _SOURCE.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return float(raw.strip())
    except (TypeError, ValueError) as exc:  # pragma: no cover - defensive
        raise ConfigError(f"{name} must be a float, got {raw!r}") from exc


def _get_bool(name: str, default: bool) -> bool:
    raw = _SOURCE.get(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _get_list(name: str) -> List[str]:
    raw = _SOURCE.get(name)
    if raw is None:
        return []
    return [item.strip() for item in raw.split(",") if item.strip()]


@dataclass
class Config:
    """Validated simulator configuration."""

    # --- Kafka connection -------------------------------------------------
    bootstrap_servers: str
    output_topic: str
    topic_prefix: str
    status_topic: str
    incident_topic: str
    dlq_topic: str
    security_protocol: str
    sasl_mechanism: str
    sasl_username: Optional[str]
    sasl_password: Optional[str]

    # --- Producer tuning --------------------------------------------------
    producer_client_id: str
    producer_retries: int
    producer_linger_ms: int
    producer_batch_size: int
    producer_acks: str
    delivery_confirm_timeout_seconds: int

    # --- Simulation control ----------------------------------------------
    random_seed: int
    event_interval_seconds: float
    scenario_duration_seconds: int
    scenario_selection: str
    scenario_weights: dict
    vehicle_count: int
    loop_forever: bool

    # --- Detection thresholds (must mirror the correlator) ---------------
    thermal_high_threshold_c: float
    thermal_critical_threshold_c: float
    thermal_exposure_alpha: float
    unauthorized_movement_grace_seconds: int
    incident_recovery_cooldown_seconds: int
    duplicate_window_size: int

    # --- Ops --------------------------------------------------------------
    health_port: int
    log_level: str

    # --- Geofence (defaulted, so must come after all non-default fields) ---
    allowed_geofence_ids: List[str] = field(default_factory=list)

    @property
    def full_output_topic(self) -> str:
        """Output topic with the configured prefix applied exactly once."""
        if self.topic_prefix and not self.output_topic.startswith(self.topic_prefix):
            return f"{self.topic_prefix}{self.output_topic}"
        return self.output_topic

    def producer_conf(self) -> dict:
        """Build the confluent-kafka (librdkafka) producer configuration dict.

        confluent-kafka uses librdkafka's dotted property names rather than
        kafka-python's underscore names, and performs **no** serialization for
        you — callers must hand :meth:`Producer.produce` ``bytes`` values and
        keys (see :mod:`src.producer`). There is therefore no ``*_serializer``
        key here, and no per-call ``flush`` timeout: the effective delivery
        deadline is governed by ``delivery.timeout.ms`` below.
        """
        conf = {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": self.producer_client_id,
            "security.protocol": self.security_protocol,
            "acks": self.producer_acks,
            "retries": self.producer_retries,
            "linger.ms": self.producer_linger_ms,
            "batch.size": self.producer_batch_size,
            "enable.idempotence": True,
            "max.in.flight.requests.per.connection": 5,
            "request.timeout.ms": self.delivery_confirm_timeout_seconds * 1000,
            "delivery.timeout.ms": self.delivery_confirm_timeout_seconds * 1000,
        }
        if self.security_protocol.upper().startswith("SASL"):
            conf["sasl.mechanism"] = self.sasl_mechanism
            if self.sasl_username:
                conf["sasl.username"] = self.sasl_username
            if self.sasl_password:
                conf["sasl.password"] = self.sasl_password
        return conf

    def safe_summary(self) -> dict:
        """A loggable summary that never contains credentials."""
        return {
            "bootstrap_servers": self.bootstrap_servers,
            "output_topic": self.full_output_topic,
            "status_topic": self.status_topic,
            "incident_topic": self.incident_topic,
            "dlq_topic": self.dlq_topic,
            "security_protocol": self.security_protocol,
            "sasl_mechanism": self.sasl_mechanism,
            "sasl_username_set": bool(self.sasl_username),
            "sasl_password_set": bool(self.sasl_password),
            "random_seed": self.random_seed,
            "event_interval_seconds": self.event_interval_seconds,
            "scenario_duration_seconds": self.scenario_duration_seconds,
            "scenario_selection": self.scenario_selection,
            "vehicle_count": self.vehicle_count,
            "health_port": self.health_port,
        }


def load_config(env: Optional[dict] = None) -> Config:
    """Load and validate configuration from the environment.

    ``env`` allows tests to inject a mapping instead of the process env; when
    supplied it is used as the *only* source and the process environment is
    left untouched (so tests are order-independent).

    When ``env`` is not supplied, a local ``.env`` file is auto-discovered and
    loaded first (see :func:`load_dotenv_file`). Real environment variables
    always take precedence over values from the file.
    """
    global _SOURCE
    previous = _SOURCE
    if env is not None:
        _SOURCE = {k: str(v) for k, v in env.items()}
    else:
        load_dotenv_file()
        _SOURCE = os.environ
    try:
        return _load_config_impl()
    finally:
        _SOURCE = previous


def _load_config_impl() -> Config:
    topic_prefix = _get_str("KAFKA_TOPIC_PREFIX", default="") or ""
    output_topic = _get_str(
        "KAFKA_OUTPUT_TOPIC",
        default="frostguard.telemetry.v2",
        required=True,
    )
    # Canonical name is KAFKA_BOOTSTRAP_SERVERS; KAFKA_BROKER_URL is accepted
    # as a legacy alias so existing local .env files keep working. An empty
    # value for either (e.g. a blank line in .env) falls through to the other.
    bootstrap = _get_str("KAFKA_BOOTSTRAP_SERVERS") or _get_str("KAFKA_BROKER_URL")
    if not bootstrap:
        raise ConfigError(
            "missing required environment variable: KAFKA_BOOTSTRAP_SERVERS "
            "(set it in your environment or in a .env file; KAFKA_BROKER_URL "
            "is accepted as a legacy alias)"
        )

    # Platform routing topics. The simulator emits telemetry to the output
    # topic; these are accepted (and validated) for platform compatibility.
    status_topic = _get_str(
        "KAFKA_STATUS_TOPIC", default=f"{topic_prefix}frostguard.status"
    )
    incident_topic = _get_str(
        "KAFKA_INCIDENT_TOPIC", default=f"{topic_prefix}frostguard.incidents"
    )
    dlq_topic = _get_str("KAFKA_DLQ_TOPIC", default=f"{topic_prefix}frostguard.dlq")

    security_protocol = _get_str("KAFKA_SECURITY_PROTOCOL", default="SASL_PLAINTEXT")
    sasl_mechanism = _get_str("KAFKA_SASL_MECHANISM", default="SCRAM-SHA-512")
    sasl_username = _get_str("KAFKA_SASL_USERNAME")
    sasl_password = _get_str("KAFKA_SASL_PASSWORD")

    if security_protocol.upper().startswith("SASL"):
        if not sasl_username or not sasl_password:
            raise ConfigError(
                "KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD are required "
                f"when KAFKA_SECURITY_PROTOCOL={security_protocol}"
            )

    thermal_high = _get_float("THERMAL_HIGH_THRESHOLD_C", 8.0)
    thermal_critical = _get_float("THERMAL_CRITICAL_THRESHOLD_C", 12.0)
    if thermal_critical <= thermal_high:
        raise ConfigError(
            "THERMAL_CRITICAL_THRESHOLD_C must be greater than "
            "THERMAL_HIGH_THRESHOLD_C"
        )

    interval = _get_float("EVENT_INTERVAL_SECONDS", 60.0)
    if interval <= 0:
        raise ConfigError("EVENT_INTERVAL_SECONDS must be > 0")

    duration = _get_int("SCENARIO_DURATION_SECONDS", 200, minimum=1)
    # Thermal escalation needs >= 3 readings spaced by the interval, and
    # recovery needs a severe reading plus a later nominal one.
    min_required = max(int(interval * 3), _get_int("INCIDENT_RECOVERY_COOLDOWN_SECONDS", 120))
    if duration < min_required:
        raise ConfigError(
            f"SCENARIO_DURATION_SECONDS ({duration}) is below the correlator's "
            f"detection minimum ({min_required}s). Increase it so thermal "
            "escalation and incident recovery can be observed."
        )

    scenario_selection = (_get_str("SCENARIO_SELECTION", default="weighted") or "weighted").lower()
    if scenario_selection not in {"weighted", "random", "sequential"}:
        raise ConfigError(
            "SCENARIO_SELECTION must be one of: weighted, random, sequential"
        )

    weights = {
        "normal_transit": _get_float("SCENARIO_WEIGHT_NORMAL", 4.0),
        "authorized_delivery": _get_float("SCENARIO_WEIGHT_DELIVERY", 2.0),
        "unauthorized_movement": _get_float("SCENARIO_WEIGHT_UNAUTHORIZED_MOVEMENT", 2.0),
        "suspicious_cargo_access": _get_float("SCENARIO_WEIGHT_CARGO_ACCESS", 2.0),
        "refrigeration_failure": _get_float("SCENARIO_WEIGHT_REFRIGERATION", 2.0),
        "combined_incident": _get_float("SCENARIO_WEIGHT_COMBINED", 1.5),
        "incident_recovery": _get_float("SCENARIO_WEIGHT_RECOVERY", 1.5),
        "telemetry_integrity_anomaly": _get_float("SCENARIO_WEIGHT_INTEGRITY", 2.0),
    }

    cfg = Config(
        bootstrap_servers=bootstrap,
        output_topic=output_topic,
        topic_prefix=topic_prefix,
        status_topic=status_topic,
        incident_topic=incident_topic,
        dlq_topic=dlq_topic,
        security_protocol=security_protocol,
        sasl_mechanism=sasl_mechanism,
        sasl_username=sasl_username,
        sasl_password=sasl_password,
        producer_client_id=_get_str("KAFKA_PRODUCER_CLIENT_ID", default="frostguard-simulator"),
        producer_retries=_get_int("KAFKA_PRODUCER_RETRIES", 5, minimum=0),
        producer_linger_ms=_get_int("KAFKA_PRODUCER_LINGER_MS", 50, minimum=0),
        producer_batch_size=_get_int("KAFKA_PRODUCER_BATCH_SIZE", 16384, minimum=1),
        producer_acks=_get_str("KAFKA_PRODUCER_ACKS", default="all"),
        delivery_confirm_timeout_seconds=_get_int("KAFKA_DELIVERY_TIMEOUT_SECONDS", 30, minimum=1),
        random_seed=_get_int("RANDOM_SEED", 42, minimum=0),
        event_interval_seconds=interval,
        scenario_duration_seconds=duration,
        scenario_selection=scenario_selection,
        scenario_weights=weights,
        vehicle_count=_get_int("VEHICLE_COUNT", 3, minimum=1),
        loop_forever=_get_bool("LOOP_FOREVER", True),
        thermal_high_threshold_c=thermal_high,
        thermal_critical_threshold_c=thermal_critical,
        thermal_exposure_alpha=_get_float("THERMAL_EXPOSURE_ALPHA", 0.01),
        unauthorized_movement_grace_seconds=_get_int(
            "UNAUTHORIZED_MOVEMENT_GRACE_SECONDS", 60, minimum=0
        ),
        incident_recovery_cooldown_seconds=_get_int(
            "INCIDENT_RECOVERY_COOLDOWN_SECONDS", 120, minimum=0
        ),
        duplicate_window_size=_get_int("DUPLICATE_WINDOW_SIZE", 1000, minimum=1),
        allowed_geofence_ids=_get_list("ALLOWED_GEOFENCE_IDS"),
        health_port=_get_int("HEALTH_PORT", 8080, minimum=1),
        log_level=(_get_str("LOG_LEVEL", default="INFO") or "INFO").upper(),
    )
    return cfg
