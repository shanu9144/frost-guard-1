"""Tests for the FrostGuard telemetry simulator.

All external I/O is mocked: Kafka is replaced with an in-memory fake producer,
and configuration is injected via ``load_config(env=...)`` rather than the
process environment. Run with:  pytest tests/test_simulator.py -v
"""

from __future__ import annotations

import json
import math
import os
import sys

import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.config import Config, ConfigError, load_config  # noqa: E402
from src.generator import ScenarioGenerator  # noqa: E402
from src.models import TelemetryEvent  # noqa: E402
from src.producer import TelemetryProducer  # noqa: E402
from src import scenarios as scenarios_mod  # noqa: E402


# ---------------------------------------------------------------------------
# Fixtures / helpers
# ---------------------------------------------------------------------------
BASE_ENV = {
    "KAFKA_BROKER_URL": "broker.example:9092",
    "KAFKA_TOPIC_PREFIX": "x0-team_",
    "KAFKA_OUTPUT_TOPIC": "x0-team_frostguard.telemetry.v2",
    "KAFKA_SECURITY_PROTOCOL": "SASL_PLAINTEXT",
    "KAFKA_SASL_MECHANISM": "SCRAM-SHA-512",
    "KAFKA_SASL_USERNAME": "user",
    "KAFKA_SASL_PASSWORD": "secret",
    "EVENT_INTERVAL_SECONDS": "60.0",
    "SCENARIO_DURATION_SECONDS": "200",
    "RANDOM_SEED": "7",
    "LOOP_FOREVER": "false",
    "VEHICLE_COUNT": "1",
}


def make_config(**overrides) -> Config:
    """Build a Config from BASE_ENV, isolated from the process environment."""
    env = dict(BASE_ENV)
    env.update({k: str(v) for k, v in overrides.items()})
    return load_config(env=env)


class FakeFuture:
    """Deprecated kafka-python-style future. Kept only for reference; the
    confluent-kafka fake delivers via a callback instead."""


class FakeKafkaProducer:
    """In-memory stand-in for confluent_kafka.Producer.

    Mimics confluent-kafka's shape: ``produce()`` is non-blocking and invokes
    the supplied ``callback(err, msg)`` immediately (synchronously, for
    determinism in tests), ``poll()`` is a no-op, and ``flush()``/``close()``
    take no arguments.
    """

    instances = []

    def __init__(self, conf=None, **kwargs):
        self.conf = conf if conf is not None else kwargs
        self.sent = []
        self.flushed = 0
        self.polled = 0
        self.closed = False
        self.fail_next = False
        FakeKafkaProducer.instances.append(self)

    def produce(self, topic, key=None, value=None, callback=None):
        self.sent.append({"topic": topic, "key": key, "value": value})
        if callback is not None:
            if self.fail_next:
                callback(RuntimeError("boom"), None)
            else:
                msg_topic = topic

                class _Meta:
                    topic = msg_topic
                    partition = 0
                    offset = 0
                callback(None, _Meta())

    def poll(self, timeout=0):
        self.polled += 1

    def flush(self):
        self.flushed += 1

    def close(self):
        self.closed = True


@pytest.fixture(autouse=True)
def _reset_fakes():
    FakeKafkaProducer.instances.clear()
    yield
    FakeKafkaProducer.instances.clear()


# ---------------------------------------------------------------------------
# config.load_config
# ---------------------------------------------------------------------------
def test_config_loads_valid_env_and_prefixed_topic():
    cfg = make_config()
    assert cfg.full_output_topic == "x0-team_frostguard.telemetry.v2"
    assert cfg.security_protocol == "SASL_PLAINTEXT"
    assert cfg.sasl_mechanism == "SCRAM-SHA-512"


def test_config_prefix_not_double_applied():
    cfg = make_config(KAFKA_OUTPUT_TOPIC="x0-team_already")
    assert cfg.full_output_topic == "x0-team_already"


def test_config_missing_sasl_credentials_fails_fast():
    env = dict(BASE_ENV)
    env["KAFKA_SASL_USERNAME"] = ""
    env["KAFKA_SASL_PASSWORD"] = ""
    with pytest.raises(ConfigError):
        load_config(env=env)


def test_config_critical_must_exceed_high():
    with pytest.raises(ConfigError):
        make_config(THERMAL_HIGH_THRESHOLD_C="12.0", THERMAL_CRITICAL_THRESHOLD_C="8.0")


def test_config_duration_below_detection_minimum_fails():
    with pytest.raises(ConfigError):
        make_config(EVENT_INTERVAL_SECONDS="60.0", SCENARIO_DURATION_SECONDS="90")


def test_config_invalid_scenario_selection_fails():
    with pytest.raises(ConfigError):
        make_config(SCENARIO_SELECTION="bogus")


def test_config_geofence_list_parsing():
    cfg = make_config(ALLOWED_GEOFENCE_IDS="GF-A, GF-B ,,GF-C")
    assert cfg.allowed_geofence_ids == ["GF-A", "GF-B", "GF-C"]


def test_safe_summary_never_leaks_credentials():
    cfg = make_config()
    summary = cfg.safe_summary()
    dumped = json.dumps(summary)
    assert "secret" not in dumped
    assert summary["sasl_password_set"] is True
    assert summary["sasl_username_set"] is True


def test_producer_conf_includes_sasl_when_sasl_protocol():
    cfg = make_config()
    conf = cfg.producer_conf()
    assert conf["sasl.mechanism"] == "SCRAM-SHA-512"
    assert conf["sasl.username"] == "user"
    assert conf["enable.idempotence"] is True


def test_producer_conf_omits_sasl_for_plaintext():
    cfg = make_config(KAFKA_SECURITY_PROTOCOL="PLAINTEXT")
    conf = cfg.producer_conf()
    assert "sasl.mechanism" not in conf


# ---------------------------------------------------------------------------
# models.TelemetryEvent
# ---------------------------------------------------------------------------
def test_event_to_dict_includes_required_fields():
    evt = TelemetryEvent(event_id="e1", vehicle_id="V1", sequence=1, timestamp=1700000000.0)
    payload = evt.to_dict()
    for field in ("event_id", "vehicle_id", "sequence", "timestamp"):
        assert field in payload
    assert payload["sequence"] == 1
    assert isinstance(payload["timestamp"], float)


def test_event_to_dict_omits_unset_optional_fields():
    evt = TelemetryEvent(event_id="e1", vehicle_id="V1", sequence=0, timestamp=1.0)
    payload = evt.to_dict()
    assert "temperature_c" not in payload
    assert "door_open" not in payload


def test_event_to_dict_keeps_false_booleans():
    evt = TelemetryEvent(
        event_id="e1", vehicle_id="V1", sequence=0, timestamp=1.0,
        door_open=False, movement_authorized=False,
    )
    payload = evt.to_dict()
    assert payload["door_open"] is False
    assert payload["movement_authorized"] is False


def test_event_to_dict_is_json_serialisable():
    evt = TelemetryEvent(
        event_id="e1", vehicle_id="V1", sequence=0, timestamp=1.0,
        temperature_c=4.0, door_open=True,
    )
    assert json.loads(json.dumps(evt.to_dict()))["temperature_c"] == 4.0


# ---------------------------------------------------------------------------
# scenarios
# ---------------------------------------------------------------------------
def test_event_count_respects_duration_and_interval():
    assert scenarios_mod.event_count_for("refrigeration_failure", 200, 60) >= 3
    assert scenarios_mod.event_count_for("normal_transit", 200, 60) >= 2


def test_refrigeration_failure_crosses_high_then_critical():
    cfg = make_config()
    events = scenarios_mod.build_scenario(
        "refrigeration_failure", "VEH-1", 60.0, 200,
        cfg.thermal_high_threshold_c, cfg.thermal_critical_threshold_c,
        cfg.allowed_geofence_ids,
    )
    temps = [e.temperature_c for e in events]
    assert any(t >= cfg.thermal_high_threshold_c for t in temps)
    assert any(t >= cfg.thermal_critical_threshold_c for t in temps)
    assert temps[0] < cfg.thermal_high_threshold_c


def test_combined_incident_has_all_signals():
    cfg = make_config()
    events = scenarios_mod.build_scenario(
        "combined_incident", "VEH-2", 60.0, 200,
        cfg.thermal_high_threshold_c, cfg.thermal_critical_threshold_c,
        cfg.allowed_geofence_ids,
    )
    e = events[0]
    assert e.temperature_c >= cfg.thermal_critical_threshold_c
    assert e.door_open is True
    assert e.movement is True
    assert e.movement_authorized is False


def test_incident_recovery_severe_then_nominal():
    cfg = make_config()
    events = scenarios_mod.build_scenario(
        "incident_recovery", "VEH-3", 60.0, 200,
        cfg.thermal_high_threshold_c, cfg.thermal_critical_threshold_c,
        cfg.allowed_geofence_ids,
    )
    assert events[0].temperature_c >= cfg.thermal_critical_threshold_c
    last = events[-1]
    assert last.temperature_c < cfg.thermal_high_threshold_c
    assert last.door_open is False
    assert last.movement_authorized is True


def test_integrity_anomaly_has_impossible_gps_and_ignition_inconsistency():
    cfg = make_config()
    events = scenarios_mod.build_scenario(
        "telemetry_integrity_anomaly", "VEH-4", 60.0, 200,
        cfg.thermal_high_threshold_c, cfg.thermal_critical_threshold_c,
        cfg.allowed_geofence_ids,
    )
    # Impossible GPS jump between first two readings.
    d_lat = abs(events[1].gps_lat - events[0].gps_lat)
    d_lon = abs(events[1].gps_lon - events[0].gps_lon)
    assert d_lat + d_lon > 1.0  # ~degrees, hundreds of km in 60 s

    # Movement at speed with ignition off / zero rpm.
    assert any(
        e.movement and e.ignition_on is False and e.rpm == 0 for e in events
    )
    # High rpm while stationary.
    assert any(
        e.movement is False and e.rpm and e.rpm > 1000 for e in events
    )


def test_integrity_anomaly_contains_duplicate_and_out_of_order():
    cfg = make_config()
    events = scenarios_mod.build_scenario(
        "telemetry_integrity_anomaly", "VEH-5", 60.0, 200,
        cfg.thermal_high_threshold_c, cfg.thermal_critical_threshold_c,
        cfg.allowed_geofence_ids,
    )
    ids = [e.event_id for e in events]
    assert len(ids) != len(set(ids))  # a duplicate event_id exists
    # An out-of-order event: regressed sequence with an earlier timestamp.
    assert any(
        events[i].timestamp < events[i - 1].timestamp for i in range(1, len(events))
    )


def test_unknown_scenario_raises():
    with pytest.raises(KeyError):
        scenarios_mod.build_scenario("nope", "V", 60.0, 200, 8.0, 12.0, [])


def test_scenario_duration_spans_interval_between_events():
    cfg = make_config()
    events = scenarios_mod.build_scenario(
        "normal_transit", "VEH-6", 60.0, 200,
        cfg.thermal_high_threshold_c, cfg.thermal_critical_threshold_c,
        cfg.allowed_geofence_ids,
    )
    span = events[-1].timestamp - events[0].timestamp
    assert span >= 60.0  # at least two readings one interval apart


# ---------------------------------------------------------------------------
# generator
# ---------------------------------------------------------------------------
def test_generator_is_deterministic_with_seed():
    cfg = make_config(RANDOM_SEED="123", SCENARIO_SELECTION="weighted", VEHICLE_COUNT="5")
    g1 = ScenarioGenerator(cfg)
    g2 = ScenarioGenerator(cfg)
    assert [p.scenario for p in g1.plan_round(0)] == [p.scenario for p in g2.plan_round(0)]


def test_generator_sequential_cycles_scenarios():
    cfg = make_config(SCENARIO_SELECTION="sequential", VEHICLE_COUNT="1")
    gen = ScenarioGenerator(cfg)
    picked = [gen.select_scenario() for _ in range(len(scenarios_mod.ALL_SCENARIOS))]
    assert picked == scenarios_mod.ALL_SCENARIOS


def test_generator_stream_bounded_by_max_rounds():
    cfg = make_config(VEHICLE_COUNT="2")
    gen = ScenarioGenerator(cfg)
    events = list(gen.stream(max_rounds=2))
    assert len(events) >= 2


def test_generator_sequences_monotonic_per_vehicle():
    cfg = make_config(SCENARIO_SELECTION="sequential", VEHICLE_COUNT="1")
    gen = ScenarioGenerator(cfg)
    for planned in gen.plan_round(0):
        seqs = [e.sequence for e in planned.events]
        # Integrity scenario intentionally contains an out-of-order tail.
        if planned.scenario != "telemetry_integrity_anomaly":
            assert seqs == sorted(seqs)


# ---------------------------------------------------------------------------
# producer
# ---------------------------------------------------------------------------
def test_producer_publishes_keyed_by_vehicle_id():
    cfg = make_config()
    prod = TelemetryProducer(cfg, producer_factory=FakeKafkaProducer)
    prod.publish("VEH-1001", {"event_id": "e1"})
    fake = FakeKafkaProducer.instances[-1]
    assert fake.sent[0]["key"] == b"VEH-1001"
    assert json.loads(fake.sent[0]["value"]) == {"event_id": "e1"}
    assert fake.sent[0]["topic"] == "x0-team_frostguard.telemetry.v2"


def test_producer_counts_confirmed_deliveries():
    cfg = make_config()
    prod = TelemetryProducer(cfg, producer_factory=FakeKafkaProducer)
    prod.publish("V1", {"event_id": "e1"})
    assert prod.confirmed == 1
    assert prod.failed == 0


def test_producer_counts_failed_deliveries():
    cfg = make_config()
    prod = TelemetryProducer(cfg, producer_factory=FakeKafkaProducer)
    fake = FakeKafkaProducer.instances[-1]
    fake.fail_next = True
    prod.publish("V1", {"event_id": "e1"})
    assert prod.failed == 1


def test_producer_shutdown_flushes_and_closes_once():
    cfg = make_config()
    prod = TelemetryProducer(cfg, producer_factory=FakeKafkaProducer)
    fake = FakeKafkaProducer.instances[-1]
    prod.shutdown()
    prod.shutdown()
    assert fake.flushed == 1
    assert fake.closed is True


def test_producer_publish_after_shutdown_raises():
    cfg = make_config()
    prod = TelemetryProducer(cfg, producer_factory=FakeKafkaProducer)
    prod.shutdown()
    with pytest.raises(RuntimeError):
        prod.publish("V1", {"event_id": "e1"})


# ---------------------------------------------------------------------------
# main runner (health + graceful stop)
# ---------------------------------------------------------------------------
def test_runner_stops_on_request_and_shuts_down_producer():
    from src.main import SimulatorRunner, _HealthState

    # A long interval forces a multi-event scenario so max_events is reachable
    # within the first round (single-event scenarios would end the stream first).
    cfg = make_config(
        VEHICLE_COUNT="1",
        EVENT_INTERVAL_SECONDS="60.0",
        SCENARIO_DURATION_SECONDS="600",
    )
    gen = ScenarioGenerator(cfg)
    prod = TelemetryProducer(cfg, producer_factory=FakeKafkaProducer)
    state = _HealthState()
    runner = SimulatorRunner(cfg, gen, prod, state)

    planned = sum(len(p.events) for p in gen.plan_round(0))
    target = min(5, planned)
    published = runner.run(max_events=target)
    assert published == target
    runner.shutdown()
    assert FakeKafkaProducer.instances[-1].closed is True


def test_health_snapshot_reflects_state():
    from src.main import _HealthState

    state = _HealthState()
    assert state.snapshot()["ready"] is False
    state.ready = True
    assert state.snapshot()["status"] == "ok"


def test_impossible_movement_speed_is_physically_impossible():
    """Sanity check on the integrity anomaly magnitude."""
    cfg = make_config()
    events = scenarios_mod.build_scenario(
        "telemetry_integrity_anomaly", "VEH-9", 60.0, 200,
        cfg.thermal_high_threshold_c, cfg.thermal_critical_threshold_c,
        cfg.allowed_geofence_ids,
    )
    # Rough great-circle-ish distance in km (1 deg ~ 111 km).
    d = math.hypot(events[1].gps_lat - events[0].gps_lat,
                   events[1].gps_lon - events[0].gps_lon) * 111.0
    implied_speed_kmh = d / (60.0 / 3600.0)
    assert implied_speed_kmh > 1000.0
