"""Extended verification suite for the FrostGuard telemetry simulator.

Covers the areas required for automated verification:

* exact correlator schema compatibility
* all eight simulation scenarios
* continuous and realistic GPS movement
* stable vehicle and shipment identities
* unique event IDs and chronological timestamps
* configurable scenario durations
* Kafka message keys
* producer delivery confirmation and failure handling
* configuration validation

All Kafka I/O is mocked so no real credentials or broker are required.
Run with:  python -m pytest tests/ -v --tb=short
"""

from __future__ import annotations

import json
import math
import os
import sys
from typing import List

import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src import scenarios as scenarios_mod  # noqa: E402
from src.config import Config, ConfigError, load_config  # noqa: E402
from src.generator import ScenarioGenerator  # noqa: E402
from src.models import TelemetryEvent  # noqa: E402
from src.producer import TelemetryProducer  # noqa: E402

# ---------------------------------------------------------------------------
# Shared helpers (mock Kafka; isolated env)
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
    "RANDOM_SEED": "11",
    "LOOP_FOREVER": "false",
    "VEHICLE_COUNT": "2",
}


def make_config(**overrides) -> Config:
    env = dict(BASE_ENV)
    env.update({k: str(v) for k, v in overrides.items()})
    return load_config(env=env)


class FakeFuture:
    """Deprecated kafka-python-style future. Kept only for reference; the
    confluent-kafka fake delivers via a callback instead."""


class FakeKafkaProducer:
    """In-memory stand-in for confluent_kafka.Producer.

    ``produce()`` is non-blocking and invokes the supplied ``callback(err,
    msg)`` immediately for deterministic tests; ``poll()`` is a no-op and
    ``flush()``/``close()`` take no arguments — matching confluent-kafka.
    """

    instances: List["FakeKafkaProducer"] = []

    def __init__(self, conf=None, **kwargs):
        self.conf = conf if conf is not None else kwargs
        self.sent = []
        self.flush_calls = 0
        self.polled = 0
        self.closed = False
        self.fail_next = False
        FakeKafkaProducer.instances.append(self)

    def produce(self, topic, key=None, value=None, callback=None):
        self.sent.append({"topic": topic, "key": key, "value": value})
        if callback is not None:
            if self.fail_next:
                callback(RuntimeError("simulated broker failure"), None)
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
        self.flush_calls += 1

    def close(self):
        self.closed = True


@pytest.fixture(autouse=True)
def _reset_fakes():
    FakeKafkaProducer.instances.clear()
    yield
    FakeKafkaProducer.instances.clear()


def build(scenario: str, cfg: Config, vehicle_id: str = "VEH-TEST") -> List[TelemetryEvent]:
    return scenarios_mod.build_scenario(
        scenario=scenario,
        vehicle_id=vehicle_id,
        interval=cfg.event_interval_seconds,
        duration=cfg.scenario_duration_seconds,
        thermal_high_c=cfg.thermal_high_threshold_c,
        thermal_critical_c=cfg.thermal_critical_threshold_c,
        allowed_geofence_ids=cfg.allowed_geofence_ids,
    )


# ---------------------------------------------------------------------------
# 1. Exact correlator schema compatibility
# ---------------------------------------------------------------------------
REQUIRED_FIELDS = ("event_id", "vehicle_id", "sequence", "timestamp")
ALLOWED_FIELDS = {
    "event_id", "vehicle_id", "sequence", "timestamp", "container_id",
    "temperature_c", "door_open", "movement", "movement_authorized",
    "geofence_id", "event_type",
    # additive descriptive fields (contract: unknown fields ignored)
    "ignition_on", "rpm", "gps_lat", "gps_lon", "speed_kmh", "odometer_km",
}


@pytest.mark.parametrize("scenario", scenarios_mod.ALL_SCENARIOS)
def test_every_scenario_matches_contract_schema(scenario):
    cfg = make_config()
    for evt in build(scenario, cfg):
        payload = evt.to_dict()
        # Required fields present with correct types.
        for field in REQUIRED_FIELDS:
            assert field in payload, f"{scenario}: missing {field}"
        assert isinstance(payload["event_id"], str) and payload["event_id"].strip()
        assert isinstance(payload["vehicle_id"], str) and payload["vehicle_id"].strip()
        assert isinstance(payload["sequence"], int) and not isinstance(payload["sequence"], bool)
        assert payload["sequence"] >= 0
        assert isinstance(payload["timestamp"], float)
        assert payload["timestamp"] > 0
        # Only contract-known fields are emitted.
        assert set(payload).issubset(ALLOWED_FIELDS), set(payload) - ALLOWED_FIELDS


@pytest.mark.parametrize("scenario", scenarios_mod.ALL_SCENARIOS)
def test_boolean_fields_are_real_booleans(scenario):
    cfg = make_config()
    for evt in build(scenario, cfg):
        payload = evt.to_dict()
        for flag in ("door_open", "movement", "movement_authorized", "ignition_on"):
            if flag in payload:
                assert isinstance(payload[flag], bool), f"{scenario}:{flag} not bool"


@pytest.mark.parametrize("scenario", scenarios_mod.ALL_SCENARIOS)
def test_temperature_within_contract_range(scenario):
    cfg = make_config()
    for evt in build(scenario, cfg):
        if evt.temperature_c is not None:
            assert -100.0 <= evt.temperature_c <= 200.0


def test_payload_is_utf8_json_round_trippable():
    cfg = make_config()
    for evt in build("combined_incident", cfg):
        encoded = json.dumps(evt.to_dict()).encode("utf-8")
        assert json.loads(encoded.decode("utf-8"))["vehicle_id"] == evt.vehicle_id


def test_minimum_record_only_required_fields():
    evt = TelemetryEvent(event_id="e", vehicle_id="v", sequence=0, timestamp=1.0)
    payload = evt.to_dict()
    assert set(payload) == {"event_id", "vehicle_id", "sequence", "timestamp", "event_type"}


# ---------------------------------------------------------------------------
# 2. All eight simulation scenarios
# ---------------------------------------------------------------------------
EXPECTED_SCENARIOS = {
    "normal_transit", "authorized_delivery", "unauthorized_movement",
    "suspicious_cargo_access", "refrigeration_failure", "combined_incident",
    "incident_recovery", "telemetry_integrity_anomaly",
}


def test_all_eight_scenarios_are_registered():
    assert set(scenarios_mod.ALL_SCENARIOS) == EXPECTED_SCENARIOS
    assert len(scenarios_mod.ALL_SCENARIOS) == 8


@pytest.mark.parametrize("scenario", sorted(EXPECTED_SCENARIOS))
def test_scenario_produces_events(scenario):
    cfg = make_config()
    events = build(scenario, cfg)
    assert len(events) >= 1
    assert all(e.vehicle_id == "VEH-TEST" for e in events)


def test_normal_transit_is_nominal():
    cfg = make_config()
    for e in build("normal_transit", cfg):
        assert e.movement_authorized is True
        assert e.door_open is False
        assert e.temperature_c < cfg.thermal_high_threshold_c


def test_authorized_delivery_door_open_stationary():
    cfg = make_config()
    for e in build("authorized_delivery", cfg):
        assert e.door_open is True
        assert e.movement is False
        assert e.movement_authorized is True


def test_unauthorized_movement_flags():
    cfg = make_config()
    for e in build("unauthorized_movement", cfg):
        assert e.movement is True
        assert e.movement_authorized is False


def test_suspicious_cargo_access_flags():
    cfg = make_config()
    for e in build("suspicious_cargo_access", cfg):
        assert e.door_open is True
        assert e.movement is True
        assert e.movement_authorized is False


def test_combined_incident_triggers_thermal_and_security():
    cfg = make_config()
    for e in build("combined_incident", cfg):
        assert e.temperature_c >= cfg.thermal_critical_threshold_c
        assert e.door_open is True
        assert e.movement_authorized is False


def test_incident_recovery_transitions_to_nominal():
    cfg = make_config()
    events = build("incident_recovery", cfg)
    assert events[0].temperature_c >= cfg.thermal_critical_threshold_c
    assert events[-1].temperature_c < cfg.thermal_high_threshold_c
    assert events[-1].door_open is False


# ---------------------------------------------------------------------------
# 3. Continuous and realistic GPS movement
# ---------------------------------------------------------------------------
def test_gps_is_continuous_within_nominal_scenarios():
    """Nominal scenarios must not teleport: implied speed stays plausible."""
    cfg = make_config()
    for scenario in ("normal_transit", "refrigeration_failure", "incident_recovery"):
        events = build(scenario, cfg)
        for a, b in zip(events, events[1:]):
            if None in (a.gps_lat, a.gps_lon, b.gps_lat, b.gps_lon):
                continue
            dt = abs(b.timestamp - a.timestamp)
            if dt <= 0:
                continue
            dist_km = math.hypot(b.gps_lat - a.gps_lat, b.gps_lon - a.gps_lon) * 111.0
            speed_kmh = dist_km / (dt / 3600.0)
            assert speed_kmh <= 200.0, f"{scenario}: implausible {speed_kmh:.1f} km/h"


def test_integrity_anomaly_deliberately_teleports():
    cfg = make_config()
    events = build("telemetry_integrity_anomaly", cfg)
    a, b = events[0], events[1]
    dt = abs(b.timestamp - a.timestamp)
    dist_km = math.hypot(b.gps_lat - a.gps_lat, b.gps_lon - a.gps_lon) * 111.0
    speed_kmh = dist_km / (dt / 3600.0)
    assert speed_kmh > 1000.0


def test_gps_coordinates_are_valid_lat_lon():
    cfg = make_config()
    for scenario in EXPECTED_SCENARIOS:
        for e in build(scenario, cfg):
            if e.gps_lat is not None:
                assert -90.0 <= e.gps_lat <= 90.0
            if e.gps_lon is not None:
                assert -180.0 <= e.gps_lon <= 180.0


# ---------------------------------------------------------------------------
# 4. Stable vehicle and shipment identities
# ---------------------------------------------------------------------------
def test_vehicle_id_stable_across_scenario_events():
    cfg = make_config()
    for scenario in EXPECTED_SCENARIOS:
        events = build(scenario, cfg, vehicle_id="VEH-STABLE-1")
        assert {e.vehicle_id for e in events} == {"VEH-STABLE-1"}


def test_container_id_stable_per_scenario():
    cfg = make_config()
    for scenario in EXPECTED_SCENARIOS:
        events = build(scenario, cfg)
        containers = {e.container_id for e in events if e.container_id is not None}
        assert len(containers) <= 1, f"{scenario}: shipment identity drifted"


def test_generator_assigns_stable_vehicle_ids_per_round():
    cfg = make_config(VEHICLE_COUNT="4", SCENARIO_SELECTION="sequential")
    gen = ScenarioGenerator(cfg)
    round0 = [p.vehicle_id for p in gen.plan_round(0)]
    assert len(round0) == len(set(round0))  # unique within a round
    gen2 = ScenarioGenerator(make_config(VEHICLE_COUNT="4", SCENARIO_SELECTION="sequential"))
    round0b = [p.vehicle_id for p in gen2.plan_round(0)]
    assert round0 == round0b  # stable across generators with same seed


# ---------------------------------------------------------------------------
# 5. Unique event IDs and chronological timestamps
# ---------------------------------------------------------------------------
def test_event_ids_unique_within_nominal_scenarios():
    cfg = make_config()
    for scenario in EXPECTED_SCENARIOS - {"telemetry_integrity_anomaly"}:
        ids = [e.event_id for e in build(scenario, cfg)]
        assert len(ids) == len(set(ids)), f"{scenario}: duplicate event_id"


def test_event_ids_unique_across_vehicles():
    cfg = make_config(VEHICLE_COUNT="3", SCENARIO_SELECTION="sequential")
    gen = ScenarioGenerator(cfg)
    all_ids = []
    for planned in gen.plan_round(0):
        all_ids.extend(e.event_id for e in planned.events)
    assert len(all_ids) == len(set(all_ids))


def test_timestamps_chronological_in_nominal_scenarios():
    cfg = make_config()
    for scenario in EXPECTED_SCENARIOS - {"telemetry_integrity_anomaly"}:
        ts = [e.timestamp for e in build(scenario, cfg)]
        assert ts == sorted(ts), f"{scenario}: timestamps not chronological"


def test_sequence_monotonic_in_nominal_scenarios():
    cfg = make_config()
    for scenario in EXPECTED_SCENARIOS - {"telemetry_integrity_anomaly"}:
        seq = [e.sequence for e in build(scenario, cfg)]
        assert seq == sorted(seq)


def test_integrity_anomaly_contains_duplicate_and_regression():
    cfg = make_config()
    events = build("telemetry_integrity_anomaly", cfg)
    ids = [e.event_id for e in events]
    assert len(ids) != len(set(ids))
    assert any(events[i].timestamp < events[i - 1].timestamp for i in range(1, len(events)))


# ---------------------------------------------------------------------------
# 6. Configurable scenario durations
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("interval,duration,min_events", [
    (60.0, 180, 3),
    (60.0, 200, 4),
    (30.0, 300, 3),
])
def test_duration_controls_event_count(interval, duration, min_events):
    cfg = make_config(EVENT_INTERVAL_SECONDS=str(interval), SCENARIO_DURATION_SECONDS=str(duration))
    events = build("refrigeration_failure", cfg)
    expected = max(scenarios_mod._MIN_EVENTS["refrigeration_failure"],
                   int(duration // interval) + 1)
    assert len(events) == expected
    assert len(events) >= min_events


def test_longer_duration_yields_at_least_as_many_events():
    short = build("normal_transit", make_config(SCENARIO_DURATION_SECONDS="180"))
    long = build("normal_transit", make_config(SCENARIO_DURATION_SECONDS="600"))
    assert len(long) >= len(short)


def test_duration_span_matches_interval():
    cfg = make_config(EVENT_INTERVAL_SECONDS="60.0", SCENARIO_DURATION_SECONDS="600")
    events = build("normal_transit", cfg)
    span = events[-1].timestamp - events[0].timestamp
    assert span == pytest.approx((len(events) - 1) * 60.0)


def test_sub_threshold_duration_rejected():
    with pytest.raises(ConfigError):
        make_config(EVENT_INTERVAL_SECONDS="60.0", SCENARIO_DURATION_SECONDS="90")


# ---------------------------------------------------------------------------
# 7. Kafka message keys
# ---------------------------------------------------------------------------
def test_message_key_is_vehicle_id():
    cfg = make_config()
    prod = TelemetryProducer(cfg, producer_factory=FakeKafkaProducer)
    prod.publish("VEH-7777", {"event_id": "e1"})
    fake = FakeKafkaProducer.instances[-1]
    assert fake.sent[0]["key"] == b"VEH-7777"


def test_every_published_message_is_keyed():
    cfg = make_config(VEHICLE_COUNT="2", SCENARIO_SELECTION="sequential")
    gen = ScenarioGenerator(cfg)
    prod = TelemetryProducer(cfg, producer_factory=FakeKafkaProducer)
    count = 0
    for planned in gen.plan_round(0):
        for e in planned.events:
            prod.publish(e.vehicle_id, e.to_dict())
            count += 1
    fake = FakeKafkaProducer.instances[-1]
    assert len(fake.sent) == count
    assert all(m["key"] for m in fake.sent)


def test_published_to_prefixed_output_topic():
    cfg = make_config()
    prod = TelemetryProducer(cfg, producer_factory=FakeKafkaProducer)
    prod.publish("V1", {"event_id": "e1"})
    fake = FakeKafkaProducer.instances[-1]
    assert fake.sent[0]["topic"] == "x0-team_frostguard.telemetry.v2"


def test_message_value_is_utf8_json_bytes():
    cfg = make_config()
    prod = TelemetryProducer(cfg, producer_factory=FakeKafkaProducer)
    prod.publish("V1", {"event_id": "e1", "vehicle_id": "V1"})
    fake = FakeKafkaProducer.instances[-1]
    assert isinstance(fake.sent[0]["value"], bytes)
    assert json.loads(fake.sent[0]["value"].decode("utf-8"))["event_id"] == "e1"


# ---------------------------------------------------------------------------
# 8. Producer delivery confirmation and failure handling
# ---------------------------------------------------------------------------
def test_delivery_confirmation_increments_confirmed():
    cfg = make_config()
    prod = TelemetryProducer(cfg, producer_factory=FakeKafkaProducer)
    for i in range(3):
        prod.publish(f"V{i}", {"event_id": f"e{i}"})
    assert prod.confirmed == 3
    assert prod.failed == 0


def test_delivery_failure_increments_failed():
    cfg = make_config()
    prod = TelemetryProducer(cfg, producer_factory=FakeKafkaProducer)
    fake = FakeKafkaProducer.instances[-1]
    fake.fail_next = True
    prod.publish("V1", {"event_id": "e1"})
    assert prod.failed == 1
    assert prod.confirmed == 0


def test_mixed_success_and_failure_counted():
    cfg = make_config()
    prod = TelemetryProducer(cfg, producer_factory=FakeKafkaProducer)
    fake = FakeKafkaProducer.instances[-1]
    prod.publish("V1", {"event_id": "ok1"})
    fake.fail_next = True
    prod.publish("V2", {"event_id": "bad1"})
    fake.fail_next = False
    prod.publish("V3", {"event_id": "ok2"})
    assert prod.confirmed == 2
    assert prod.failed == 1


def test_retry_configuration_passed_to_producer():
    cfg = make_config(KAFKA_PRODUCER_RETRIES="7")
    TelemetryProducer(cfg, producer_factory=FakeKafkaProducer)
    fake = FakeKafkaProducer.instances[-1]
    # confluent-kafka uses librdkafka's dotted property names.
    assert fake.conf["retries"] == 7
    assert fake.conf["acks"] == "all"
    assert fake.conf["enable.idempotence"] is True


def test_shutdown_flushes_and_closes_once():
    cfg = make_config()
    prod = TelemetryProducer(cfg, producer_factory=FakeKafkaProducer)
    fake = FakeKafkaProducer.instances[-1]
    prod.shutdown()
    prod.shutdown()
    assert fake.flush_calls == 1
    assert fake.closed is True


def test_publish_after_shutdown_raises():
    cfg = make_config()
    prod = TelemetryProducer(cfg, producer_factory=FakeKafkaProducer)
    prod.shutdown()
    with pytest.raises(RuntimeError):
        prod.publish("V1", {"event_id": "e1"})


# ---------------------------------------------------------------------------
# 9. Configuration validation
# ---------------------------------------------------------------------------
def test_missing_sasl_credentials_rejected():
    env = dict(BASE_ENV, KAFKA_SASL_USERNAME="", KAFKA_SASL_PASSWORD="")
    with pytest.raises(ConfigError):
        load_config(env=env)


def test_critical_not_greater_than_high_rejected():
    with pytest.raises(ConfigError):
        make_config(THERMAL_HIGH_THRESHOLD_C="15", THERMAL_CRITICAL_THRESHOLD_C="10")


def test_invalid_scenario_selection_rejected():
    with pytest.raises(ConfigError):
        make_config(SCENARIO_SELECTION="chaotic")


def test_zero_interval_rejected():
    with pytest.raises(ConfigError):
        make_config(EVENT_INTERVAL_SECONDS="0")


def test_topic_prefix_applied_once():
    cfg = make_config(KAFKA_OUTPUT_TOPIC="x0-team_already")
    assert cfg.full_output_topic == "x0-team_already"


def test_safe_summary_has_no_credentials():
    cfg = make_config()
    dumped = json.dumps(cfg.safe_summary())
    assert "secret" not in dumped
    assert "user" not in dumped or "sasl_username_set" in dumped


def test_plaintext_protocol_omits_sasl():
    cfg = make_config(KAFKA_SECURITY_PROTOCOL="PLAINTEXT")
    assert "sasl_mechanism" not in cfg.producer_conf()


def test_defaults_apply_when_optional_env_absent():
    env = {
        "KAFKA_BROKER_URL": "b:9092",
        "KAFKA_OUTPUT_TOPIC": "x0-team_frostguard.telemetry.v2",
        "KAFKA_SASL_USERNAME": "u",
        "KAFKA_SASL_PASSWORD": "p",
    }
    cfg = load_config(env=env)
    assert cfg.thermal_high_threshold_c == 8.0
    assert cfg.thermal_critical_threshold_c == 12.0
    assert cfg.random_seed == 42
    assert cfg.event_interval_seconds == 60.0
