# FrostGuard Telemetry Simulator — Walkthrough

This document walks through what was built, how it maps to the FrostGuard
telemetry contract, and how to run it.

## 1. Purpose

A stateless, config-driven Kafka producer that generates FrostGuard-shaped
telemetry for the scenarios the correlator must handle, including the
combined security + thermal incident, incident recovery, and telemetry
integrity anomalies (impossible GPS movement, ignition/RPM inconsistencies).

## 2. File-by-file

| File | Responsibility |
|------|----------------|
| `src/config.py` | Loads and validates all env vars; fails fast; builds the kafka-python producer config; provides a credential-free `safe_summary()`. |
| `src/models.py` | `TelemetryEvent` → contract-compatible dict; omits unset optional fields so pipeline defaults apply; carries additive descriptive fields. |
| `src/scenarios.py` | The 8 scenario builders and the duration→event-count logic that satisfies the correlator thresholds. |
| `src/generator.py` | Seeded `random.Random`; weighted/random/sequential scenario selection; per-round vehicle assignment; event stream. |
| `src/producer.py` | Kafka producer wrapper: vehicle-ID keying, delivery callbacks, retry via kafka-python, flush+close on shutdown. |
| `src/main.py` | Startup validation, health endpoint, signal handling, emit loop, graceful shutdown. |
| `tests/test_simulator.py` | pytest suite with a fake Kafka producer. |

## 3. Contract mapping

- Required fields always present: `event_id`, `vehicle_id`, `sequence`, `timestamp`.
- `timestamp` is epoch seconds as a float; `sequence` is a non-negative int.
- Optional fields omitted when unset → defaults (`movement_authorized=true`,
  `door_open=false`, etc.) are applied by the pipeline.
- Extra fields (`gps_lat`, `gps_lon`, `ignition_on`, `rpm`, `speed_kmh`,
  `odometer_km`) are additive and preserved in `raw`; they never break
  validation.

## 4. Scenario duration guarantees

`event_count = max(min_events, floor(duration / interval) + 1)`.

- Thermal escalation (`refrigeration_failure`): ≥ 3 readings, so the correlator
  sees nominal → high → critical.
- `combined_incident`: single high-severity event with all signals.
- `incident_recovery`: severe reading then a nominal reading one interval later.
- `telemetry_integrity_anomaly`: a ~500 km GPS jump in one interval, moving
  with `ignition_on=false`/`rpm=0`, high RPM while stationary, plus a
  duplicate `event_id` and an out-of-order event.

Config validation rejects a `SCENARIO_DURATION_SECONDS` that is below the
correlator's detection minimum, so misconfiguration cannot silently hide
incidents.

## 5. Kafka behaviour

- Topic: `KAFKA_OUTPUT_TOPIC` with `KAFKA_TOPIC_PREFIX` applied exactly once
  (default `x0-team_frostguard.telemetry.v2`).
- Key: `vehicle_id` → stable per-vehicle partitioning.
- `acks=all` + idempotence; bounded `retries`; delivery confirmed via callback.
- SASL_PLAINTEXT / SCRAM-SHA-512 credentials come only from env vars.

## 6. Operations

- Health/readiness: `GET /health` on `HEALTH_PORT` returns JSON with
  `ready`, `confirmed`, `failed`.
- SIGTERM/SIGINT: stop emitting → flush with timeout → close producer → stop
  health server.
- Stateless: no local disk state, no databases, no external APIs.

## 7. Run

```bash
pip install -r requirements.txt
cp .env.example .env   # fill credentials
export $(grep -v '^#' .env | xargs)
python -m src.main
```

Docker:

```bash
docker build -t frostguard-simulator .
docker run --rm --env-file .env -p 8080:8080 frostguard-simulator
```

Tests:

```bash
pytest tests/test_simulator.py -v
```
