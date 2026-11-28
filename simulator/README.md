# FrostGuard Telemetry Simulator

A deterministic, configuration-driven telemetry simulator that publishes
FrostGuard-shaped events to Kafka, keyed by `vehicle_id`. It produces the
scenarios documented in `TELEMETRY_CONTRACT.md`, including combined
security + thermal incidents, incident recovery, and telemetry-integrity
anomalies (impossible GPS movement and ignition/RPM inconsistencies).

## What it does

- Generates events that are byte-compatible with `TelemetryEvent.from_dict`
  (`event_id`, `vehicle_id`, `sequence`, `timestamp` required; optional fields
  omitted when unset so pipeline defaults apply).
- Emits scenarios with **configurable duration, random seed, event interval
  and scenario selection**, with durations that satisfy the correlator's
  detection thresholds (thermal escalation needs ≥ 3 readings ≥ interval
  apart; recovery needs a severe reading followed by a nominal one).
- Publishes one UTF-8 JSON object per Kafka message, using the vehicle ID as
  the Kafka key.
- Confirms delivery via producer callbacks, retries with bounded exponential
  backoff, and shuts down gracefully on SIGTERM/SIGINT (flush + close).
- Exposes a health/readiness HTTP endpoint for Kubernetes probes.

## Scenarios

| Scenario | Purpose |
|----------|---------|
| `normal_transit` | Nominal cold-chain transit, authorized movement |
| `authorized_delivery` | Door open while stationary & authorized → cargo access (MEDIUM) |
| `unauthorized_movement` | Movement without authorization (HIGH) |
| `suspicious_cargo_access` | Door open + unauthorized movement outside geofence (CRITICAL) |
| `refrigeration_failure` | Temperature escalates past high then critical thresholds |
| `combined_incident` | Thermal breach + cargo access + unauthorized movement together |
| `incident_recovery` | Severe reading followed by a nominal one → recovery marker |
| `telemetry_integrity_anomaly` | Impossible GPS jump, ignition/RPM inconsistency, duplicate + out-of-order |

## Configuration

All settings come from environment variables (see `env_variables.json` and
`.env.example`). Key ones:

- Kafka: `KAFKA_BROKER_URL`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`,
  `KAFKA_SECURITY_PROTOCOL=SASL_PLAINTEXT`,
  `KAFKA_SASL_MECHANISM=SCRAM-SHA-512`,
  `KAFKA_TOPIC_PREFIX=x0-team_`,
  `KAFKA_OUTPUT_TOPIC=x0-team_frostguard.telemetry.v2`
- Simulation: `RANDOM_SEED`, `EVENT_INTERVAL_SECONDS`,
  `SCENARIO_DURATION_SECONDS`, `SCENARIO_SELECTION` (weighted/random/sequential),
  `VEHICLE_COUNT`, `LOOP_FOREVER`
- Thresholds (must mirror the correlator): `THERMAL_HIGH_THRESHOLD_C`,
  `THERMAL_CRITICAL_THRESHOLD_C`, `ALLOWED_GEOFENCE_IDS`

Credentials are read from the environment only and are never logged or
hardcoded.

## Run locally

```bash
pip install -r requirements.txt
cp .env.example .env        # fill in real credentials
export $(grep -v '^#' .env | xargs)
python -m src.main
```

## Build & run with Docker

```bash
docker build -t frostguard-simulator .
docker run --rm --env-file .env -p 8080:8080 frostguard-simulator
```

## Tests

```bash
pip install -r requirements.txt pytest -i https://pypi.tuna.tsinghua.edu.cn/simple
python -m pytest tests/ -v --tb=short --junitxml=verification-results.xml
```

The tests mock the Kafka producer and cover contract schema compatibility, all
eight scenarios, GPS continuity, identity stability, unique event IDs,
chronological timestamps, configurable durations, Kafka keys, delivery
confirmation/failure handling and configuration validation. No broker or real
credentials are required.

## Offline integration export

To exercise the FrostGuard correlator before building the Docker image, export
telemetry for every scenario to a single JSONL file — no Kafka broker and no
credentials required:

```bash
python scripts/export_test_events.py --output integration_events.jsonl
```

Options: `--interval` (seconds between events, default 60), `--duration`
(seconds, default 240 — clamped up to the correlator detection minimum),
`--passes` (repeat the scenario set with offset timestamps), `--thermal-high`,
`--thermal-critical`, `--geofences`.

The script reuses the production scenario builders, so the exported records are
schema-identical to what the live producer publishes. It prints a
machine-readable summary with the event count and output path. Last run: **41
events across 8 scenarios** → `integration_events.jsonl`.

## Project documents

| File | Purpose |
|------|---------|
| `AGENTS.md` | Working guide for AI agents / contributors |
| `PROJECT_CONTEXT.md` | Architecture and context |
| `TASKS.md` | Work queue |
| `VERIFICATION.md` | Test evidence (real counts + exit codes) |
| `AI_USAGE.md` | AI assistance disclosure |
| `walkthrough.md` | Design walkthrough |

## Notes

- Delivery semantics: at-least-once. Duplicate `event_id`s are expected and
  suppressed by the downstream correlator.
- No external APIs, ML models or databases are used.
- The service is stateless and container-friendly; all config is injected via
  environment variables.
