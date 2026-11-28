# PROJECT_CONTEXT.md — Architecture & Context

## 1. What this project is

The **FrostGuard Telemetry Simulator** is a stateless Python service that
generates synthetic cold-chain telemetry and publishes it to Kafka. It exists
so the FrostGuard correlator (`src/models.py` → `TelemetryEvent.from_dict` in
the downstream pipeline) can be exercised against every scenario it must
detect, without needing real vehicles.

The authoritative input schema lives in `TELEMETRY_CONTRACT.md` at the
workspace root. This simulator produces records byte-compatible with it.

## 2. High-level flow

```
 config (env) ─► ScenarioGenerator ─► scenarios.build_scenario
                        │                     │
                        ▼                     ▼
                 TelemetryEvent ──► to_dict() ──► JSON bytes
                        │
                        ▼
                 TelemetryProducer ──► Kafka (key = vehicle_id)
```

## 3. Module map

| Module | Responsibility |
|--------|----------------|
| `src/config.py` | Load + validate env config; build confluent-kafka (librdkafka) config; credential-free summary. |
| `src/models.py` | `TelemetryEvent` dataclass → contract-compatible dict. |
| `src/scenarios.py` | The 8 scenario builders + duration→event-count logic. |
| `src/generator.py` | Seeded RNG, scenario selection strategy, vehicle assignment, event stream. |
| `src/producer.py` | Kafka producer wrapper: keying, delivery callbacks, retry, graceful shutdown. |
| `src/main.py` | Startup validation, health endpoint, signal handling, emit loop. |

## 4. Scenarios

| Scenario | Signals | Expected correlator outcome |
|----------|---------|-----------------------------|
| `normal_transit` | Nominal, authorized, in geofence | No incident |
| `authorized_delivery` | Door open, stationary, authorized | `SUSPICIOUS_CARGO_ACCESS` @ MEDIUM |
| `unauthorized_movement` | Movement, not authorized | `UNAUTHORIZED_VEHICLE_MOVEMENT` @ HIGH |
| `suspicious_cargo_access` | Door + unauthorized movement outside geofence | CRITICAL |
| `refrigeration_failure` | Temp escalates high → critical | `REFRIGERATION_FAILURE` |
| `combined_incident` | Thermal breach + cargo access + unauthorized movement | `COMBINED_CARGO_SECURITY_AND_THERMAL_INCIDENT` |
| `incident_recovery` | Severe reading, then nominal | `INCIDENT_RECOVERY` marker |
| `telemetry_integrity_anomaly` | Impossible GPS jump, ignition/RPM inconsistency, duplicate + out-of-order | Integrity flags + dedupe/ordering paths |

## 5. Kafka contract

- **Topic:** `KAFKA_OUTPUT_TOPIC`, with `KAFKA_TOPIC_PREFIX` applied exactly once.
- **Key:** `vehicle_id` (stable per-vehicle partitioning).
- **Value:** UTF-8 JSON, one object per message.
- **Security:** `SASL_PLAINTEXT` / `SCRAM-SHA-512`.
- **Delivery:** `acks=all` + idempotence; bounded retries; delivery confirmed
  via callback.
- **Semantics:** at-least-once; duplicate `event_id`s are expected and are
  suppressed downstream.

## 6. Configuration surface

All via environment variables — see `env_variables.json` (schema) and
`.env.example` (sample values). Groups: Kafka connection, producer tuning,
simulation control (seed/interval/duration/selection), detection thresholds,
geofence, ops (health port, log level).

Validation rules (fail fast):
- SASL username + password required when the protocol starts with `SASL`.
- `THERMAL_CRITICAL_THRESHOLD_C` must be greater than `THERMAL_HIGH_THRESHOLD_C`.
- `EVENT_INTERVAL_SECONDS` must be > 0.
- `SCENARIO_DURATION_SECONDS` must be ≥ the correlator's detection minimum.
- `SCENARIO_SELECTION` ∈ {weighted, random, sequential}.

## 7. Runtime model

- Stateless; no local disk state.
- Health/readiness on `HEALTH_PORT` (`GET /health`).
- SIGTERM/SIGINT → stop emitting → flush with timeout → close producer.
- Designed to run as a Condense custom transform on Kubernetes.

## 8. Constraints

- No external APIs, ML models or databases.
- Credentials only from the environment; never logged or committed.
- All files under `/home/condense/workspace`.
- Not deployed by this project's tooling.
