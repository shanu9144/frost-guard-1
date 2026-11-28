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
| `src/config.py` | Loads and validates all env vars; fails fast; builds the confluent-kafka (librdkafka) producer config; provides a credential-free `safe_summary()`. |
| `src/models.py` | `TelemetryEvent` → contract-compatible dict; omits unset optional fields so pipeline defaults apply; carries additive descriptive fields. |
| `src/scenarios.py` | The 8 scenario builders and the duration→event-count logic that satisfies the correlator thresholds. |
| `src/generator.py` | Seeded `random.Random`; weighted/random/sequential scenario selection; per-round vehicle assignment; event stream. |
| `src/producer.py` | Kafka producer wrapper: vehicle-ID keying, delivery callbacks, retry via librdkafka, flush+close on shutdown. |
| `src/main.py` | Startup validation, health endpoint, signal handling, emit loop, graceful shutdown. |
| `scripts/export_test_events.py` | Offline exporter: builds all 8 scenarios via the production `build_scenario()` and writes `integration_events.jsonl` (one JSON object per line). No Kafka, no credentials. |
| `tests/test_simulator.py` | pytest suite with a fake Kafka producer. |
| `tests/test_export_script.py` | Tests for the exporter: schema, thresholds, per-scenario behaviour, JSONL writing and CLI (filesystem mocked via `tmp_path`). |
| `Dockerfile` | Container image: Tsinghua-mirrored installs, non-root uid 10001, `ENTRYPOINT ["python","-m","src.main"]`, `EXPOSE 8080`. |
| `.dockerignore` | Keeps credentials, venvs, caches, Graphify artifacts and test output out of the build context. |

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

- Client: **confluent-kafka** (librdkafka) `>=2.3.0,<3.0.0` — replaces the
  earlier kafka-python dependency.
- Topic: `KAFKA_OUTPUT_TOPIC` with `KAFKA_TOPIC_PREFIX` applied exactly once
  (default `x0-team_frostguard.telemetry.v2`).
- Key: `vehicle_id` (UTF-8 bytes) → stable per-vehicle partitioning.
- `acks=all` + `enable.idempotence=true`; bounded `retries`; delivery confirmed
  via the `produce(callback=...)` delivery report (`(err, msg)`).
- `poll(0)` is called after each `produce` to serve callbacks and surface
  backpressure (`BufferError`) instead of growing the local queue unbounded.
- `flush()` takes no per-call timeout — the delivery deadline is
  `delivery.timeout.ms` (derived from `KAFKA_DELIVERY_TIMEOUT_SECONDS`).
  At-least-once delivery with an idempotent producer.
- Config uses librdkafka dotted property names (`bootstrap.servers`,
  `sasl.mechanism`, `sasl.username`, `sasl.password`, …). No serializer hooks:
  keys/values are handed over as `bytes`.
- Install/upgrade uses the Tsinghua PyPI mirror:
  `pip install -r requirements.txt -i https://pypi.tuna.tsinghua.edu.cn/simple`.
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

## 8. Offline integration export (pre-Docker check)

Before building the image, the correlator integration can be exercised with no
Kafka broker and no credentials:

```bash
source /home/condense/workspace/.venv/bin/activate
python -m pytest tests/ -v --tb=short --junitxml=verification-results.xml
python scripts/export_test_events.py --output integration_events.jsonl
```

**Last actual run:** 133 tests passed (exit 0); export exit 0 writing **41
events** (8/8 scenarios) to
`/home/condense/workspace/simulator/integration_events.jsonl`.

Design notes for the exporter:

- Reuses `src.scenarios.build_scenario()` — the same production code path the
  live Kafka producer serialises — so the JSONL schema is byte-identical to the
  wire format. No schema is re-implemented, so it cannot drift.
- Imports nothing from `src.producer` / `src.main`, so no Kafka client and no
  SASL credentials are ever required.
- Each scenario starts at its fixture base epoch (1000 s apart) and advances by
  the interval; `--passes N` shifts each repeat forward so timestamps never
  collide across passes.
- Duration is validated against the correlator minimum
  (`max(interval × 3, recovery cooldown 120 s)`) and rejected if too short, so a
  misconfigured export cannot silently hide thermal escalation or recovery.
- Output is UTF-8, LF-terminated, one compact JSON object per line; the CLI
  prints a machine-readable summary including `event_count` and `output_path`.
- Integrity anomalies (impossible GPS jump, ignition/RPM inconsistency,
  duplicate `event_id`, out-of-order record) are included, because the
  correlator's dedupe and ordering paths need to be exercised too.

---

## 9. Container build preparation (version `1.0.0`)

### 9.1 Dockerfile change

The Dockerfile previously copied only `src/`. It now also copies `scripts/`
and `README.md`:

```dockerfile
COPY src ./src
COPY scripts ./scripts   # offline exporter: sys.path-inserts project root,
                         # so it MUST sit at the same level as src/
COPY README.md ./README.md
```

**Why `scripts/` matters:** `scripts/export_test_events.py` runs
`sys.path.insert(0, <parent-of-scripts>)` then imports `src.scenarios`. Without
`/app/scripts/` alongside `/app/src/`, that import fails with
`ModuleNotFoundError: No module named 'src'`. It is an ops/diagnostics tool, not
an import-time dependency of the service.

Verified already-correct and left unchanged:

- Tsinghua mirror — `PIP_INDEX_URL`, `PIP_TRUSTED_HOST`, and explicit
  `-i https://pypi.tuna.tsinghua.edu.cn/simple` on every `pip install`.
- Non-root runtime — uid 10001 `appuser`, `chown -R appuser:appuser /app`.
- `ENTRYPOINT ["python", "-m", "src.main"]` → `main()` in `src/main.py`.
- `EXPOSE 8080` matching the `HEALTH_PORT` default; serves `/health`,
  `/healthz`, `/ready`, `/readyz`.
- `requirements.txt` copied and installed before source (layer caching).

### 9.2 `.dockerignore` exclusions

| Category | Patterns |
|---|---|
| **Credentials** | `.env`, `.env.*` (with `!.env.example` re-included), `*.pem`, `*.key`, `*.p12`, `credentials.json`, `secrets.json` |
| **Virtual environments** | `.venv/`, `venv/`, `env/`, `ENV/` |
| **Python caches** | `__pycache__/`, `**/__pycache__/`, `*.py[cod]`, `*.egg-info/`, `build/`, `dist/` |
| **Test artifacts** | `tests/`, `.pytest_cache/`, `.mypy_cache/`, `.ruff_cache/`, `.coverage`, `htmlcov/`, `verification-results.xml` |
| **Graphify artifacts** | `graphify/`, `.graphify/`, `graphify.json`, `graphify-out/`, `*.graphify`, `**/graphify/**` |
| **Generated fixtures** | `integration_events.jsonl` |
| **VCS / IDE** | `.git/`, `.github/`, `.idea/`, `.vscode/`, `.DS_Store` |
| **Local docs** | `AGENTS.md`, `PROJECT_CONTEXT.md`, `TASKS.md`, `VERIFICATION.md`, `walkthrough.md` |
| **Docker meta** | `Dockerfile`, `.dockerignore` |

A real `.env` file **was present** in the project directory — it is now
explicitly excluded and cannot enter the build context.

### 9.3 Build status — NOT BUILT

> **No container image was produced. There is no image URL, registry, or digest
> to report.** Any such value would be fabricated.

This environment has **no container runtime**. Verified directly:

```
absent:docker
absent:podman
absent:buildah
absent:nerdctl
absent:kaniko
absent:condense
=== socket ===
no docker.sock
```

No Docker socket, no CLI, and no Condense build tool is exposed to this session.

**Build via the Condense IDE:**

1. Open the **Condense** panel in the VS Code activity bar.
2. Open your project / **Build** view.
3. Set **Dockerfile path** → `simulator/Dockerfile`.
4. Set **build context** → `simulator/`.
5. Set **image tag / version** → `1.0.0`.
6. Click **Build**.
7. Read the generated image reference from the build log — that log value is
   authoritative.

**Build via Docker CLI:**

```bash
cd /home/condense/workspace/simulator
docker build -t frostguard-telemetry-simulator:1.0.0 .
docker images | grep frostguard-telemetry-simulator   # confirm tag exists
```

Then publish (substitute your real registry/namespace):

```bash
docker tag frostguard-telemetry-simulator:1.0.0 <registry>/<namespace>/frostguard-telemetry-simulator:1.0.0
docker push <registry>/<namespace>/frostguard-telemetry-simulator:1.0.0
```

### 9.4 Test evidence (real execution)

```bash
cd /home/condense/workspace/simulator
/home/condense/workspace/.venv/bin/python -m pytest tests/ -q --tb=short
```

```
........................................................................ [ 54%]
........................................................................ [100%]
133 passed in 1.64s
EXIT_CODE=0
```

| Metric | Value |
|---|---|
| Total collected | 133 |
| Passed | 133 |
| Failed | 0 |
| Exit code | **0** |
| Kafka | mocked — no broker or credentials needed |

### 9.5 Container-readiness checklist

- [x] Real entrypoint verified (`python -m src.main`)
- [x] All runtime files copied (`src/`, `scripts/`, `README.md`)
- [x] Dependencies install from the Tsinghua mirror
- [x] Runs as non-root (uid 10001)
- [x] Config sourced entirely from environment variables
- [x] `SIGTERM`/`SIGINT` handled — stop emitting, flush, close producer
- [x] Health endpoint on `HEALTH_PORT` for liveness/readiness
- [x] Stateless — no local disk state survives restart
- [x] `.dockerignore` excludes credentials, venvs, caches, Graphify artifacts
- [x] Tests pass — 133/133, exit 0
- [ ] **Image built** — blocked: no container runtime in this environment

### 9.6 Workspace-root Dockerfile — removed

`/home/condense/workspace/Dockerfile` was a **stale stub**. It referenced
`requirements.txt` and `src/` at the workspace root, but neither exists there —
both live under `simulator/`. A build from the root failed immediately with:

```
COPY requirements.txt ./
ERROR: failed to compute cache key: "requirements.txt" not found
```

It was verified unreferenced (no build script, doc, or manifest pointed at it),
then **deleted**. `simulator/Dockerfile` is now the single source of truth for
the container build.
