# TASKS.md — Work Queue

Status legend: `[ ]` not started · `[~]` in progress · `[x]` done

## Completed

- [x] Implement `src/config.py` — env config + fail-fast validation.
- [x] Implement `src/models.py` — contract-compatible `TelemetryEvent`.
- [x] Implement `src/scenarios.py` — all 8 scenarios + duration logic.
- [x] Implement `src/generator.py` — seeded generator + selection strategy.
- [x] Implement `src/producer.py` — Kafka producer with confirmations + shutdown.
- [x] Implement `src/main.py` — startup, health endpoint, signal handling.
- [x] Add `requirements.txt`, `Dockerfile`, `.gitignore`.
- [x] Add `env_variables.json` + `.env.example`.
- [x] Add `README.md`, `walkthrough.md`.
- [x] Add `tests/test_simulator.py` (core suite).
- [x] Add `tests/test_verification.py` (extended verification suite).
- [x] Add `AGENTS.md`, `PROJECT_CONTEXT.md`, `TASKS.md`, `VERIFICATION.md`,
      `AI_USAGE.md`.
- [x] Run full verification suite — 110 passed, 0 failed, exit code 0
      (recorded in `VERIFICATION.md`).

## In progress

- (none)

## Backlog / ideas

- [ ] Optional `--dry-run` mode that writes events to stdout instead of Kafka.
- [ ] Prometheus `/metrics` endpoint alongside `/health`.
- [ ] Configurable schema version override for forward-compatibility testing.

## Notes

- Verification results are recorded in `VERIFICATION.md` with real counts and
  exit codes — never assumed.
