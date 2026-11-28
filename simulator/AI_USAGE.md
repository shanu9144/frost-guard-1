# AI_USAGE.md — AI Assistance Disclosure

## Purpose

This document records how AI assistance was used to build and verify the
FrostGuard Telemetry Simulator, for transparency and auditability.

## Tooling

- **Agent:** Vapr coding agent (GitHub Copilot / Condense platform).
- **Model:** vapr-coding-agent.
- **Human role:** Provided requirements, approved the plan, and reviewed output.

## What AI produced

- All source files under `src/` (`config.py`, `models.py`, `scenarios.py`,
  `generator.py`, `producer.py`, `main.py`, `__init__.py`).
- Both test modules under `tests/`.
- Baseline files: `requirements.txt`, `Dockerfile`, `.gitignore`,
  `env_variables.json`, `.env.example`.
- Documentation: `README.md`, `AGENTS.md`, `PROJECT_CONTEXT.md`, `TASKS.md`,
  `VERIFICATION.md`, `AI_USAGE.md`, `walkthrough.md`.

## How the schema was derived

The event schema was derived from the human-provided `TELEMETRY_CONTRACT.md`
at the workspace root (itself describing `src/models.py` and `src/rules.py` of
the downstream FrostGuard pipeline). No business logic was changed; the
simulator only *produces* records compatible with that contract.

## Verification honesty

- Tests were actually executed (see `VERIFICATION.md` for counts and exit
  codes copied from real output).
- Kafka is mocked; no real credentials or broker were used during testing.
- No claim of verification is made without recorded execution evidence.

## Bugs found and fixed during the build

1. **`Config` dataclass field order** — a defaulted field (`allowed_geofence_ids`)
   preceded non-defaulted fields, causing a `TypeError` at import. Fixed by
   reordering so defaulted fields come last.
2. **`load_config` mutated `os.environ`** — injecting an env mapping leaked
   into the process environment, making tests order-dependent. Refactored to
   use an isolated `_SOURCE` mapping restored after each load.
3. **Runner test assumption** — the test assumed 5 events were always
   available in a round; single-event scenarios ended the stream early. The
   test was corrected to derive its target from the actual plan.

## Human responsibilities

- Review all generated code before production use.
- Supply real credentials via environment variables (never committed).
- Decide when/where to deploy (this project does not deploy).
