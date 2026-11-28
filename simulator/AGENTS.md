# AGENTS.md — Working Guide for AI Agents

This file tells any AI coding agent (or human contributor) how to work safely
and effectively in this repository.

## Project identity

- **Name:** FrostGuard Telemetry Simulator
- **Language:** Python 3.11+ (verified on 3.12)
- **Type:** Stateless Kafka producer / synthetic telemetry generator
- **Location:** `/home/condense/workspace/simulator`

## Hard rules — never violate

1. **Never expose credentials.** Broker address, SASL username and password
   come only from environment variables. Never hardcode, log, print, or commit
   them. Never read or echo `.env`.
2. **All files stay under `/home/condense/workspace`.**
3. **Use the mandatory PyPI mirror** for every install:
   `https://pypi.tuna.tsinghua.edu.cn/simple`
4. **No external APIs, ML models or databases.** The simulator is pure logic +
   Kafka.
5. **Do not deploy.** Building and testing is fine; shipping is out of scope.
6. **Do not claim verification without execution evidence.** Report real test
   counts, failures and exit codes — never assume a pass.

## Before making changes

1. Read `PROJECT_CONTEXT.md` for architecture.
2. Read `TELEMETRY_CONTRACT.md` (workspace root) for the exact input schema.
3. Read `TASKS.md` for the current work queue.

## After making changes

1. Update the relevant source file(s) under `src/`.
2. Add or update tests under `tests/`.
3. Run the verification command (see `VERIFICATION.md`).
4. Update `TASKS.md` and `VERIFICATION.md` with actual results.
5. If environment variables changed, update both `env_variables.json` and
   `.env.example`.

## Conventions

- Configuration is read **only** from environment variables.
- Fail fast at startup on invalid config (`ConfigError`).
- Handle SIGTERM/SIGINT: stop emitting, flush, close the producer.
- Keep the service stateless — no local disk state that must survive a restart.
- Mock all Kafka I/O in tests; tests must run without a broker or credentials.
- `env_variables.json`: `env_name` is UPPER_SNAKE_CASE; `about_variable` is
  ≤ 45 characters; only `String|Integer|Float|Boolean|Password` types.

## Commands

```bash
# Activate the shared virtual environment
source /home/condense/workspace/.venv/bin/activate

# Install dependencies (mandatory mirror)
pip install -r requirements.txt -i https://pypi.tuna.tsinghua.edu.cn/simple

# Run the full verification suite
python -m pytest tests/ -v --tb=short --junitxml=verification-results.xml
```

## Off-limits

- `.env` (gitignored; may hold real credentials)
- Any file outside `/home/condense/workspace`
