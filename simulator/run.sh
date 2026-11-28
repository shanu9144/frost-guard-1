#!/usr/bin/env bash
# Run the FrostGuard telemetry simulator reliably.
#
# Why this script exists:
#   * `python -m src.main` only works when the CWD is the project root that
#     contains `src/`, and only with the interpreter that has confluent-kafka
#     installed. This script pins both.
#
# Usage:
#   ./run.sh                # run the simulator
#   ./run.sh --help         # pass through any extra args
set -euo pipefail

# Always run from the directory this script lives in (the project root).
cd "$(dirname "$(readlink -f "$0")")"

VENV_PYTHON="${VENV_PYTHON:-/home/condense/workspace/.venv/bin/python}"

if [[ ! -x "$VENV_PYTHON" ]]; then
  echo "error: interpreter not found: $VENV_PYTHON" >&2
  echo "       create it with: python3 -m venv /home/condense/workspace/.venv" >&2
  exit 1
fi

# Ensure the runtime dependencies are importable by THIS interpreter.
if ! "$VENV_PYTHON" -c "import confluent_kafka" >/dev/null 2>&1; then
  echo "error: confluent-kafka is not importable by $VENV_PYTHON" >&2
  echo "       fix with: $VENV_PYTHON -m pip install -r requirements.txt -i https://pypi.tuna.tsinghua.edu.cn/simple" >&2
  exit 1
fi

exec "$VENV_PYTHON" -m src.main "$@"
