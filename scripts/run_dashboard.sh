#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd)"
PYTHON_BIN="$PROJECT_ROOT/venv/bin/python"
HOST="${POLYMARKET_DASHBOARD_HOST:-0.0.0.0}"
PORT="${POLYMARKET_DASHBOARD_PORT:-8787}"

cd "$PROJECT_ROOT"

if [[ ! -x "$PYTHON_BIN" ]]; then
  echo "[error] missing Python venv at $PYTHON_BIN" >&2
  exit 1
fi

exec "$PYTHON_BIN" "$PROJECT_ROOT/src/dashboard_server.py" --host "$HOST" --port "$PORT"
