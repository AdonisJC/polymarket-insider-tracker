#!/usr/bin/env bash

set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "usage: $0 <candidate-refresh|tracking-refresh|global-trades-refresh|onchain-indexer|live-position-sentinel|health-check|rule-review|trend-analysis|insider-scan>" >&2
  exit 64
fi

MODE="$1"
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd)"
PYTHON_BIN="$PROJECT_ROOT/venv/bin/python"
TMP_OUTPUT="$(mktemp -t polymarket-smart-money.${MODE}.XXXXXX)"

export PATH="/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin:$PATH"

cleanup() {
  rm -f "$TMP_OUTPUT"
}
trap cleanup EXIT

extract_summary() {
  "$PYTHON_BIN" - "$TMP_OUTPUT" <<'PY'
import pathlib
import sys

path = pathlib.Path(sys.argv[1])
lines = path.read_text(errors="replace").splitlines()

summary_start = None
for idx, line in enumerate(lines):
    if line.strip() == "Notification summary:":
        summary_start = idx + 1
        break

if summary_start is None:
    tail = [line for line in lines[-20:] if line.strip()]
    print("\n".join(tail[-8:]).strip())
    raise SystemExit(0)

summary = []
for line in lines[summary_start:]:
    stripped = line.strip()
    if not stripped:
        continue
    if stripped == "=" * 72:
        continue
    if stripped.startswith("Run log:"):
        break
    summary.append(line)

print("\n".join(summary).strip())
PY
}

cd "$PROJECT_ROOT"

if [[ ! -x "$PYTHON_BIN" ]]; then
  echo "[error] missing Python venv at $PYTHON_BIN" | tee "$TMP_OUTPUT" >&2
  exit 1
fi

LOCK_FILE="/run/polymarket-smart-money.${MODE}.lock"
exec 9>"$LOCK_FILE"
if ! flock -n 9; then
  echo "[skip] ${MODE} is already running; leaving existing run in control"
  exit 0
fi

if [[ "$MODE" == "onchain-indexer" ]]; then
  exec 8>"/run/polymarket-smart-money.onchain-rpc.lock"
  if ! flock -w 25 8; then
    echo "[skip] shared on-chain RPC worker is busy; next timer run will retry"
    exit 0
  fi
fi

set +e
"$PYTHON_BIN" "src/main.py" --mode "$MODE" >"$TMP_OUTPUT" 2>&1
STATUS=$?
set -e

cat "$TMP_OUTPUT"

SUMMARY="$(extract_summary)"
if [[ -n "$SUMMARY" ]]; then
  echo "[notification-disabled] summary generated locally; external push is disabled on this VPS" >&2
fi

exit "$STATUS"
