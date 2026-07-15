#!/usr/bin/env bash
set -euo pipefail

MODE="${1:-audit}"
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
SQLITE_RUNTIME="${POLYMARKET_SQLITE_RUNTIME:-/srv/polymarket-insider-tracker/shared/sqlite/current}"
if [[ -z "${POLYMARKET_CORE_DB:-}" && -f "${PROJECT_ROOT}/data/trading-core/trading-core-v2.sqlite3" ]]; then
  # Production releases use a shared data symlink.  Keep ad-hoc operator CLI
  # invocations on the same canonical database as systemd even when its
  # EnvironmentFile was not imported into the interactive shell.
  export POLYMARKET_CORE_DB="${PROJECT_ROOT}/data/trading-core/trading-core-v2.sqlite3"
fi
if [[ -f "${SQLITE_RUNTIME}/lib/libsqlite3.so.0" ]]; then
  export LD_LIBRARY_PATH="${SQLITE_RUNTIME}/lib${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
fi
PYTHON="${PROJECT_ROOT}/venv/bin/python"

if [[ ! -x "${PYTHON}" ]]; then
  PYTHON="${PROJECT_ROOT}/.venv/bin/python"
fi
if [[ ! -x "${PYTHON}" ]]; then
  echo "trading core virtualenv python not found" >&2
  exit 1
fi

export PYTHONPATH="${PROJECT_ROOT}/src:${PYTHONPATH:-}"
cd -- "${PROJECT_ROOT}"

case "${MODE}" in
  init) exec "${PYTHON}" scripts/trading_core.py init ;;
  audit) exec "${PYTHON}" scripts/trading_core.py audit ;;
  account-sync) exec "${PYTHON}" scripts/trading_core.py sync-account ;;
  onchain-cache-sync) exec "${PYTHON}" scripts/trading_core.py sync-onchain-cache ;;
  collateral-sync) exec "${PYTHON}" scripts/trading_core.py sync-collateral ;;
  rebuild-history) exec "${PYTHON}" scripts/trading_core.py rebuild-history ;;
  clob-stream) exec "${PYTHON}" scripts/trading_core.py stream-clob ;;
  shadow-once) exec "${PYTHON}" scripts/trading_core.py shadow-once ;;
  refresh-universe) exec "${PYTHON}" scripts/trading_core.py refresh-universe ;;
  geoblock-check) exec "${PYTHON}" scripts/trading_core.py geoblock-check ;;
  import-external-positions) exec "${PYTHON}" scripts/trading_core.py import-external-positions ;;
  market-make-once) exec "${PYTHON}" scripts/trading_core.py market-make-once ;;
  market-make) exec "${PYTHON}" scripts/trading_core.py market-make ;;
  maker-admission) exec "${PYTHON}" scripts/trading_core.py maker-admission ;;
  maker-reconcile-lifecycle) exec "${PYTHON}" scripts/trading_core.py maker-reconcile-lifecycle ;;
  reconcile-market-resolutions) shift; exec "${PYTHON}" scripts/trading_core.py reconcile-market-resolutions "$@" ;;
  maker-user-stream) exec "${PYTHON}" scripts/trading_core.py maker-user-stream ;;
  maintain-core) exec "${PYTHON}" scripts/trading_core.py maintain-core ;;
  backup-core) shift; exec "${PYTHON}" scripts/trading_core.py backup-core "$@" ;;
  redeem-account-positions) shift; exec "${PYTHON}" scripts/trading_core.py redeem-account-positions "$@" ;;
  normalize-account-collateral) shift; exec "${PYTHON}" scripts/trading_core.py normalize-account-collateral "$@" ;;
  arm-live) shift; exec "${PYTHON}" scripts/trading_core.py arm-live "$@" ;;
  revoke-live) shift; exec "${PYTHON}" scripts/trading_core.py revoke-live "$@" ;;
  dashboard) exec "${PYTHON}" -m trading_core.dashboard_api ;;
  *) echo "unknown trading core mode: ${MODE}" >&2; exit 2 ;;
esac
