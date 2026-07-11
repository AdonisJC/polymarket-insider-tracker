#!/usr/bin/env bash
set -euo pipefail

MODE="${1:-scanner}"
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
SCHEME_ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
PROJECT_ROOT="$(cd -- "${SCHEME_ROOT}/.." && pwd)"
CURRENT_SRC="${PROJECT_ROOT}/src"
VENV="${PROJECT_ROOT}/venv/bin/python"
DATA="${PROJECT_ROOT}/data"

export PYTHONPATH="${SCHEME_ROOT}/src:${CURRENT_SRC}:${PYTHONPATH:-}"
export POLYMARKET_CACHE_DIR="${DATA}/cache"

case "${MODE}" in
    scanner)        exec "${VENV}" "${SCHEME_ROOT}/src/onchain_scanner.py" ;;
    scorer)         exec "${VENV}" "${SCHEME_ROOT}/src/insider_scorer.py" ;;
    reconciler)     exec "${VENV}" "${SCHEME_ROOT}/src/reconciler.py" ;;
    trade-decision) exec "${VENV}" "${SCHEME_ROOT}/src/trade_decision.py" ;;
    trade-intent-executor) exec "${VENV}" "${SCHEME_ROOT}/src/trade_intent_executor.py" ;;
    *) echo "Unknown mode: ${MODE}"; exit 1 ;;
esac
