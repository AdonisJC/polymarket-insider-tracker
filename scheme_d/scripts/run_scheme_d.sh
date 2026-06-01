#!/bin/bash
set -euo pipefail
MODE="${1:-scanner}"
RELEASE_DIR="/opt/openclaw/projects/polymarket-smart-money/releases/20260522-schemeD"
CURRENT_SRC="/opt/openclaw/projects/polymarket-smart-money/current/src"
VENV="/opt/openclaw/projects/polymarket-smart-money/shared/venv/bin/python"
DATA="/opt/openclaw/projects/polymarket-smart-money/shared/data"

export PYTHONPATH="${RELEASE_DIR}/src:${CURRENT_SRC}:${PYTHONPATH:-}"
export POLYMARKET_CACHE_DIR="${DATA}/cache"

case "${MODE}" in
    scanner)        exec ${VENV} ${RELEASE_DIR}/src/onchain_scanner.py ;;
    scorer)         exec ${VENV} ${RELEASE_DIR}/src/insider_scorer.py ;;
    reconciler)     exec ${VENV} ${RELEASE_DIR}/src/reconciler.py ;;
    trade-decision) exec ${VENV} ${RELEASE_DIR}/src/trade_decision.py ;;
    trade-intent-executor) exec ${VENV} ${RELEASE_DIR}/src/trade_intent_executor.py ;;
    *) echo "Unknown mode: ${MODE}"; exit 1 ;;
esac
