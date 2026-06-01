#!/usr/bin/env bash
set -euo pipefail
PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
DATA_DIR="${POLYMARKET_DATA_DIR:-$PROJECT_ROOT/data}"
LOG_DIR="$DATA_DIR/logs"
RETENTION_DAYS="${POLYMARKET_LOG_RETENTION_DAYS:-30}"

if [[ ! -d "$LOG_DIR" ]]; then
  echo "[logs] missing log dir: $LOG_DIR"
  exit 0
fi

BEFORE=$(find "$LOG_DIR" -type f -name 'run-*.log' | wc -l)
DELETED=$(find "$LOG_DIR" -type f -name 'run-*.log' -mtime +"$RETENTION_DAYS" -print -delete | wc -l)
AFTER=$(find "$LOG_DIR" -type f -name 'run-*.log' | wc -l)
echo "[logs] retention_days=$RETENTION_DAYS before=$BEFORE deleted=$DELETED after=$AFTER dir=$LOG_DIR"
