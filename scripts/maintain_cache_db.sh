#!/usr/bin/env bash
set -euo pipefail
PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="/srv/polymarket-insider-tracker/shared/polymarket-smart-money.env"
if [[ -f "$ENV_FILE" ]]; then
  set -a
  # shellcheck disable=SC1090
  . "$ENV_FILE"
  set +a
fi
PYTHON_BIN="$PROJECT_ROOT/venv/bin/python"
if [[ ! -x "$PYTHON_BIN" ]]; then
  echo "[cache-maintenance] missing Python venv at $PYTHON_BIN" >&2
  exit 1
fi
cd "$PROJECT_ROOT"
"$PYTHON_BIN" - <<'PY'
import os
import sqlite3
import sys
import time

sys.path.insert(0, os.path.join(os.getcwd(), 'src'))
from data_cache import PolymarketDataCache

cache = PolymarketDataCache.default()
path = cache.db_path
start = time.time()
print(f"[cache-maintenance] db={path}")
print(f"[cache-maintenance] size_before_mb={os.path.getsize(path) / 1024 / 1024:.2f}")
print(f"[cache-maintenance] stats_before={cache.stats()}")
print(f"[cache-maintenance] pruned={cache.prune_all(vacuum=False)}")
with sqlite3.connect(path, timeout=120) as conn:
    conn.execute('PRAGMA busy_timeout=120000')
    checkpoint = conn.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchall()
    page_count = conn.execute('PRAGMA page_count').fetchone()[0]
    freelist_count = conn.execute('PRAGMA freelist_count').fetchone()[0]
    page_size = conn.execute('PRAGMA page_size').fetchone()[0]
    free_mb = freelist_count * page_size / 1024 / 1024
    print(f"[cache-maintenance] wal_checkpoint={checkpoint}")
    print(f"[cache-maintenance] free_pages={freelist_count}/{page_count} free_mb={free_mb:.2f}")
    min_free_mb = float(os.getenv('POLYMARKET_CACHE_VACUUM_MIN_FREE_MB', '1024'))
    min_free_ratio = float(os.getenv('POLYMARKET_CACHE_VACUUM_MIN_FREE_RATIO', '0.20'))
    free_ratio = (freelist_count / page_count) if page_count else 0.0
    truthy = {'1', 'true', 'yes', 'on'}
    legacy_live = os.getenv('POLYMARKET_LIVE_TRADING_ENABLED', '0').strip().lower() in truthy
    core_mode_live = os.getenv('POLYMARKET_CORE_MODE', 'shadow').strip().lower() == 'live'
    core_live_enabled = os.getenv('POLYMARKET_CORE_LIVE_ENABLED', '0').strip().lower() in truthy
    live_enabled = legacy_live or core_mode_live or core_live_enabled
    if live_enabled and (free_mb >= min_free_mb or free_ratio >= min_free_ratio):
        print('[cache-maintenance] vacuum=deferred_live_trading_enabled')
    elif free_mb >= min_free_mb or free_ratio >= min_free_ratio:
        print('[cache-maintenance] vacuum=start')
        conn.execute('VACUUM')
        print('[cache-maintenance] vacuum=done')
    else:
        print('[cache-maintenance] vacuum=skipped')
print(f"[cache-maintenance] stats_after={cache.stats()}")
print(f"[cache-maintenance] size_after_mb={os.path.getsize(path) / 1024 / 1024:.2f}")
print(f"[cache-maintenance] elapsed_sec={time.time() - start:.1f}")
PY
