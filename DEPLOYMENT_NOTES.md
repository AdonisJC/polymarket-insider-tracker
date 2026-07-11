# Polymarket Market Maker Deployment Notes

Deployment date: `2026-07-11` (maker-production-r19)
Target host: Ubuntu 22.04 x64 (神舟 mini PC)

## Layout

- Release directory: `/srv/polymarket-insider-tracker/releases/20260711-maker-production-r19`
- Current symlink: `/srv/polymarket-insider-tracker/current`
- Shared data: `/srv/polymarket-insider-tracker/shared/data`
- Shared virtualenv: `/srv/polymarket-insider-tracker/shared/venv`
- Environment file: `/srv/polymarket-insider-tracker/shared/polymarket-smart-money.env`
- Core DB: `/srv/polymarket-insider-tracker/shared/data/trading-core/trading-core-v2.sqlite3`

## Runtime model

- Scheduling uses `systemd` timers + long-running services
- Unified entrypoint: `scripts/run_trading_core.sh <mode>`
- Dashboard entrypoint: `scripts/run_trading_core.sh dashboard`
- Default mode: `shadow` (real public books/trades, persistent simulated orders and conservative queue-based fills; no exchange orders)

## Active services

### Long-running (Type=simple)

| Service | Description |
|---|---|
| polymarket-trading-core-clob | CLOB WebSocket market stream |
| polymarket-smart-money-dashboard | Dashboard API server (port 8787) |
| polymarket-trading-core-maker | Durable shadow market-maker worker |
| polymarket-trading-core-maker-user | Authenticated confirmed fill stream (live only) |

### Timers

| Timer | Frequency | Activates |
|---|---|---|
| polymarket-trading-core-onchain-cache | 1 min | Bridge Polygon fills → canonical events |
| polymarket-trading-core-shadow | 30 sec | Shadow decision worker |
| polymarket-trading-core-account | 5 min | Account truth sync |
| polymarket-trading-core-audit | 5 min | System audit |
| polymarket-trading-core-universe | 15 min | Refresh active token universe |
| polymarket-trading-core-maker-admission | daily | Publish maker forward admission |
| polymarket-smart-money-onchain-indexer | 3 min | Polygon OrderFilled indexer |
| polymarket-smart-money-account-truth | 5 min | Account truth publisher |
| polymarket-smart-money-log-cleanup | daily | Log cleanup |
| polymarket-smart-money-cache-maintenance | weekly | Cache DB maintenance |

### Stopped (legacy)

- `polymarket-smart-money-reconciler.timer` — stopped + disabled
- `polymarket-smart-money-live-position-sentinel.timer` — stopped + disabled
- `polymarket-smart-money-global-trades-refresh.timer` — stopped + disabled

## Verification checklist

1. `shared/venv/bin/python` exists and is executable
2. `shared/data/trading-core/trading-core-v2.sqlite3` exists and is readable
3. `shared/polymarket-smart-money.env` contains required settings
4. `systemctl list-timers 'polymarket*'` shows active timers
5. `curl -s http://localhost:8787/api/overview` returns JSON with `mode: shadow`
6. `python -m unittest discover -s src/tests` passes (98 tests)
7. `journalctl -u polymarket-trading-core-onchain-cache.service -n 5` shows `confirmed_cache_complete: true`

## r19 verified runtime

- `current` resolves to `20260711-maker-production-r19`.
- CLOB, Dashboard, and Maker services are active; Maker Admission timer is enabled.
- Maker user stream is intentionally inactive in Shadow.
- 98 tests pass on the host and SQLite `quick_check` is `ok`.
- Stable Shadow quotes retain queue priority; verified active risk is below the configured 100 USDC cap.
- Live maker orders, active arms, and `ACK_UNKNOWN` maker orders are all zero.
- Maker Admission is fail-closed until at least 28 days, 500 fills, positive net PnL, positive daily-PnL lower confidence bound, and acceptable drawdown.
- System audit currently blocks Live on 33 imported historical redeemable positions (`unlinked_positions`). Redemption is a separate real-money operation and was not executed during deployment.
- The verified snapshot had 19 resting Shadow orders and approximately 95.019 USDC active risk under the 100 USDC cap; these counts are observations, not fixed configuration or profitability evidence.
- A steady Maker cycle was observed at approximately 0.23 seconds. The configured 5-second interval controls when the next check begins; unchanged quotes are retained rather than canceled and recreated.
- Pre-r19 database backup: `/srv/polymarket-insider-tracker/shared/backups/trading-core-v2-pre-r19.sqlite3`.

## CLI commands

```bash
# Initialize / audit
scripts/run_trading_core.sh init
scripts/run_trading_core.sh audit

# Data sync
scripts/run_trading_core.sh account-sync
scripts/run_trading_core.sh onchain-cache-sync
scripts/run_trading_core.sh refresh-universe

# Market making
scripts/run_trading_core.sh market-make-once
scripts/run_trading_core.sh market-make
scripts/run_trading_core.sh maker-admission

# Reconciliation
scripts/run_trading_core.sh import-external-positions

# Dashboard
scripts/run_trading_core.sh dashboard

# Live arm (shadow stage: do NOT execute)
scripts/run_trading_core.sh arm-live
scripts/run_trading_core.sh revoke-live
```

## Deployment procedure

1. Copy new code to `releases/<new-version>/`
2. Run `py_compile` and `systemd-analyze verify`
3. Atomically switch `current` symlink: `ln -sfn <new-version> /srv/polymarket-insider-tracker/current`
4. `systemctl daemon-reload`
5. Restart only affected services
6. Run verification checklist
7. Clean up old release after confirmation
