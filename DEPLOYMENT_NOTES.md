# Polymarket Market Maker Deployment Notes

Deployment date: `2026-07-12` (maker-production-r20)
Target host: Ubuntu 22.04 x64 (神舟 mini PC)

## Layout

- Release directory: `/srv/polymarket-insider-tracker/releases/20260712-maker-production-r20`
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

### Timers

| Timer | Frequency | Activates |
|---|---|---|
| polymarket-trading-core-onchain-cache | 1 min | Bridge Polygon fills → canonical events |
| polymarket-trading-core-geoblock | 5 min | Fail-closed trading-egress eligibility |
| polymarket-trading-core-account | 5 min | Account truth sync |
| polymarket-trading-core-audit | 5 min | System audit |
| polymarket-trading-core-universe | 15 min | Refresh active token universe |
| polymarket-trading-core-maker-admission | daily | Publish maker forward admission |
| polymarket-smart-money-onchain-indexer | 3 min | Polygon OrderFilled indexer |
| polymarket-smart-money-account-truth | 5 min | Account truth publisher |
| polymarket-smart-money-log-cleanup | daily | Log cleanup |
| polymarket-smart-money-cache-maintenance | weekly | Cache DB maintenance |

### Stopped (legacy)

- `polymarket-trading-core-shadow.timer` — stopped + disabled (replaced by Maker Shadow)
- `polymarket-trading-core-maker-user.service` — stopped + disabled during Shadow
- `polymarket-smart-money-reconciler.timer` — stopped + disabled
- `polymarket-smart-money-live-position-sentinel.timer` — stopped + disabled
- `polymarket-smart-money-global-trades-refresh.timer` — stopped + disabled

## Verification checklist

1. `shared/venv/bin/python` exists and is executable
2. `shared/data/trading-core/trading-core-v2.sqlite3` exists and is readable
3. `shared/polymarket-smart-money.env` contains required settings
4. `systemctl list-timers 'polymarket*'` shows active timers
5. `curl -s http://localhost:8787/api/overview` returns JSON with `mode: shadow`
6. `python -m unittest discover -s src/tests` passes (146 tests)
7. `journalctl -u polymarket-trading-core-onchain-cache.service -n 5` shows `confirmed_cache_complete: true`

## r20 promotion contract

- Promotion is complete only after `current` resolves to `20260712-maker-production-r20`.
- CLOB, Dashboard, and Maker services must be active; Maker Admission timer must be enabled.
- Maker user stream must remain inactive in Shadow.
- 146 tests must pass on the host and SQLite `quick_check` must be `ok` before r20 promotion.
- Maker strategy/evidence identity is `maker-as-v3 / maker-feed-v2:<evidence_profile fingerprint>`; r19 or mismatched critical-config evidence is retained but excluded from r20 Admission.
- CLOB subscribes only to the bounded hot execution universe and follows atomic Token-file changes without restarting the systemd service.
- `polymarket-trading-core-shadow.timer` must remain disabled as a redundant legacy direction worker; Maker Shadow is the only active trading-research worker.
- `polymarket-trading-core-geoblock.timer` must publish fail-closed trading-egress eligibility every five minutes.
- Stable Shadow quotes must retain queue priority; verified active risk must remain below the configured 100 USDC cap.
- Live maker orders, active arms, and `ACK_UNKNOWN` maker orders must all be zero.
- Maker Admission is fail-closed until at least 28 days, 500 fills, positive net PnL, positive daily-PnL lower confidence bound, and acceptable drawdown.
- System audit currently blocks Live on 33 imported historical redeemable positions (`unlinked_positions`). Redemption is a separate real-money operation and was not executed during deployment.
- The deployed hot universe contains 80 execution Token IDs; the adjacent discovery file contained 1,454 Token IDs at final verification and changes on each refresh.
- The post-microbatch canary persisted 47,948 CLOB events with 110 throttled shard/aggregate watermark records and observed zero backpressure disconnects or SQLite lock errors. This is a short deployment canary, not the required 24-hour reliability proof.
- A later Hanoi path outage produced one heartbeat deadline at 05:30:30 UTC; CLOB reconnected at 05:30:37 and Maker resumed by 05:30:54. Recovery was fail-closed with no SQLite backpressure/lock, but this confirms the current proxy path is Shadow-grade rather than Live-grade.
- The final Maker snapshot had 2 resting Shadow orders, zero worker errors, no unsubscribed target markets, and `degraded` status because only healthy/economic markets remain active. Counts are observations, not profitability evidence.
- Mihomo fallback selected Hanoi: 3/3 checks succeeded at 535–578 ms; Japan succeeded 1/3 and remains backup only. The official geoblock endpoint reported the Hanoi/VN egress unblocked during deployment.
- Consistent pre-r20 backup (WAL checkpoint clean, SHA-256 verified): `/srv/polymarket-insider-tracker/shared/backups/r20-pre-consistent-20260712T044628Z`.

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
