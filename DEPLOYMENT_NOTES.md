# Polymarket Market Maker Deployment Notes

## 2026-07-17 maker-condition-v5 queue-aware control

- Production release: `20260717-maker-condition-v5.1.2-final`.
- Strategy/data identities advance to `maker-condition-v5 / maker-feed-v5:<profile fingerprint>` with evidence profile schema 10. v4 remains immutable historical evidence.
- Schema 12 adds the quote-intent, lifecycle-decision and execution-command control plane; schema 13 adds immutable Live arm reservations; schema 14 adds content-hashed frozen Shadow markout model artifacts. Existing order, fill, inventory and PnL ledgers remain authoritative.
- Exact-target re-quoting is replaced by queue-preserving Intent envelopes and one lifecycle controller. Short feed interruptions freeze mutations while the last trustworthy book remains inside the existing stale bound.
- Market allocation is incumbent-aware; score jitter alone cannot donate queue priority.
- Venue effects use a durable command Outbox. Worker restart reconciles unresolved commands before allowing new exposure.
- Research and production evidence are separate generations. Production can only read an immutable artifact containing exact Shadow sample IDs, absolute training bounds and a content hash, with Research disabled; its financial evidence starts from zero. A predeclared side/price-decile stratum permits supported new tokens without learning on production outcomes.
- `/api/maker-v5` is the current Dashboard endpoint; `/api/maker-v4` remains a compatibility alias.
- Deployment remains Shadow-only. Live must not be enabled until the independent v5 Admission and separately authorized tiny-live canary pass.
- Pre-deployment verification: 306 tests, Python compilation, JavaScript syntax, repeated schema-14 migration, SQLite `quick_check`, Git whitespace checks and CodeGraph sync all passed.
- v5.1 closes the production-observed dual-price-authority defect: a fresh order, its queue estimate, risk notional, outbox payload and venue request are now derived only from the same immutable `QuoteIntent` revision. Raw condition-plan prices cannot bypass tick alignment, and lifecycle validation rejects prices that are numerically inside an envelope but off tick.
- v5.1.2 closes the remaining execution invariants: candidate value is evaluated at the immutable placement Tick; each BUY intent carries the exact ConditionPlan-approved notional authority for both fresh and incumbent orders; existing lane reservations are separated from incremental ADD capacity so a saturated but compliant book stays queued without double-counting risk; portfolio terminal risk is reconstructed from every strategy inventory and every active/unknown BUY after unresolved-command reconciliation but before every other cycle early return, health check or target filter, and charges only positive plan deltas. An incomplete identity globally revokes BUY authority; an over-limit but complete baseline permits only BUYs whose every fill subset is non-worsening and whose full fill strictly reduces terminal risk. Unresolved Outbox recovery remains the first mutating action, so a prepared PENDING SUBMIT cannot be polluted by a premature cancel. Order metadata, stable client identity and Outbox payload are derived from the intent rather than diagnostics; one persisted ADD decision atomically prepares exactly one order and one SUBMIT command; and freshness, evidence partition, book-token identity, size, Tick, two-sided book and post-only boundaries are rechecked before any side effect. Pre-v5.1.2 intents remain immutable audit evidence but fail closed as executable mandates.

## 2026-07-16 maker-condition-v4 observability dashboard

- Production release: `20260716-maker-v4-dashboard-final`.
- The Dashboard is an observability-only release: maker strategy, risk parameters, Admission rules, database schema and Live gates are unchanged.
- `/api/maker-v4` reads the exact current `(mode, strategy_version, evidence_profile)` partition and returns worker identity, funnel, local quarantine reasons, actual fill markouts, independent event episodes, condition/portfolio risk, active orders and the latest formal Admission result.
- SQLite is opened with URI `mode=ro` and `PRAGMA query_only=ON`; the service has no write or trading path. A five-second backend cache and ten-second four-endpoint frontend poll keep the multi-gigabyte production database load bounded.
- The UI has four responsive views: Forward Admission, Fill Evidence, Risk & Orders, and System Health. Legacy `/api/all` remains compatible for old clients but the v4 UI does not poll it.
- Pre-deployment verification: 213 tests passed; JavaScript syntax, Python compilation and Git whitespace checks passed; desktop and 390 px mobile browser QA had no overflow or console errors.
- A green Dashboard is operational visibility, not profitability proof. Live stays disabled until the independent v4 Admission contract and a separately authorized tiny-live canary pass.

## 2026-07-16 maker-condition-v4 rollout

- Production release: `20260716-maker-condition-v4c-final`.
- Runtime remains `shadow`; `POLYMARKET_CORE_LIVE_ENABLED=0`, there are no active Live orders and no active Live arm.
- Strategy/evidence identities are `maker-condition-v4` and `maker-feed-v4:<critical-config fingerprint>`. Older v3 fills, PnL and inventory remain auditable, but cannot satisfy or contaminate v4 Admission.
- The quote planner now operates at binary-condition level: it evaluates every pending BUY-fill subset, recognizes only complete equal-share YES/NO sets as bounded terminal value, and enforces condition and portfolio worst-case-loss limits before orders are reserved.
- Market phase is explicit (`NORMAL`, `REDUCE_ONLY`, `EXIT_ONLY`, `TERMINAL`). Scheduled in-play markets without a dedicated fair-value model cannot open inventory.
- Admission uses actual fill markouts, fixed independent resolved-event samples and event-block bootstrap confidence bounds. It requires at least 28 days, 500 fills, 50 closed independent events, positive conservative evidence and complete-enough markout coverage.
- Missing or one-sided data is quarantined per market/condition. It does not trigger a portfolio-wide kill switch unless a genuinely global invariant fails.
- Historical lifetime valuation is intentionally isolated from current v4 exact metrics. An unvalued legacy position is reported as `historical_lifetime_valuation_incomplete` and cannot erase current v4 risk or PnL evidence.
- Gamma short UTC offsets such as `+00` are normalized at the market-phase boundary, so an already-started scheduled event cannot be mistaken for a normal pre-event market on Python 3.10.
- Database schema is version 11 and includes immutable `maker_fill_markout` and `maker_reward_receipt` evidence tables.
- Pre-migration recovery point: `/srv/polymarket-insider-tracker/shared/backups/v4-pre-maintenance-20260716T023043Z`; its copied database passed `quick_check` and its recorded SHA-256 was verified.
- Verification at rollout: 207 local tests passed; database `quick_check` passed; reconciliation had no open breaks; unlinked positions, unknown orders, Live orders and Live arms were all zero.
- Admission exit code `2` immediately after rollout is expected: v4 evidence starts from zero. This is a fail-closed research deployment, not proof of profitability and not authorization for Live capital.

Maintenance note: for a multi-gigabyte WAL database, stop project writers, checkpoint WAL, run one source `quick_check`, copy the database, verify the copy with `quick_check` and SHA-256, then migrate. Repeated concurrent online backups and redundant full integrity scans only extend the maintenance window.

Deployment date: `2026-07-12` (maker-state-plane-r23)
Target host: Ubuntu 22.04 x64 (神舟 mini PC)

## Layout

- Release directory: `/srv/polymarket-insider-tracker/releases/20260712-maker-state-plane-r23`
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
| polymarket-trading-core-maintenance | 15 min | Prune bounded mid/state projections |
| polymarket-trading-core-backup | daily | Validated SQLite `VACUUM INTO` snapshot |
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
5. `curl -s http://100.76.34.30:8787/api/overview` returns JSON with `mode: shadow`; Dashboard is not listening on LAN/wildcard addresses
6. `python -m unittest discover -s src/tests` passes (306 tests at the v5.1.2 release)
7. `journalctl -u polymarket-trading-core-onchain-cache.service -n 5` shows `confirmed_cache_complete: true`

## r23 promotion contract

- SQLite is project-isolated at `/srv/polymarket-insider-tracker/shared/sqlite/current` and must report 3.53.3 from every core service.
- Permanent economic facts remain in append-only `canonical_event`; reconstructable book traffic is projected into `clob_book_state` and bounded `clob_mid_sample`.
- Real normalized `price_change` records must update the in-memory book before state publication.
- Maker markouts use a 15-minute time window, not a 50-trade count cap.
- Neutral inventory joins the real best bid/ask touch; inventory skew remains active after fills, and Shadow never treats ask-side BUY prints as evidence that a bid should cross.
- REST hard coverage misses use an explicit five-minute Token cooldown and expose the concrete reason in logs/state.
- `maker-as-v3 / maker-feed-v3:<evidence_profile>` starts a new admission partition; r22 evidence is retained but excluded.
- Maintenance and backup timers are enabled with independent single-instance flocks. Backup uses `VACUUM INTO`, so continuous external writes cannot restart the copy and starve maintenance.
- Shadow/Live isolation, POST_ONLY, inventory-backed SELL, 100 USDC total exposure, account truth, geoblock, user stream and arm gates remain unchanged.

## r22 predecessor evidence (historical)

- Promotion is complete only after `current` resolves to `20260712-maker-bootstrap-r22-final`.
- CLOB, Dashboard, and Maker services must be active; Maker Admission timer must be enabled.
- Maker user stream must remain inactive in Shadow.
- 155 tests must pass on the host and SQLite `quick_check` must be `ok` before r22 promotion.
- Maker strategy/evidence identity is `maker-as-v3 / maker-feed-v2:<evidence_profile fingerprint>`; r21 or mismatched critical-config evidence is retained but excluded from r22 Admission.
- CLOB subscribes only to the bounded hot execution universe and follows atomic Token-file changes without restarting the systemd service.
- `polymarket-trading-core-shadow.timer` must remain disabled as a redundant legacy direction worker; Maker Shadow is the only active trading-research worker.
- `polymarket-trading-core-geoblock.timer` must publish fail-closed trading-egress eligibility every five minutes.
- The geoblock request retries transient `requests` transport failures up to three times within the 30-second systemd deadline; malformed or blocked responses and exhausted retries remain fail-closed.
- Stable Shadow quotes must retain queue priority; verified active risk must remain below the configured 100 USDC cap.
- Live maker orders, active arms, and `ACK_UNKNOWN` maker orders must all be zero.
- Maker Admission is fail-closed until at least 28 days, 500 fills, positive net PnL, positive daily-PnL lower confidence bound, and acceptable drawdown.
- System audit currently blocks Live on 33 imported historical redeemable positions (`unlinked_positions`). Redemption is a separate real-money operation and was not executed during deployment.
- The deployed hot universe contains 80 execution Token IDs; the adjacent discovery file contained 1,454 Token IDs at final verification and changes on each refresh.
- The post-microbatch canary persisted 47,948 CLOB events with 110 throttled shard/aggregate watermark records and observed zero backpressure disconnects or SQLite lock errors. This is a short deployment canary, not the required 24-hour reliability proof.
- A later Hanoi path outage produced one heartbeat deadline at 05:30:30 UTC; CLOB reconnected at 05:30:37 and Maker resumed by 05:30:54. Recovery was fail-closed with no SQLite backpressure/lock, but this confirms the current proxy path is Shadow-grade rather than Live-grade.
- The final Maker snapshot had 2 resting Shadow orders, zero worker errors, no unsubscribed target markets, and `degraded` status because only healthy/economic markets remain active. Counts are observations, not profitability evidence.
- The r22 canary held the same 2 POST_ONLY Shadow BUY orders through six consecutive 5-second samples with zero cancels, zero worker errors, cursor lag between 358 and 1,000 high-rate WS rows, and no Maker/CLOB lock, traceback, backpressure, or reconnect anomaly.
- The quiet-book correction reduced false feed blocks from 20 markets to one market genuinely missing its current-epoch token snapshot. Nineteen rejected markets now expose their economics score, component scores, missing fields, and reasons instead of being mislabeled as stale feed.
- Final audit passed SQLite, ledger sealing, reconciliation, ACK_UNKNOWN, duplicate facts, all six watermarks, freshness, facts, and account-truth checks. Live remains fail-closed only on 33 historical imported `unlinked_positions` plus the independent Maker Admission sample requirements.

## r26 account-redemption closure

- The 33 historical blockers are resolved-position inventory held by the signature-type-3 deposit wallet contract, not by the signer EOA. Direct EOA CTF redemption is therefore not a valid execution path.
- r26 adds a dry-run-first official-relayer deposit-wallet redemption command, one durable attempt per condition, append-only transitions, exact on-chain token balances, preflight simulation, receipt verification, collateral-delta reconciliation, lifecycle settlement and immutable double-entry postings. CLOB V2 redemptions route through the official standard/NegRisk collateral adapters so released USDC.e is atomically wrapped to pUSD.
- A separate durable collateral-normalization command wraps any legacy USDC.e left by a pre-adapter direct redemption. It verifies pUSD increase, USDC.e decrease and unchanged combined stablecoin value; it does not create a second PnL event.
- External submission ambiguity is a first-class fail-closed state. A timeout between submit and acknowledgement is never treated as a safe retry.
- Redemption is an isolated account-maintenance operation. It does not arm Maker Live, change the r25 strategy/evidence fingerprint, or relax Maker Admission.
- Production cleanup completed on 2026-07-14: 33/33 attempts are `RECONCILED`, all 33 imported roots are `SETTLED`, official open positions and unresolved breaks are zero, USDC.e is zero, and official/on-chain pUSD cash and equity are both 28.189073 USDC. Total redemption proceeds were 15.777199 USDC; sub-cent payouts rounded to zero by the Data API are accepted only inside the existing 0.02 USDC reconciliation tolerance and are allocated deterministically by token units.
- Release `20260714-account-redemption-r26g` at commit `1a12b80` passes 186 tests and the full system audit (`passed=true`, `live_eligible=true`). This technical eligibility is not Maker Admission and is not evidence of profitability; Live remains disarmed in Shadow.
- Hot-database backups now use the official `VACUUM INTO` snapshot path. Incremental Backup API was retired after continuous CLOB writes repeatedly restarted a daily copy and starved maintenance. Stale partials are removed under a dedicated backup lock; the maintenance timer has its own lock and resumed successfully.
- r26i removes the duplicate report-layer `quick_check`; `backup_to()` remains the single mandatory validation before atomic publish. A live hot-database canary produced an 8,753,135,616-byte backup with 2,136,996 pages, 3,467,805 canonical events and 57 maker fills while maintenance completed concurrently.
- Account truth synchronization uses a database-specific cross-process lock. Timer, manual and operator-triggered syncs cannot overlap and publish out-of-order coverage watermarks.
- Full account-page watermarks use the fetch `observed_at` as their as-of coverage endpoint. Mutable historical `endDate` values remain event time only and cannot cause a later complete page to appear to regress.
- Dashboard listens only on `100.76.34.30:8787`; Mihomo mixed-port listens only on `127.0.0.1:7890` with `allow-lan: false`. Critical service security exposure improved from 9.0 UNSAFE to 3.8 OK.
- Release commit `8c2a1b6` is built from Git-tracked files, verified by `SHA256SUMS`, and remains free of `.git`, private/backup trees, pytest caches, and bytecode. `PYTHONDONTWRITEBYTECODE=1` is enforced for the shared runtime.
- Mihomo fallback selected Hanoi: 3/3 checks succeeded at 535–578 ms; Japan succeeded 1/3 and remains backup only. The official geoblock endpoint reported the Hanoi/VN egress unblocked during deployment.
- Consistent pre-r20 backup (WAL checkpoint clean, SHA-256 verified): `/srv/polymarket-insider-tracker/shared/backups/r20-pre-consistent-20260712T044628Z`.

## r27 terminal-resolution reconciliation

- Non-zero Maker inventory without a durable terminal payout is now the source of truth for reconciliation scope; the active Gamma universe is intentionally not used because closed markets disappear from that view.
- Durable `market_registry_token` identity is preferred. Missing identity is recovered only through official CLOB `markets-by-token`, then the condition is verified through official `GET /markets/{condition_id}`.
- The service appends `MARKET_RESOLVED` only for a closed, non-accepting, order-book-disabled market whose two-token payout is exactly binary or an explicitly confirmed 50/50 split. Ambiguous, partial, conflicting, or unreachable states remain fail-closed.
- The two-minute timer has its own bounded retry policy and single-instance lock. Repeated runs do not duplicate canonical events, payout projections, or Shadow settlement.
- Live behavior, quote economics, risk budgets, evidence fingerprint, and Maker Admission are unchanged. Live terminal inventory is valued but never synthetically redeemed by this service.
- r27a makes interactive `run_trading_core.sh` calls auto-discover the canonical shared v2 database when `POLYMARKET_CORE_DB` is absent. This closes a tooling-only path split without changing systemd behavior or trading state.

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
scripts/run_trading_core.sh maintain-core
scripts/run_trading_core.sh backup-core --directory /srv/polymarket-insider-tracker/shared/backups/trading-core

# Reconciliation
scripts/run_trading_core.sh import-external-positions

# Dashboard
scripts/run_trading_core.sh dashboard

# Live arm (shadow stage: do NOT execute)
scripts/run_trading_core.sh arm-live
scripts/run_trading_core.sh revoke-live
```

## Deployment procedure

1. Confirm Shadow mode, all Live flags off, no valid arm, no real Live order, and no `ACK_UNKNOWN`.
2. Build `releases/<new-version>/` from the committed Git tracked-file list only; never copy `.git`, `_private`, `backups`, `archives`, runtime data, caches, or bytecode.
3. Write `RELEASE_COMMIT` and `SHA256SUMS`; link the persistent shared data and venv.
4. Run the full tests, `compileall`, `git diff --check`, and `systemd-analyze verify` before switching.
5. If units changed, explicitly copy the changed units to `/etc/systemd/system/`, then run `systemctl daemon-reload`.
6. Atomically switch `current`: `ln -sfn <new-version> /srv/polymarket-insider-tracker/current`.
7. Restart only affected services. Keep CLOB connected when only Maker changes; if CLOB changes, stop Maker first and wait for current-epoch per-token snapshots before restarting it.
8. Verify commit/hash manifest, service state, effective Shadow environment, WS watermarks, Maker cursor, orders/fills, database locks, and all Live-zero invariants.
9. A code rollback switches the release and units but preserves the current shared database. Restore a database backup only for confirmed database corruption or an incompatible migration, never as a routine code rollback.
10. Retain current, previous, and one known-stable release until the observation window finishes; do not clean early.
