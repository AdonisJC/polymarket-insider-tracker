# systemd Units

This directory mirrors the Ubuntu VPS runtime scheduler.

The production topology is SchemeD/V16 only. Legacy candidate/tracking/rule/trend
timers are not installed because they would duplicate the entry pipeline.

The active chain is:

`onchain-indexer -> scanner -> scorer -> trade-decision-d -> trade-intent-executor`

Reconciler, live-position-sentinel, account-truth, maintenance, and dashboard
units support the core chain.

Install on Ubuntu:

```bash
sudo cp ops/systemd/polymarket-smart-money* /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now polymarket-smart-money-dashboard.service
sudo systemctl enable --now \
  polymarket-smart-money-onchain-indexer.timer \
  polymarket-smart-money-scanner.timer \
  polymarket-smart-money-scorer.timer \
  polymarket-smart-money-trade-decision-d.timer \
  polymarket-smart-money-trade-intent-executor.timer \
  polymarket-smart-money-reconciler.timer \
  polymarket-smart-money-live-position-sentinel.timer \
  polymarket-smart-money-insider-scan.timer \
  polymarket-smart-money-account-truth.timer \
  polymarket-smart-money-global-trades-refresh.timer \
  polymarket-smart-money-health-check.timer \
  polymarket-smart-money-cache-maintenance.timer \
  polymarket-smart-money-log-cleanup.timer
```

Notes:

- `ops/launchd/` is retained only as a legacy reference from the original Mac deployment.
- External notification push is intentionally disabled in the current VPS deployment.
- `trade-intent-executor` is the only entry execution path.
- The dashboard is read-only. It reads the latest artifacts and systemd state; it does not trigger jobs.
- Keep `POLYMARKET_DRY_RUN=1` and `POLYMARKET_LIVE_TRADING_ENABLED=0`
  until the complete dry-run chain passes verification.
