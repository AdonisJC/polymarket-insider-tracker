# systemd Units

This directory mirrors the Ubuntu VPS runtime scheduler.

Files:

- `polymarket-smart-money@.service`
- `polymarket-smart-money-candidate-refresh.timer`
- `polymarket-smart-money-tracking-refresh.timer`
- `polymarket-smart-money-rule-review.timer`
- `polymarket-smart-money-trend-analysis.timer`
- `polymarket-smart-money-health-check.timer`
- `polymarket-smart-money-dashboard.service`

Install on Ubuntu:

```bash
sudo cp ops/systemd/polymarket-smart-money@.service /etc/systemd/system/
sudo cp ops/systemd/polymarket-smart-money-*.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now polymarket-smart-money-candidate-refresh.timer
sudo systemctl enable --now polymarket-smart-money-tracking-refresh.timer
sudo systemctl enable --now polymarket-smart-money-rule-review.timer
sudo systemctl enable --now polymarket-smart-money-trend-analysis.timer
sudo systemctl enable --now polymarket-smart-money-health-check.timer
sudo systemctl enable --now polymarket-smart-money-dashboard.service
```

Notes:

- `ops/launchd/` is retained only as a legacy reference from the original Mac deployment.
- External notification push is intentionally disabled in the current VPS deployment.
- `trend-analysis` can place trades unless `POLYMARKET_DRY_RUN=1` is set.
- The dashboard is read-only. It reads the latest artifacts and systemd state; it does not trigger jobs.
- Current timer cadence:
  - candidate refresh: `00:05 / 06:05 / 12:05 / 18:05 UTC`
  - tracking refresh: every `15` minutes at `:10 / :25 / :40 / :55`
  - rule review: every `15` minutes at `:13 / :28 / :43 / :58`
  - trend analysis: every `15` minutes at `:02 / :17 / :32 / :47`
  - health check: hourly at `:12`
