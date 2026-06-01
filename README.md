# Polymarket Smart Money Tracker

This deployment runs on the Ubuntu VPS at:

`/opt/openclaw/projects/polymarket-smart-money/current`

## Current capabilities

- Layer 1 candidate discovery from Goldsky PNL
- Layer 2 deep analysis from the Polymarket Data API
- Quality and confidence scoring
- Core watchlist and recent-action tracking
- Trend analysis, execution, position review, and report generation
- Ubuntu scheduling through `systemd` timers
- External notification push disabled for now

## Main entry

```bash
cd /opt/openclaw/projects/polymarket-smart-money/current
source venv/bin/activate
python src/main.py --mode tracking-refresh
```

## Scheduled tasks

The VPS uses these timers:

- `polymarket-smart-money-candidate-refresh.timer`
- `polymarket-smart-money-tracking-refresh.timer`
- `polymarket-smart-money-rule-review.timer`
- `polymarket-smart-money-trend-analysis.timer`
- `polymarket-smart-money-health-check.timer`

Current cadence:

- candidate refresh: `00:05 / 06:05 / 12:05 / 18:05 UTC`
- tracking refresh: every `15` minutes at `:10 / :25 / :40 / :55`
- rule review: every `15` minutes at `:13 / :28 / :43 / :58`
- trend analysis: every `15` minutes at `:02 / :17 / :32 / :47`
- health check: hourly at `:12`

Unified runner: `scripts/run_scheduled_job.sh`

## Dashboard UI

The project now includes a read-only dashboard:

```bash
cd /opt/openclaw/projects/polymarket-smart-money/current
./scripts/run_dashboard.sh
```

Default bind:

- host: `0.0.0.0`
- port: `8787`

Configurable env vars:

- `POLYMARKET_DASHBOARD_HOST`
- `POLYMARKET_DASHBOARD_PORT`

## Smoke tests

```bash
python src/main.py --mode health-check
python src/main.py --mode tracking-refresh
```

## Ops config

- Ubuntu scheduler definitions: `ops/systemd/`
- Ubuntu dashboard service: `ops/systemd/polymarket-smart-money-dashboard.service`
- Legacy Mac scheduler definitions: `ops/launchd/`
