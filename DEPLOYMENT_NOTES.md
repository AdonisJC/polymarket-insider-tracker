# Polymarket Smart Money Deploy Notes

Deployment date: `2026-04-07`
Target host: `Ubuntu 22.04 x64`

## Layout

- Release directory: `/opt/openclaw/projects/polymarket-smart-money/releases/20260407-initial`
- Current symlink: `/opt/openclaw/projects/polymarket-smart-money/current`
- Shared data: `/opt/openclaw/projects/polymarket-smart-money/shared/data`
- Shared virtualenv: `/opt/openclaw/projects/polymarket-smart-money/shared/venv`
- Environment file: `/opt/openclaw/projects/polymarket-smart-money/shared/polymarket-smart-money.env`

## Runtime model

- Scheduling uses `systemd` timers
- Service template: `/etc/systemd/system/polymarket-smart-money@.service`
- The five scheduled modes are candidate, tracking, rule-review, trend, and health
- Current schedule:
  - candidate: `00:05 / 06:05 / 12:05 / 18:05 UTC`
  - tracking: every `15` minutes at `:10 / :25 / :40 / :55`
  - rule-review: every `15` minutes at `:13 / :28 / :43 / :58`
  - trend: every `15` minutes at `:02 / :17 / :32 / :47`
  - health: hourly at `:12`
- Unified entrypoint: `scripts/run_scheduled_job.sh`
- Dashboard entrypoint: `scripts/run_dashboard.sh`
- Dashboard service: `ops/systemd/polymarket-smart-money-dashboard.service`
- External notification push is disabled on this VPS

## Verification checklist

1. `shared/venv/bin/python` exists and is executable
2. `shared/data/logs` and `shared/data/history` exist
3. `shared/polymarket-smart-money.env` contains the required RPC and wallet settings
4. `systemctl list-timers` shows the five polymarket timers
5. `scripts/run_scheduled_job.sh health-check` completes successfully


## Project ops snapshot

- Active Ubuntu units are mirrored in `ops/systemd/`
- The read-only dashboard is served separately from the pipeline jobs
- Legacy Mac `launchd` plists are kept in `ops/launchd/` for reference only
