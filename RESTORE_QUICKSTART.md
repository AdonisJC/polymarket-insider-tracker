# Restore Quickstart

1. Create target directories:
   `/srv/polymarket-insider-tracker/releases` and `/srv/polymarket-insider-tracker/shared`.
2. Extract this package into a new release directory.
3. Create a Python venv in `shared/venv`, install dependencies from `requirements.txt`.
4. Copy `env.example` to `shared/polymarket-smart-money.env`, fill secrets on the target host. Ensure `POLYMARKET_CORE_MODE=shadow` and `POLYMARKET_CORE_LIVE_ENABLED=0` for first validation.
5. Symlink `current` to the release, and symlink release `data` to `shared/data`.
6. Initialize the core database: `scripts/run_trading_core.sh init`.
7. Install systemd units from `ops/systemd`, run `systemctl daemon-reload`, enable timers/services.
8. Verify: `curl http://HOST:8787/api/overview` should return JSON with `mode: shadow`.
9. Run tests: `python -m unittest discover -s src/tests` (92 tests should pass).
10. For live market making, run shadow validation for 4-12 weeks first, confirm PnL > 0, then enable `polymarket-trading-core-maker.service` and configure live credentials.

See `docs/主机部署与使用说明.md` for the full deployment guide.