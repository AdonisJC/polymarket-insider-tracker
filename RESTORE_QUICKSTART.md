# Restore Quickstart

Preferred r20 rollback evidence: `/srv/polymarket-insider-tracker/shared/backups/r20-pre-consistent-20260712T044628Z`. It was copied after a clean WAL checkpoint and SHA-256 verified; do not use the earlier non-atomic r20-pre copy as a database restore source.

1. Create target directories:
   `/srv/polymarket-insider-tracker/releases` and `/srv/polymarket-insider-tracker/shared`.
2. Extract this package into a new release directory.
3. Create a Python venv in `shared/venv`, install dependencies from `requirements.txt`.
4. Copy `env.example` to `shared/polymarket-smart-money.env`, fill secrets on the target host. Ensure `POLYMARKET_CORE_MODE=shadow` and `POLYMARKET_CORE_LIVE_ENABLED=0` for first validation.
5. Symlink `current` to the release, and symlink release `data` to `shared/data`.
6. Initialize the core database: `scripts/run_trading_core.sh init`.
7. Install systemd units from `ops/systemd`, run `systemctl daemon-reload`, enable timers/services.
8. Verify: `curl http://HOST:8787/api/overview` should return JSON with `mode: shadow`.
9. Run tests: `python -m unittest discover -s src/tests -v` (146 tests should pass for r20).
10. Enable the Maker service in `shadow` together with `polymarket-trading-core-maker-admission.timer`; do not enable the authenticated Maker User Stream in Shadow.
11. Live is a separate tiny-canary stage. It requires at least 28 days and 500 conservative Shadow fills, positive net MTM PnL, a positive one-sided 95% daily-PnL lower bound, acceptable drawdown, a clean audit/account truth, fresh public and authenticated user streams, all Live flags, and an unexpired capped arm. Never switch Live merely because services and tests pass.

See `docs/主机部署与使用说明.md` for the full deployment guide.
