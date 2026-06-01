# Restore Quickstart

1. Create target directories:
   `/opt/openclaw/projects/polymarket-smart-money/releases` and `/opt/openclaw/projects/polymarket-smart-money/shared`.
2. Extract this package into a new release directory.
3. Create a Python venv in `shared/venv`, install dependencies from `requirements.txt` and/or `requirements.freeze`.
4. Copy `env.example` to `shared/polymarket-smart-money.env`, fill secrets on the target host, keep dry-run enabled for first validation.
5. Symlink `current` to the release, and symlink release `data` and `venv` to `shared/data` and `shared/venv` if the release expects them.
6. Install systemd units from `ops/systemd`, run `systemctl daemon-reload`, enable timers/services, then check `http://HOST:8787`.
7. For live trading, run wallet/CLOB/preflight checks before changing dry-run settings.

See `docs/DEPLOYMENT_AND_OPERATIONS.md` for the full deployment and operations guide.
