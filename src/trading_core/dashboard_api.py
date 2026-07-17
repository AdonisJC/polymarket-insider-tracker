"""Trading-core dashboard API server.

Reads from the new trading-core-v2 SQLite database and exposes a clean JSON
API for the market-making dashboard. This replaces the old dashboard_server.py
which was built around the scheme_d / V16 / insider pipeline.

Endpoints:
  GET /                    → index.html
  GET /assets/*            → static files
  GET /api/overview        → system overview (mode, equity, service status)
  GET /api/account         → account snapshots + reconciliation status
  GET /api/positions       → root positions (open + redeemable)
  GET /api/ledger          → recent ledger batches + lines
  GET /api/maker           → maker worker status (from JSON state file)
  GET /api/maker-v5        → current queue-aware evidence, control, risk and admission
  GET /api/maker-v4        → compatibility alias for existing dashboard clients
  GET /api/audit           → latest audit results (from JSON state file)
  GET /api/services        → systemd service status (polymarket-trading-core-*)
  GET /api/signals         → signal_decision summary
  GET /api/watermarks      → source watermarks (data freshness)
  GET /healthz             → health check
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from .maker_dashboard import MakerDashboardService, connect_read_only

DASHBOARD_DIR = Path(__file__).resolve().parent.parent.parent / "dashboard"
DEFAULT_DB = os.getenv("POLYMARKET_CORE_DB", "data/trading-core/trading-core-v2.sqlite3")
DEFAULT_MAKER_STATE = os.getenv("POLYMARKET_CORE_MAKER_STATE", "data/runtime/maker-state.json")
DEFAULT_AUDIT_STATE = os.getenv("POLYMARKET_CORE_AUDIT_STATE", "data/runtime/audit-state.json")
ACCOUNT_TRUTH_PATH = os.getenv("POLYMARKET_CORE_ACCOUNT_TRUTH", "data/account-truth/latest.json")


def _connect_ro(db_path: str) -> sqlite3.Connection:
    return connect_read_only(db_path)


def _safe_float(v, default=0.0):
    try:
        return float(v) if v is not None else default
    except (TypeError, ValueError):
        return default


def _read_json(path: str) -> dict | list | None:
    try:
        with open(path) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return None


def _tables(conn: sqlite3.Connection) -> set[str]:
    return {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}


class TradingCoreAPI:
    """Data access layer — all queries are read-only."""

    def __init__(self, db_path: str, maker_state: str, audit_state: str, account_truth: str):
        self.db_path = db_path
        self.maker_state = maker_state
        self.audit_state = audit_state
        self.account_truth = account_truth
        self.maker_v4_service = MakerDashboardService(db_path, maker_state)

    def overview(self) -> dict:
        conn = _connect_ro(self.db_path)
        try:
            tables = _tables(conn)
            mode = os.getenv("POLYMARKET_CORE_MODE", "shadow")

            latest_snap = None
            if "account_snapshot" in tables:
                row = conn.execute(
                    "SELECT observed_at, cash_usdc, positions_value_usdc, equity_usdc "
                    "FROM account_snapshot ORDER BY observed_at DESC LIMIT 1"
                ).fetchone()
                if row:
                    latest_snap = dict(row)

            break_count = 0
            if "reconciliation_break" in tables:
                if "reconciliation_break_resolution" in tables:
                    break_count = conn.execute(
                        "SELECT COUNT(*) FROM reconciliation_break b WHERE b.status='OPEN' "
                        "AND NOT EXISTS (SELECT 1 FROM reconciliation_break_resolution r WHERE r.break_id = b.break_id)"
                    ).fetchone()[0]
                else:
                    break_count = conn.execute(
                        "SELECT COUNT(*) FROM reconciliation_break WHERE status='OPEN'"
                    ).fetchone()[0]

            position_count = 0
            open_count = 0
            redeemable_count = 0
            if "root_position" in tables:
                position_count = conn.execute("SELECT COUNT(*) FROM root_position").fetchone()[0]
                open_count = conn.execute(
                    "SELECT COUNT(*) FROM root_position WHERE status='OPEN'"
                ).fetchone()[0]
                redeemable_count = conn.execute(
                    "SELECT COUNT(*) FROM root_position WHERE status='REDEEMABLE'"
                ).fetchone()[0]

            ledger_batches = 0
            if "ledger_batch" in tables:
                ledger_batches = conn.execute("SELECT COUNT(*) FROM ledger_batch").fetchone()[0]

            signal_total = 0
            signal_abstain = 0
            if "signal_decision" in tables:
                signal_total = conn.execute("SELECT COUNT(*) FROM signal_decision").fetchone()[0]
                signal_abstain = conn.execute(
                    "SELECT COUNT(*) FROM signal_decision WHERE decision='ABSTAIN'"
                ).fetchone()[0]

            token_count = 0
            token_file = os.getenv("POLYMARKET_CORE_TOKEN_FILE", "data/runtime/active-token-ids.txt")
            if os.path.exists(token_file):
                with open(token_file) as f:
                    token_count = sum(1 for line in f if line.strip() and not line.startswith("#"))

            return {
                "mode": mode,
                "equity": _safe_float(latest_snap["equity_usdc"]) if latest_snap else None,
                "cash": _safe_float(latest_snap["cash_usdc"]) if latest_snap else None,
                "positions_value": _safe_float(latest_snap["positions_value_usdc"]) if latest_snap else None,
                "snapshot_at": latest_snap["observed_at"] if latest_snap else None,
                "open_breaks": break_count,
                "total_positions": position_count,
                "open_positions": open_count,
                "redeemable_positions": redeemable_count,
                "ledger_batches": ledger_batches,
                "signal_total": signal_total,
                "signal_abstain": signal_abstain,
                "active_tokens": token_count,
                "maker_state": _read_json(self.maker_state),
            }
        finally:
            conn.close()

    def account(self) -> dict:
        conn = _connect_ro(self.db_path)
        try:
            tables = _tables(conn)
            snapshots = []
            if "account_snapshot" in tables:
                rows = conn.execute(
                    "SELECT observed_at, cash_usdc, positions_value_usdc, equity_usdc "
                    "FROM account_snapshot ORDER BY observed_at DESC LIMIT 20"
                ).fetchall()
                snapshots = [dict(r) for r in rows]

            breaks = []
            if "reconciliation_break" in tables:
                rows = conn.execute(
                    "SELECT b.break_id, b.severity, b.difference_usdc, b.status, b.detected_at, b.explanation, "
                    "CASE WHEN r.break_id IS NOT NULL THEN 'RESOLVED' ELSE b.status END AS effective_status "
                    "FROM reconciliation_break b "
                    "LEFT JOIN reconciliation_break_resolution r ON r.break_id = b.break_id "
                    "ORDER BY b.detected_at DESC LIMIT 10"
                ).fetchall()
                for r in rows:
                    b = dict(r)
                    b["status"] = b.pop("effective_status", b["status"])
                    if b.get("explanation"):
                        try:
                            b["explanation"] = json.loads(b["explanation"])
                        except (json.JSONDecodeError, TypeError):
                            pass
                    breaks.append(b)

            observations = []
            if "account_reconciliation_observation" in tables:
                rows = conn.execute(
                    "SELECT observed_at, status, external_cash_usdc, external_positions_usdc, "
                    "external_equity_usdc, internal_cash_usdc, internal_positions_usdc, "
                    "internal_equity_usdc, cash_difference_usdc, equity_difference_usdc "
                    "FROM account_reconciliation_observation ORDER BY observed_at DESC LIMIT 10"
                ).fetchall()
                observations = [dict(r) for r in rows]

            truth = _read_json(self.account_truth)
            return {
                "snapshots": snapshots,
                "breaks": breaks,
                "observations": observations,
                "account_truth": truth,
            }
        finally:
            conn.close()

    def positions(self) -> dict:
        conn = _connect_ro(self.db_path)
        try:
            tables = _tables(conn)
            positions = []
            if "root_position" in tables:
                cols = ["root_position_id", "strategy_version", "mode", "status",
                        "opened_at", "closed_at", "shares", "cost_basis_usdc",
                        "realized_pnl_usdc", "censored_reason", "token_id"]
                available = [c for c in cols if c in {
                    r[1] for r in conn.execute(f"PRAGMA table_info(root_position)").fetchall()
                }]
                col_list = ", ".join(available)
                rows = conn.execute(
                    f"SELECT {col_list} FROM root_position ORDER BY opened_at DESC LIMIT 100"
                ).fetchall()
                positions = [dict(r) for r in rows]

            return {"positions": positions, "count": len(positions)}
        finally:
            conn.close()

    def ledger(self) -> dict:
        conn = _connect_ro(self.db_path)
        try:
            tables = _tables(conn)
            batches = []
            if "ledger_batch" in tables:
                rows = conn.execute(
                    "SELECT batch_id, external_ref, event_type, occurred_at, mode, "
                    "created_at, batch_hash, metadata_json "
                    "FROM ledger_batch ORDER BY created_at DESC LIMIT 50"
                ).fetchall()
                for r in rows:
                    b = dict(r)
                    if b.get("metadata_json"):
                        try:
                            b["metadata_json"] = json.loads(b["metadata_json"])
                        except (json.JSONDecodeError, TypeError):
                            pass
                    batches.append(b)

            lines = []
            if "ledger_line" in tables:
                rows = conn.execute(
                    "SELECT l.batch_id, l.account, l.asset, l.debit, l.credit, "
                    "l.valuation_usdc, l.memo "
                    "FROM ledger_line l "
                    "JOIN (SELECT batch_id FROM ledger_batch ORDER BY created_at DESC LIMIT 20) b "
                    "ON l.batch_id = b.batch_id "
                    "ORDER BY l.rowid"
                ).fetchall()
                lines = [dict(r) for r in rows]

            sealed = 0
            if "ledger_batch_seal" in tables:
                sealed = conn.execute("SELECT COUNT(*) FROM ledger_batch_seal").fetchone()[0]

            return {"batches": batches, "lines": lines, "sealed_batches": sealed}
        finally:
            conn.close()

    def signals(self) -> dict:
        conn = _connect_ro(self.db_path)
        try:
            tables = _tables(conn)
            decisions = []
            if "signal_decision" in tables:
                rows = conn.execute(
                    "SELECT signal_id, decision, as_of, payload_json "
                    "FROM signal_decision ORDER BY as_of DESC LIMIT 50"
                ).fetchall()
                for r in rows:
                    d = dict(r)
                    if d.get("payload_json"):
                        try:
                            payload = json.loads(d["payload_json"])
                            d["edge"] = payload.get("edge")
                            d["edge_lcb"] = payload.get("edge_lcb")
                            d["probability"] = payload.get("probability")
                            d["executable_price"] = payload.get("executable_price")
                            d["reason"] = payload.get("reason")
                            d["market_id"] = payload.get("market_id")
                        except (json.JSONDecodeError, TypeError):
                            pass
                    del d["payload_json"]
                    decisions.append(d)

            summary = {}
            if "signal_decision" in tables:
                rows = conn.execute(
                    "SELECT decision, COUNT(*) as cnt FROM signal_decision GROUP BY decision"
                ).fetchall()
                summary = {r["decision"]: r["cnt"] for r in rows}

            return {"decisions": decisions, "summary": summary}
        finally:
            conn.close()

    def watermarks(self) -> dict:
        conn = _connect_ro(self.db_path)
        try:
            tables = _tables(conn)
            if "source_watermark" not in tables:
                return {"watermarks": []}
            rows = conn.execute(
                "SELECT source, stream, covered_from, covered_until, "
                "observed_count, complete, checked_at "
                "FROM source_watermark ORDER BY source, stream"
            ).fetchall()
            return {"watermarks": [dict(r) for r in rows]}
        finally:
            conn.close()

    def audit(self) -> dict:
        return _read_json(self.audit_state) or {"passed": False, "checks": []}

    def services(self) -> dict:
        result = {}
        try:
            out = subprocess.run(
                ["systemctl", "list-units", "polymarket*", "--all", "--no-legend"],
                capture_output=True, text=True, timeout=10,
            )
            for line in out.stdout.strip().split("\n"):
                parts = line.split()
                if len(parts) >= 4:
                    unit = parts[0]
                    load = parts[1]
                    active = parts[2]
                    sub = parts[3]
                    result[unit] = {"load": load, "active": active, "sub": sub}
        except Exception:
            pass
        return {"services": result}

    def maker(self) -> dict:
        state = _read_json(self.maker_state)
        if state is None:
            return {
                "running": False,
                "last_cycle": None,
                "resting_orders": 0,
                "inventory_total_usdc": 0.0,
            }
        return state

    def maker_v4(self) -> dict:
        return self.maker_v4_service.snapshot()

    def maker_v5(self) -> dict:
        return self.maker_v4_service.snapshot()

    def all(self) -> dict:
        return {
            "overview": self.overview(),
            "account": self.account(),
            "positions": self.positions(),
            "ledger": self.ledger(),
            "signals": self.signals(),
            "watermarks": self.watermarks(),
            "audit": self.audit(),
            "services": self.services(),
            "maker": self.maker(),
            "maker_v4": self.maker_v4(),
            "maker_v5": self.maker_v5(),
        }


def make_handler(api: TradingCoreAPI) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass

        def _json(self, data, code=200):
            body = json.dumps(data, ensure_ascii=False, default=str).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            self.wfile.write(body)

        def _file(self, path: Path, mime: str):
            if not path.exists() or not path.is_file():
                self.send_error(404)
                return
            body = path.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", mime)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "public, max-age=60")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            parsed = urlparse(self.path)
            path = parsed.path

            routes = {
                "/api/overview": lambda: api.overview(),
                "/api/account": lambda: api.account(),
                "/api/positions": lambda: api.positions(),
                "/api/ledger": lambda: api.ledger(),
                "/api/signals": lambda: api.signals(),
                "/api/watermarks": lambda: api.watermarks(),
                "/api/audit": lambda: api.audit(),
                "/api/services": lambda: api.services(),
                "/api/maker": lambda: api.maker(),
                "/api/maker-v4": lambda: api.maker_v4(),
                "/api/maker-v5": lambda: api.maker_v5(),
                "/api/all": lambda: api.all(),
                "/healthz": lambda: {"status": "ok", "time": time.time()},
            }

            if path in routes:
                try:
                    self._json(routes[path]())
                except Exception as exc:
                    self._json({"error": str(exc)}, 500)
                return

            if path == "/" or path == "/index.html":
                self._file(DASHBOARD_DIR / "index.html", "text/html; charset=utf-8")
                return

            if path.startswith("/assets/"):
                rel = path[8:]
                fp = DASHBOARD_DIR / "assets" / rel
                mime_map = {
                    ".js": "application/javascript",
                    ".css": "text/css",
                    ".png": "image/png",
                    ".svg": "image/svg+xml",
                    ".json": "application/json",
                }
                mime = mime_map.get(fp.suffix, "application/octet-stream")
                self._file(fp, mime)
                return

            self.send_error(404)

        def do_POST(self):
            self.send_error(405, "POST not supported on this API")

    return Handler


def main() -> None:
    import argparse
    parser = argparse.ArgumentParser(description="Trading-core dashboard API server")
    parser.add_argument(
        "--host",
        default=os.getenv("POLYMARKET_DASHBOARD_HOST", "127.0.0.1"),
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.getenv("POLYMARKET_DASHBOARD_PORT", os.getenv("DASHBOARD_PORT", "8787"))),
    )
    parser.add_argument("--db", default=DEFAULT_DB)
    parser.add_argument("--maker-state", default=DEFAULT_MAKER_STATE)
    parser.add_argument("--audit-state", default=DEFAULT_AUDIT_STATE)
    parser.add_argument("--account-truth", default=ACCOUNT_TRUTH_PATH)
    args = parser.parse_args()

    api = TradingCoreAPI(
        db_path=args.db,
        maker_state=args.maker_state,
        audit_state=args.audit_state,
        account_truth=args.account_truth,
    )
    handler = make_handler(api)
    server = ThreadingHTTPServer((args.host, args.port), handler)
    print(f"dashboard API serving on http://{args.host}:{args.port}")
    print(f"  db: {args.db}")
    print(f"  maker state: {args.maker_state}")
    print(f"  audit state: {args.audit_state}")
    server.serve_forever()


if __name__ == "__main__":
    main()
