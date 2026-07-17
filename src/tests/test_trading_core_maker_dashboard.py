from __future__ import annotations

from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
import json
from pathlib import Path
import re
import sqlite3
import tempfile
import unittest

from trading_core.database import TradingCoreDB
from trading_core.maker_dashboard import MakerV4DashboardService, connect_read_only


NOW = datetime.now(timezone.utc)
STRATEGY = "maker-condition-v4"
EVIDENCE = "maker-feed-v4:test"


class _DashboardHTML(HTMLParser):
    def __init__(self):
        super().__init__()
        self.ids: set[str] = set()

    def handle_starttag(self, _tag, attrs):
        for name, value in attrs:
            if name == "id" and value:
                self.ids.add(value)


def iso(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


class MakerV4DashboardTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.db_path = root / "core.sqlite3"
        self.state_path = root / "maker-state.json"
        self.db = TradingCoreDB(self.db_path)
        self.db.migrate()
        self.state_path.write_text(json.dumps({
            "running": True,
            "last_cycle": iso(NOW),
            "mode": "shadow",
            "strategy_version": STRATEGY,
            "evidence_version": EVIDENCE,
            "gate_status": "degraded",
            "tokens_evaluated": 40,
            "resting_count": 1,
            "errors": 0,
            "details": [
                {
                    "market_id": "market-1", "token_id": "yes",
                    "market_phase": "normal", "condition_risk_before": 0,
                    "condition_risk_after": 4.5, "condition_loss_limit_usdc": 5,
                    "order_purposes": ["complete_set_pair"],
                    "economics_score": 80, "expected_net_ev_lcb_usdc": .1,
                },
                {"market_id": "market-2", "reason": "market feed not ready"},
            ],
        }), encoding="utf-8")
        self._seed()

    def tearDown(self):
        self.temp.cleanup()

    def _seed(self):
        with self.db.transaction() as conn:
            conn.execute(
                """INSERT INTO market_registry(
                       market_id,event_id,question,end_date,active,resolved,
                       first_seen_at,last_seen_at
                   ) VALUES(?,?,?,?,?,?,?,?)""",
                ("market-1", "event-1", "Will the test pass?", iso(NOW), 1, 0, iso(NOW), iso(NOW)),
            )
            conn.executemany(
                """INSERT INTO market_registry_token(
                       market_id,token_id,outcome_index,outcome_label
                   ) VALUES(?,?,?,?)""",
                [("market-1", "yes", 0, "Yes"), ("market-1", "no", 1, "No")],
            )
            conn.execute(
                """INSERT INTO maker_order(
                       order_id,client_order_id,mode,strategy_version,market_id,
                       token_id,complement_token_id,side,price,size,status,
                       created_at,updated_at,data_quality_version
                   ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("order-1", "client-1", "shadow", STRATEGY, "market-1", "yes", "no",
                 "BUY", .45, 10, "RESTING", iso(NOW), iso(NOW), EVIDENCE),
            )
            conn.execute(
                """INSERT INTO maker_fill(
                       fill_id,order_id,source_event_id,mode,market_id,token_id,
                       side,price,size,fee_usdc,rebate_usdc,occurred_at,
                       strategy_version,data_quality_version
                   ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("fill-1", "order-1", "trade-1", "shadow", "market-1", "yes",
                 "BUY", .45, 2, .01, 0, iso(NOW - timedelta(minutes=10)), STRATEGY, EVIDENCE),
            )
            for horizon, complete, markout in ((1, 1, .01), (10, 1, .02), (60, 1, .03), (300, 1, .04)):
                conn.execute(
                    """INSERT INTO maker_fill_markout(
                           markout_id,fill_id,token_id,side,horizon_seconds,
                           fill_price,reference_mid,signed_markout,observed_at,
                           feed_complete,censored_reason,mode,strategy_version,
                           data_quality_version,projector_version
                       ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (f"markout-{horizon}", "fill-1", "yes", "BUY", horizon,
                     .45, .45 + markout, markout, iso(NOW), complete, "", "shadow",
                     STRATEGY, EVIDENCE, "actual-fill-markout-v1"),
                )
            conn.execute(
                """INSERT INTO maker_inventory_versioned(
                       mode,strategy_version,data_quality_version,token_id,shares,
                       cost_basis_usdc,realized_pnl_usdc,updated_at
                   ) VALUES(?,?,?,?,?,?,?,?)""",
                ("shadow", STRATEGY, EVIDENCE, "yes", 0, 0, .25, iso(NOW)),
            )
            conn.execute(
                """INSERT INTO maker_metric_snapshot(
                       snapshot_id,mode,observed_at,cash_reserved_usdc,
                       inventory_value_usdc,realized_pnl_usdc,unrealized_pnl_usdc,
                       fee_usdc,rebate_usdc,fill_count,strategy_version,
                       data_quality_version
                   ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("snapshot-1", "shadow", iso(NOW), 4.5, 0, .25, .05, .01, 0, 1,
                 STRATEGY, EVIDENCE),
            )
            report = {
                "days": 2, "complete_evidence_exposure_days": 1.5,
                "daily_pnl_lcb95_usdc": -.1,
                "formal_event_mean_lcb95_usdc": -.2,
                "formal_event_leave_best_out_pnl_usdc": 0,
                "max_drawdown_usdc": .2, "gap_censored_order_ratio": 0,
                "formal_event_endpoint": 50,
                "reasons": ["shadow days 2.0 < 28"],
            }
            conn.execute(
                """INSERT INTO admission_run(
                       admission_id,model_version,feature_version,mode,period_start,
                       period_end,root_position_count,passed,report_json,created_at,expires_at
                   ) VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                ("admission-1", STRATEGY, f"maker-forward-event-v5:{EVIDENCE}", "shadow",
                 iso(NOW - timedelta(days=2)), iso(NOW), 1, 0, json.dumps(report),
                 iso(NOW), iso(NOW + timedelta(days=1))),
            )

    def test_snapshot_is_partitioned_and_exposes_v4_operational_contract(self):
        result = MakerV4DashboardService(
            str(self.db_path), str(self.state_path), cache_seconds=0,
        ).snapshot()
        self.assertTrue(result["available"])
        self.assertEqual(result["identity"]["evidence_version"], EVIDENCE)
        self.assertEqual(result["orders"]["active_count"], 1)
        self.assertEqual(result["fills"]["fill_count"], 1)
        self.assertEqual(result["markouts"]["coverage_60s"], 1)
        self.assertEqual(result["markouts"]["complete_60s"], 1)
        self.assertEqual(result["episodes"]["closed_count"], 0)
        self.assertAlmostEqual(result["metrics"]["total_pnl_usdc"], .30)
        self.assertAlmostEqual(result["risk"]["portfolio_worst_case_loss_usdc"], 4.5)
        self.assertEqual(result["health"]["reason_counts"]["market feed not ready"], 1)
        self.assertFalse(result["admission"]["passed"])
        self.assertEqual(result["admission"]["current"]["fills"], 1)

    def test_connection_is_enforced_read_only(self):
        conn = connect_read_only(str(self.db_path))
        try:
            with self.assertRaises(sqlite3.OperationalError):
                conn.execute("DELETE FROM maker_fill")
        finally:
            conn.close()

    def test_missing_state_identity_fails_closed_without_querying_other_versions(self):
        self.state_path.write_text(json.dumps({"running": True}), encoding="utf-8")
        result = MakerV4DashboardService(
            str(self.db_path), str(self.state_path), cache_seconds=0,
        ).snapshot()
        self.assertFalse(result["available"])
        self.assertIn("identity", result["reason"])


class MakerV4DashboardStaticTests(unittest.TestCase):
    def test_frontend_contract_has_no_missing_targets_or_legacy_all_poll(self):
        root = Path(__file__).resolve().parents[2]
        html = (root / "dashboard/index.html").read_text(encoding="utf-8")
        script = (root / "dashboard/assets/app.js").read_text(encoding="utf-8")
        parser = _DashboardHTML()
        parser.feed(html)
        referenced = set(re.findall(r'\$\("([A-Za-z0-9_-]+)"\)', script))
        self.assertEqual(sorted(referenced - parser.ids), [])
        self.assertIn('fetchJSON("/api/maker-v5")', script)
        self.assertNotIn('fetchJSON("/api/all")', script)

    def test_frontend_assets_are_clean_utf8_without_historical_mojibake(self):
        root = Path(__file__).resolve().parents[2]
        combined = "\n".join(
            (root / path).read_text(encoding="utf-8")
            for path in (
                "dashboard/index.html", "dashboard/assets/app.js",
                "dashboard/assets/style.css",
            )
        )
        for marker in ("�", "蝟", "餈", "霂", "銝", "嚗", "摰"):
            self.assertNotIn(marker, combined)


if __name__ == "__main__":
    unittest.main()
