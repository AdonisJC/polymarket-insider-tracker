"""Market lifecycle, terminal valuation, and Maker settlement tests."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import tempfile
import unittest

from trading_core.clob_stream import normalize_market_message
from trading_core.config import CoreConfig
from trading_core.contracts import ExecutionMode
from trading_core.database import TradingCoreDB
from trading_core.event_store import EventStore
from trading_core.maker_store import MakerStore
from trading_core.maker_worker import MarketMakerWorker
from trading_core.market_lifecycle import MarketLifecycleStore
from trading_core.venues import ShadowVenue


NOW = datetime(2026, 7, 12, 17, 0, tzinfo=timezone.utc)


class TestMarketLifecycle(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.db = TradingCoreDB(Path(self.temporary.name) / "core.sqlite3")
        self.events = EventStore(self.db)
        self.lifecycle = MarketLifecycleStore(self.db)

    def tearDown(self):
        self.temporary.cleanup()

    def _append_resolution(
        self,
        *,
        market: str = "market-1",
        winner: str = "yes-token",
        timestamp: int = 1783875600000,
        payouts=None,
        outcomes=("Yes", "No"),
        winning_outcome: str | None = None,
    ):
        payload = {
            "event_type": "market_resolved",
            "market": market,
            "assets_ids": ["yes-token", "no-token"],
            "winning_asset_id": winner,
            "timestamp": str(timestamp),
        }
        if outcomes is not None:
            payload["outcomes"] = list(outcomes)
        if winning_outcome is not None:
            payload["winning_outcome"] = winning_outcome
        if payouts is not None:
            payload["payouts"] = payouts
            payload.pop("winning_asset_id")
        events = normalize_market_message(payload, received_at=NOW)
        self.events.append_many(events)

    def test_registry_remains_durable_when_market_leaves_active_view(self):
        count = self.lifecycle.register_active_markets([{
            "market_id": "market-1",
            "event_id": "event-1",
            "question": "Question?",
            "end_date": "2026-07-13T00:00:00Z",
            "token_ids": ["yes-token", "no-token"],
            "outcomes": ["Yes", "No"],
        }], observed_at=NOW)
        self.assertEqual(count, 1)
        self.lifecycle.register_active_markets([], observed_at=NOW)
        conn = self.db.connect_read_only()
        try:
            market = conn.execute(
                "SELECT active,resolved FROM market_registry WHERE market_id='market-1'"
            ).fetchone()
            tokens = conn.execute(
                "SELECT token_id FROM market_registry_token WHERE market_id='market-1' ORDER BY outcome_index"
            ).fetchall()
        finally:
            conn.close()
        self.assertEqual((market["active"], market["resolved"]), (0, 0))
        self.assertEqual([row["token_id"] for row in tokens], ["yes-token", "no-token"])

    def test_resolution_projects_terminal_payout_and_is_idempotent(self):
        self._append_resolution(winner="yes-token")
        first = self.lifecycle.project_resolutions()
        second = self.lifecycle.project_resolutions()
        self.assertEqual((first.applied, first.conflict, first.rejected), (1, 0, 0))
        self.assertEqual(second.scanned, 0)
        payouts = self.lifecycle.terminal_payouts()
        self.assertEqual(payouts["yes-token"].payout_rate, 1.0)
        self.assertEqual(payouts["no-token"].payout_rate, 0.0)

    def test_half_payout_vector_is_supported(self):
        self._append_resolution(payouts=[0.5, 0.5])
        report = self.lifecycle.project_resolutions()
        self.assertTrue(report.healthy)
        payouts = self.lifecycle.terminal_payouts()
        self.assertEqual(payouts["yes-token"].payout_rate, 0.5)
        self.assertEqual(payouts["no-token"].payout_rate, 0.5)

    def test_half_payout_winning_outcome_text_is_supported_without_labels(self):
        self._append_resolution(
            winner="",
            outcomes=None,
            winning_outcome="Over: 0.5, Under: 0.5",
        )
        report = self.lifecycle.project_resolutions()
        self.assertTrue(report.healthy)
        payouts = self.lifecycle.terminal_payouts()
        self.assertEqual(payouts["yes-token"].payout_rate, 0.5)
        self.assertEqual(payouts["no-token"].payout_rate, 0.5)

    def test_parser_upgrade_appends_correction_without_rewriting_rejection(self):
        self._append_resolution(
            winner="",
            outcomes=None,
            winning_outcome="Yes: 0.7, No: 0.3",
        )
        rejected = self.lifecycle.project_resolutions(worker_name="market-lifecycle-v1")
        self.assertEqual(rejected.rejected, 1)
        self.lifecycle.register_active_markets([{
            "market_id": "market-1",
            "event_id": "event-1",
            "question": "Question?",
            "end_date": "2026-07-13T00:00:00Z",
            "token_ids": ["yes-token", "no-token"],
            "outcomes": ["Yes", "No"],
        }], observed_at=NOW)
        corrected = self.lifecycle.project_resolutions()
        self.assertEqual(corrected.applied, 1)
        payouts = self.lifecycle.terminal_payouts()
        self.assertEqual(payouts["yes-token"].payout_rate, 0.7)
        self.assertEqual(payouts["no-token"].payout_rate, 0.3)
        self.assertEqual(self.lifecycle.blocking_issue_count(["yes-token"]), 0)
        conn = self.db.connect_read_only()
        try:
            rows = conn.execute(
                "SELECT status,source_event_id FROM market_resolution ORDER BY created_at"
            ).fetchall()
        finally:
            conn.close()
        self.assertEqual([row["status"] for row in rows], ["REJECTED", "APPLIED"])
        self.assertTrue(rows[1]["source_event_id"].endswith("#market-lifecycle-v2"))

    def test_conflicting_resolution_is_quarantined_without_overwrite(self):
        self._append_resolution(winner="yes-token")
        self.lifecycle.project_resolutions()
        self._append_resolution(winner="no-token", timestamp=1783875660000)
        report = self.lifecycle.project_resolutions()
        self.assertEqual(report.conflict, 1)
        payouts = self.lifecycle.terminal_payouts()
        self.assertEqual(payouts["yes-token"].payout_rate, 1.0)
        self.assertEqual(payouts["no-token"].payout_rate, 0.0)

    def test_losing_shadow_inventory_settles_once_and_conserves_pnl(self):
        store = MakerStore(self.db)
        order_id = store.create_order(
            client_order_id="order-1",
            mode=ExecutionMode.SHADOW,
            strategy_version="maker-as-v3",
            data_quality_version="evidence-v1",
            market_id="market-1",
            token_id="no-token",
            complement_token_id="yes-token",
            side="BUY",
            price=0.4,
            size=10,
            queue_ahead=0,
            now=NOW,
        )
        store.record_fill(
            order_id,
            fill_size=10,
            fill_price=0.4,
            occurred_at=NOW,
            source_event_id="trade-1",
        )
        self._append_resolution(winner="yes-token")
        self.lifecycle.project_resolutions()
        payouts = self.lifecycle.terminal_payouts(store.open_inventory_tokens(ExecutionMode.SHADOW))
        first = store.settle_shadow_inventory(payouts, now=NOW)
        second = store.settle_shadow_inventory(payouts, now=NOW)
        self.assertEqual(len(first), 1)
        self.assertEqual(second, [])
        inventory = store.inventory(
            ExecutionMode.SHADOW,
            "no-token",
            strategy_version="maker-as-v3",
            data_quality_version="evidence-v1",
        )
        self.assertEqual(inventory.shares, 0.0)
        self.assertEqual(inventory.cost_basis_usdc, 0.0)
        self.assertAlmostEqual(inventory.realized_pnl_usdc, -4.0)
        metrics = store.snapshot_metrics(
            ExecutionMode.SHADOW,
            {},
            strategy_version="maker-as-v3",
            data_quality_version="evidence-v1",
        )
        self.assertAlmostEqual(metrics["realized_pnl_usdc"], -4.0)
        self.assertAlmostEqual(metrics["unrealized_pnl_usdc"], 0.0)

    def test_terminal_zero_is_a_valid_live_valuation_but_not_auto_redeemed(self):
        store = MakerStore(self.db)
        order_id = store.create_order(
            client_order_id="live-order-1",
            mode=ExecutionMode.LIVE,
            strategy_version="maker-as-v3",
            data_quality_version="evidence-v1",
            market_id="market-1",
            token_id="no-token",
            complement_token_id="yes-token",
            side="BUY",
            price=0.4,
            size=10,
            queue_ahead=0,
            now=NOW,
        )
        store.record_fill(
            order_id,
            fill_size=10,
            fill_price=0.4,
            occurred_at=NOW,
            source_event_id="live-trade-1",
        )
        metrics = store.snapshot_metrics(
            ExecutionMode.LIVE,
            {},
            terminal_prices={"no-token": 0.0},
            strategy_version="maker-as-v3",
            data_quality_version="evidence-v1",
        )
        self.assertAlmostEqual(metrics["inventory_value_usdc"], 0.0)
        self.assertAlmostEqual(metrics["unrealized_pnl_usdc"], -4.0)
        inventory = store.inventory(
            ExecutionMode.LIVE,
            "no-token",
            strategy_version="maker-as-v3",
            data_quality_version="evidence-v1",
        )
        self.assertEqual(inventory.shares, 10.0)

    def test_worker_replays_resolution_before_catalog_gate(self):
        store = MakerStore(self.db)
        order_id = store.create_order(
            client_order_id="old-evidence-order",
            mode=ExecutionMode.SHADOW,
            strategy_version="maker-as-v3",
            data_quality_version="old-evidence",
            market_id="market-1",
            token_id="no-token",
            complement_token_id="yes-token",
            side="BUY",
            price=0.4,
            size=10,
            queue_ahead=0,
            now=NOW,
        )
        store.record_fill(
            order_id,
            fill_size=10,
            fill_price=0.4,
            occurred_at=NOW,
            source_event_id="old-trade",
        )
        self._append_resolution(winner="yes-token")
        worker = MarketMakerWorker(
            CoreConfig(core_db_path=str(self.db.path)),
            ShadowVenue(),
            db=self.db,
            token_file=Path(self.temporary.name) / "tokens.txt",
            catalog_file=Path(self.temporary.name) / "missing-catalog.json",
            state_file=Path(self.temporary.name) / "state.json",
        )
        try:
            result = worker.run_once()
        finally:
            worker._rest_executor.shutdown(wait=False, cancel_futures=True)
        inventory = store.inventory(
            ExecutionMode.SHADOW,
            "no-token",
            strategy_version="maker-as-v3",
            data_quality_version="old-evidence",
        )
        self.assertEqual(inventory.shares, 0.0)
        self.assertAlmostEqual(inventory.realized_pnl_usdc, -4.0)
        self.assertTrue(any(
            detail.get("reason") == "maker inventory terminally settled"
            for detail in result.details
        ))


if __name__ == "__main__":
    unittest.main()
