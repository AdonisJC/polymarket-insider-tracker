from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from trading_core.contracts import ExecutionMode, IntentStatus, SignalDecision, TradeIntent, iso_utc
from trading_core.database import TradingCoreDB
from trading_core.coverage_policy import REQUIRED_PROJECTIONS
from trading_core.execution import (
    BookLevel,
    DoubleLiveGate,
    ExecutionBlocked,
    ExecutionService,
    IntentStore,
    OrderBookPreflight,
)
from trading_core.risk import PortfolioRiskService, RiskPolicy, RiskViolation


NOW = datetime(2026, 7, 11, 8, 0, tzinfo=timezone.utc)


def signal(signal_id: str = "sig-1", cluster: str = "event-1") -> SignalDecision:
    return SignalDecision(
        signal_id=signal_id,
        feature_snapshot_id=f"features-{signal_id}",
        model_version="model-v1",
        market_id="market-1",
        token_id="token-1",
        outcome="YES",
        as_of=NOW,
        expires_at=NOW + timedelta(minutes=10),
        market_probability=0.40,
        model_probability=0.55,
        probability_std=0.03,
        executable_price=0.42,
        estimated_cost=0.01,
        net_edge_mean=0.12,
        net_edge_lcb=0.05,
        probability_edge_positive=0.95,
        max_executable_usdc=100.0,
        decision="TRADE",
        event_cluster_id=cluster,
    )


class FakeVenue:
    def __init__(self, response=None, error: Exception | None = None):
        self.response = response or {"status": "FILLED", "order_id": "order-1"}
        self.error = error
        self.calls = 0

    def submit_fok(self, intent, preflight, attempt_id):
        self.calls += 1
        if self.error:
            raise self.error
        return self.response


class TradingCoreRiskExecutionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = TradingCoreDB(Path(self.tmp.name) / "core.sqlite")
        self.db.migrate()
        self.policy = RiskPolicy(
            max_position_loss_pct=0.01,
            max_event_cluster_loss_pct=0.015,
            max_total_open_loss_pct=0.03,
            max_book_fraction=0.25,
            min_order_usdc=2.0,
        )
        self.risk = PortfolioRiskService(self.db, self.policy)

    def tearDown(self):
        self.tmp.cleanup()

    def reserve(self, sig=None, amount=10.0, loss=5.0):
        return self.risk.reserve(
            sig or signal(),
            amount_usdc=amount,
            max_loss_usdc=loss,
            account_equity_usdc=1000.0,
            available_cash_usdc=100.0,
            executable_book_capacity_usdc=100.0,
            now=NOW,
        )

    def intent(self, reservation, *, intent_id="intent-1", mode=ExecutionMode.SHADOW):
        return TradeIntent(
            intent_id=intent_id,
            signal_id=reservation.signal_id,
            risk_reservation_id=reservation.reservation_id,
            idempotency_key=f"idem-{intent_id}",
            mode=mode,
            market_id="market-1",
            token_id="token-1",
            outcome="YES",
            side="BUY",
            amount_usdc=reservation.amount_usdc,
            max_price=0.45,
            max_slippage_bps=300,
            max_loss_usdc=reservation.max_loss_usdc,
            created_at=NOW,
            expires_at=NOW + timedelta(minutes=5),
            model_version="model-v1",
            decision_snapshot_id="decision-1",
            event_cluster_id="event-1",
        )

    def test_reservation_is_idempotent_and_enforces_cluster_and_book_limits(self):
        first = self.reserve()
        self.assertEqual(first, self.reserve())
        with self.assertRaises(RiskViolation):
            self.reserve(signal("sig-2", "event-1"), amount=10.0, loss=11.0)
        with self.assertRaises(RiskViolation):
            self.risk.reserve(
                signal("sig-book", "event-book"),
                amount_usdc=30.0,
                max_loss_usdc=5.0,
                account_equity_usdc=1000.0,
                available_cash_usdc=100.0,
                executable_book_capacity_usdc=100.0,
                now=NOW,
            )

    def test_cluster_and_total_open_loss_are_consumable_budgets(self):
        self.reserve(signal("sig-a", "cluster-a"), amount=10.0, loss=5.0)
        self.reserve(signal("sig-b", "cluster-a"), amount=10.0, loss=10.0)
        with self.assertRaises(RiskViolation):
            self.reserve(signal("sig-c", "cluster-a"), amount=2.0, loss=1.0)
        self.reserve(signal("sig-d", "cluster-b"), amount=10.0, loss=10.0)
        with self.assertRaises(RiskViolation):
            self.reserve(signal("sig-e", "cluster-c"), amount=6.0, loss=6.0)

    def test_shadow_uses_state_machine_without_live_arm_and_is_idempotent(self):
        reservation = self.reserve()
        intent = self.intent(reservation)
        venue = FakeVenue()
        service = ExecutionService(
            IntentStore(self.db),
            DoubleLiveGate(self.db, {}),
            OrderBookPreflight(),
            venue,
        )
        levels = [BookLevel(0.40, 20), BookLevel(0.42, 20)]
        result = service.submit(intent, levels, NOW)
        self.assertEqual(result.status, IntentStatus.FILLED)
        self.assertEqual(service.submit(intent, levels, NOW).status, IntentStatus.FILLED)
        self.assertEqual(venue.calls, 1)
        conn = self.db.connect()
        try:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM live_arm").fetchone()[0], 0)
        finally:
            conn.close()

    def test_dry_run_uses_simulated_venue_without_live_arm(self):
        reservation = self.reserve(signal("sig-dry", "event-1"))
        intent = self.intent(reservation, intent_id="intent-dry", mode=ExecutionMode.DRY_RUN)
        venue = FakeVenue()
        result = ExecutionService(
            IntentStore(self.db),
            DoubleLiveGate(self.db, {}),
            OrderBookPreflight(),
            venue,
        ).submit(intent, [BookLevel(0.40, 100)], NOW)
        self.assertEqual(result.status, IntentStatus.FILLED)
        self.assertEqual(venue.calls, 1)

    def test_live_requires_mode_enabled_and_unexpired_database_arm(self):
        reservation = self.reserve()
        live_intent = self.intent(reservation, mode=ExecutionMode.LIVE)
        store = IntentStore(self.db)
        levels = [BookLevel(0.40, 100)]

        with self.assertRaises(ExecutionBlocked):
            ExecutionService(store, DoubleLiveGate(self.db, {}), OrderBookPreflight(), FakeVenue()).submit(
                live_intent, levels, NOW
            )
        with self.assertRaises(ExecutionBlocked):
            ExecutionService(
                store,
                DoubleLiveGate(self.db, {"POLYMARKET_CORE_MODE": "live", "POLYMARKET_CORE_LIVE_ENABLED": "0"}),
                OrderBookPreflight(),
                FakeVenue(),
            ).submit(live_intent, levels, NOW)

        env = {"POLYMARKET_CORE_MODE": "live", "POLYMARKET_CORE_LIVE_ENABLED": "1"}
        with self.assertRaises(ExecutionBlocked):
            ExecutionService(store, DoubleLiveGate(self.db, env), OrderBookPreflight(), FakeVenue()).submit(
                live_intent, levels, NOW
            )
        with self.db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO admission_run(
                    admission_id,model_version,feature_version,mode,period_start,period_end,
                    root_position_count,passed,report_json,created_at,expires_at
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    "admission-1", "model-v1", "features-v1", "shadow",
                    iso_utc(NOW - timedelta(days=84)), iso_utc(NOW), 300, 1, "{}",
                    iso_utc(NOW), iso_utc(NOW + timedelta(days=1)),
                ),
            )
            conn.executemany(
                """
                INSERT INTO source_watermark(
                    source,stream,covered_from,covered_until,observed_count,cursor,
                    complete,checked_at,details_json
                ) VALUES(?,?,?,?,?,?,?,?,?)
                """,
                (
                    (
                        requirement.source,
                        requirement.stream,
                        iso_utc(NOW - timedelta(days=1)),
                        iso_utc(NOW),
                        1,
                        "cursor",
                        1,
                        iso_utc(NOW),
                        "{}",
                    )
                    for requirement in REQUIRED_PROJECTIONS
                ),
            )
            conn.execute(
                """
                INSERT INTO account_snapshot(
                    snapshot_id,source,observed_at,cash_usdc,positions_value_usdc,
                    equity_usdc,payload_json,source_hash
                ) VALUES(?,?,?,?,?,?,?,?)
                """,
                ("snapshot-1", "official", iso_utc(NOW), 100, 0, 100, "{}", "hash-1"),
            )
            conn.execute(
                """
                INSERT INTO live_arm(arm_id,issued_at,expires_at,max_total_usdc,max_order_usdc,consumed_usdc,operator_hash,reason)
                VALUES(?,?,?,?,?,0,?,?)
                """,
                ("arm-1", iso_utc(NOW), iso_utc(NOW + timedelta(minutes=5)), 20.0, 10.0, "operator", "test"),
            )
        venue = FakeVenue()
        result = ExecutionService(store, DoubleLiveGate(self.db, env), OrderBookPreflight(), venue).submit(
            live_intent, levels, NOW
        )
        self.assertEqual(result.status, IntentStatus.FILLED)
        conn = self.db.connect()
        try:
            self.assertEqual(conn.execute("SELECT consumed_usdc FROM live_arm").fetchone()[0], 10.0)
        finally:
            conn.close()

    def test_preflight_rejects_bad_price_and_timeout_becomes_ack_unknown(self):
        reservation = self.reserve()
        intent = self.intent(reservation)
        checked = OrderBookPreflight().evaluate(intent, [BookLevel(0.40, 5), BookLevel(0.50, 50)])
        self.assertFalse(checked.allowed)
        self.assertIn("max_price", checked.reason)

        venue = FakeVenue(error=TimeoutError("response lost after submit"))
        service = ExecutionService(IntentStore(self.db), DoubleLiveGate(self.db, {}), OrderBookPreflight(), venue)
        result = service.submit(intent, [BookLevel(0.40, 100)], NOW)
        self.assertEqual(result.status, IntentStatus.ACK_UNKNOWN)
        self.assertEqual(venue.calls, 1)
        self.assertEqual(service.submit(intent, [BookLevel(0.40, 100)], NOW).status, IntentStatus.ACK_UNKNOWN)
        self.assertEqual(venue.calls, 1)


if __name__ == "__main__":
    unittest.main()
