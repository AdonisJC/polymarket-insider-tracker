from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from trading_core.contracts import ExecutionMode, Fill, PositionStatus, SignalDecision, TradeIntent
from trading_core.database import TradingCoreDB
from trading_core.execution import IntentStore
from trading_core.lifecycle import PositionLifecycleService
from trading_core.risk import PortfolioRiskService, RiskPolicy


NOW = datetime(2026, 7, 11, 9, 0, tzinfo=timezone.utc)


class TradingCoreLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = TradingCoreDB(Path(self.tmp.name) / "core.sqlite")
        self.db.migrate()
        self.risk = PortfolioRiskService(
            self.db,
            RiskPolicy(
                max_position_loss_pct=0.02,
                max_event_cluster_loss_pct=0.03,
                max_total_open_loss_pct=0.05,
                max_book_fraction=0.5,
            ),
        )
        self.lifecycle = PositionLifecycleService(self.db)

    def tearDown(self):
        self.tmp.cleanup()

    def make_intent(self, signal_id: str, intent_id: str, side: str = "BUY"):
        sig = SignalDecision(
            signal_id=signal_id,
            feature_snapshot_id=f"features-{signal_id}",
            model_version="model-v1",
            market_id="market-1",
            token_id="token-1",
            outcome="YES",
            as_of=NOW,
            expires_at=NOW + timedelta(minutes=10),
            market_probability=0.4,
            model_probability=0.55,
            probability_std=0.03,
            executable_price=0.4,
            estimated_cost=0.01,
            net_edge_mean=0.1,
            net_edge_lcb=0.05,
            probability_edge_positive=0.95,
            max_executable_usdc=100,
            decision="TRADE",
            event_cluster_id="event-1",
        )
        reservation = self.risk.reserve(
            sig,
            amount_usdc=10,
            max_loss_usdc=5,
            account_equity_usdc=1000,
            available_cash_usdc=100,
            executable_book_capacity_usdc=100,
            now=NOW,
        )
        intent = TradeIntent(
            intent_id=intent_id,
            signal_id=signal_id,
            risk_reservation_id=reservation.reservation_id,
            idempotency_key=f"idem-{intent_id}",
            mode=ExecutionMode.SHADOW,
            market_id="market-1",
            token_id="token-1",
            outcome="YES",
            side=side,
            amount_usdc=10,
            max_price=0.7,
            max_slippage_bps=500,
            max_loss_usdc=5,
            created_at=NOW,
            expires_at=NOW + timedelta(minutes=5),
            model_version="model-v1",
            decision_snapshot_id=f"decision-{signal_id}",
            event_cluster_id="event-1",
        )
        IntentStore(self.db).create(intent)
        return intent, reservation

    @staticmethod
    def fill(fill_id, intent, side, shares, price, minute):
        return Fill(
            fill_id=fill_id,
            intent_id=intent.intent_id,
            order_attempt_id=f"attempt-{fill_id}",
            exchange_order_id=f"order-{fill_id}",
            market_id="market-1",
            token_id="token-1",
            side=side,
            shares=shares,
            price=price,
            fee_usdc=0.05,
            occurred_at=NOW + timedelta(minutes=minute),
        )

    def test_position_is_created_and_closed_only_by_confirmed_fills(self):
        entry_intent, reservation = self.make_intent("sig-entry", "intent-entry")
        entry = self.fill("fill-entry", entry_intent, "BUY", 10, 0.4, 1)
        position = self.lifecycle.apply_fill(
            entry,
            strategy_version="model-v1",
            mode=ExecutionMode.SHADOW,
            event_cluster_id="event-1",
        )
        self.assertEqual(position.status, PositionStatus.OPEN)
        self.assertAlmostEqual(position.shares, 10)
        self.assertAlmostEqual(position.cost_basis_usdc, 4.05)
        # Idempotent fill replay cannot duplicate shares.
        replay = self.lifecycle.apply_fill(
            entry,
            strategy_version="model-v1",
            mode=ExecutionMode.SHADOW,
            event_cluster_id="event-1",
        )
        self.assertEqual(replay.shares, 10)

        exit_intent, _ = self.make_intent("sig-exit", "intent-exit", side="SELL")
        partial = self.lifecycle.apply_fill(
            self.fill("fill-partial", exit_intent, "SELL", 4, 0.5, 2),
            strategy_version="model-v1",
            mode=ExecutionMode.SHADOW,
            event_cluster_id="event-1",
        )
        self.assertEqual(partial.status, PositionStatus.OPEN)
        self.assertAlmostEqual(partial.shares, 6)
        closed = self.lifecycle.apply_fill(
            self.fill("fill-close", exit_intent, "SELL", 6, 0.6, 3),
            strategy_version="model-v1",
            mode=ExecutionMode.SHADOW,
            event_cluster_id="event-1",
        )
        self.assertEqual(closed.status, PositionStatus.CLOSED)
        self.assertEqual(closed.shares, 0)
        self.assertGreater(closed.realized_pnl_usdc, 0)
        conn = self.db.connect()
        try:
            status = conn.execute(
                "SELECT status FROM risk_reservation WHERE reservation_id=?",
                (reservation.reservation_id,),
            ).fetchone()[0]
            self.assertEqual(status, "RELEASED")
        finally:
            conn.close()

    def test_external_position_is_quarantined_then_redeemed(self):
        external = self.lifecycle.import_external_position(
            external_ref="account-snapshot:1",
            market_id="market-void",
            token_id="token-void",
            shares=31.47,
            cost_basis_usdc=16.05,
            event_cluster_id="event-void",
            observed_at=NOW,
        )
        self.assertEqual(external.status, PositionStatus.EXTERNAL_UNLINKED)
        quarantined = self.lifecycle.quarantine_external(external.root_position_id, "no linked fill")
        self.assertEqual(quarantined.status, PositionStatus.QUARANTINED_EXIT_ONLY)
        redeemable = self.lifecycle.mark_redeemable(external.root_position_id, "resolution-1")
        self.assertEqual(redeemable.status, PositionStatus.REDEEMABLE)
        redeeming = self.lifecycle.begin_redeem(external.root_position_id, "redeem-1")
        self.assertEqual(redeeming.status, PositionStatus.REDEEMING)
        settled = self.lifecycle.settle_redeem(
            external.root_position_id,
            payout_usdc=15.735,
            external_ref="redeem-tx-1",
            occurred_at=NOW + timedelta(minutes=5),
        )
        self.assertEqual(settled.status, PositionStatus.SETTLED)
        self.assertEqual(settled.shares, 0)


if __name__ == "__main__":
    unittest.main()
