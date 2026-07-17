from __future__ import annotations

from datetime import datetime, timedelta, timezone
import unittest

from trading_core.maker_lifecycle_replay import (
    HealthStateEvent,
    MarketTradeEvent,
    QuoteTargetEvent,
    ReplayHealth,
    ReplayPolicy,
    compare_lifecycle_replays,
    replay_lifecycle,
)
from trading_core.maker_market_phase import MarketPhase
from trading_core.maker_quote_intent import PriceTickRange, QuoteIntent, QuotePurpose


START = datetime(2026, 7, 17, 0, 0, tzinfo=timezone.utc)


def intent(at: datetime, *, minimum: float = 0.46, maximum: float = 0.48, watermark: str = "epoch-1") -> QuoteIntent:
    return QuoteIntent(
        market_id="condition-1",
        event_id="event-1",
        token_id="yes-token",
        complement_token_id="no-token",
        side="BUY",
        purpose=QuotePurpose.ENTRY,
        price_range=PriceTickRange(minimum, maximum, 0.01),
        minimum_remaining_size=1.0,
        target_remaining_size=10.0,
        maximum_remaining_size=12.0,
        expected_net_ev_lcb_usdc=0.05,
        condition_risk_permitted=True,
        portfolio_risk_permitted=True,
        market_phase=MarketPhase.NORMAL,
        issued_at=at,
        valid_until=at + timedelta(hours=1),
        strategy_version="maker-condition-v5",
        evidence_version="maker-evidence-v5",
        watermark_identity=watermark,
    )


def target(
    minute: int,
    *,
    price: float = 0.46,
    size: float = 10.0,
    queue: float = 100.0,
    minimum: float = 0.46,
    maximum: float = 0.48,
    watermark: str = "epoch-1",
) -> QuoteTargetEvent:
    at = START + timedelta(minutes=minute)
    return QuoteTargetEvent(
        occurred_at=at,
        target_price=price,
        target_size=size,
        queue_ahead=queue,
        intent=intent(at, minimum=minimum, maximum=maximum, watermark=watermark),
    )


def trade(minute: int, event_id: str, *, price: float, shares: float, side: str = "SELL") -> MarketTradeEvent:
    return MarketTradeEvent(
        event_id=event_id,
        occurred_at=START + timedelta(minutes=minute),
        price=price,
        shares=shares,
        economic_side=side,
    )


class MakerLifecycleReplayTests(unittest.TestCase):
    def test_small_target_drift_preserves_v5_queue_and_produces_conservative_fill(self) -> None:
        events = (
            target(0, price=0.46, size=10.0, queue=100.0),
            trade(1, "trade-1", price=0.46, shares=60.0),
            # A 0.2% size drift exceeds v4's equality tolerance, while the old
            # quote is still inside v5's safe price/remaining-size mandate.
            target(2, price=0.46, size=10.02, queue=100.0),
            trade(3, "trade-2", price=0.46, shares=50.0),
        )
        result = compare_lifecycle_replays(events)

        self.assertEqual(result.v4.replacement_count, 1)
        self.assertEqual(result.v4.cancellation_count, 1)
        self.assertEqual(result.v4.queue_progress_lost_shares, 60.0)
        self.assertEqual(result.v4.simulated_fill_count, 0)
        self.assertEqual(result.v4.ending_order.queue_ahead, 50.0)

        self.assertEqual(result.v5.keep_count, 1)
        self.assertEqual(result.v5.cancellation_count, 0)
        self.assertEqual(result.v5.queue_progress_lost_shares, 0.0)
        self.assertEqual(result.v5.simulated_fill_count, 1)
        self.assertEqual(result.v5.simulated_fill_shares, 10.0)
        self.assertIsNone(result.v5.ending_order)
        self.assertEqual(result.avoided_cancellations, 1)
        self.assertEqual(result.preserved_queue_progress_shares, 60.0)

    def test_hard_safety_cancels_v5_immediately(self) -> None:
        events = (
            target(0, queue=100.0),
            trade(1, "trade-1", price=0.46, shares=30.0),
            HealthStateEvent(
                occurred_at=START + timedelta(minutes=2),
                health=ReplayHealth.UNRECOVERABLE,
            ),
        )
        result = compare_lifecycle_replays(events)
        for replay in (result.v4, result.v5):
            self.assertEqual(replay.cancellation_count, 1)
            self.assertEqual(replay.hard_safety_cancellation_count, 1)
            self.assertEqual(replay.queue_progress_lost_shares, 30.0)
            self.assertIsNone(replay.ending_order)

    def test_suspect_feed_freezes_v5_but_v4_discards_queue(self) -> None:
        events = (
            target(0, queue=100.0),
            trade(1, "trade-1", price=0.46, shares=25.0),
            HealthStateEvent(
                occurred_at=START + timedelta(minutes=2),
                health=ReplayHealth.SUSPECT,
            ),
        )
        result = compare_lifecycle_replays(events)
        self.assertEqual(result.v4.cancellation_count, 1)
        self.assertIsNone(result.v4.ending_order)
        self.assertEqual(result.v5.cancellation_count, 0)
        self.assertEqual(result.v5.freeze_count, 1)
        self.assertEqual(result.v5.ending_order.queue_ahead, 75.0)

    def test_replacement_never_inherits_canceled_queue_progress(self) -> None:
        events = (
            target(0, price=0.46, queue=100.0),
            trade(1, "trade-1", price=0.46, shares=60.0),
            target(2, price=0.47, queue=500.0, minimum=0.47, maximum=0.48),
            trade(3, "trade-2", price=0.47, shares=499.0),
        )
        result = replay_lifecycle(events, policy=ReplayPolicy.V5_PERSISTENT_INTENT)
        self.assertEqual(result.replacement_count, 1)
        self.assertEqual(result.queue_progress_lost_shares, 60.0)
        self.assertEqual(result.replacement_queue_ahead_shares, 500.0)
        self.assertEqual(result.simulated_fill_count, 0)
        self.assertEqual(result.ending_order.queue_ahead, 1.0)

    def test_strict_trade_through_matches_existing_shadow_rule(self) -> None:
        events = (
            target(0, price=0.47, queue=1_000_000.0),
            trade(1, "trade-through", price=0.46, shares=0.01),
        )
        result = compare_lifecycle_replays(events)
        for replay in (result.v4, result.v5):
            self.assertEqual(replay.simulated_fill_count, 1)
            self.assertEqual(replay.simulated_fill_shares, 10.0)
            self.assertEqual(replay.queue_consumed_shares, 0.0)
            self.assertIsNone(replay.ending_order)

    def test_duplicate_or_incompatible_trades_cannot_manufacture_fill(self) -> None:
        duplicate = trade(1, "same-id", price=0.46, shares=60.0)
        events = (
            target(0, queue=100.0),
            duplicate,
            duplicate,
            trade(2, "wrong-side", price=0.46, shares=1_000.0, side="BUY"),
        )
        result = replay_lifecycle(events, policy=ReplayPolicy.V5_PERSISTENT_INTENT)
        self.assertEqual(result.duplicate_trade_count, 1)
        self.assertEqual(result.queue_consumed_shares, 60.0)
        self.assertEqual(result.simulated_fill_count, 0)
        self.assertEqual(result.ending_order.queue_ahead, 40.0)

    def test_trade_at_order_creation_time_is_not_credited(self) -> None:
        events = (
            target(0, queue=0.0),
            trade(0, "same-time", price=0.46, shares=100.0),
        )
        result = replay_lifecycle(events, policy=ReplayPolicy.V5_PERSISTENT_INTENT)
        self.assertEqual(result.simulated_fill_count, 0)
        self.assertIsNotNone(result.ending_order)

    def test_replay_rejects_out_of_order_or_unsafe_target_inputs(self) -> None:
        with self.assertRaises(ValueError):
            replay_lifecycle(
                (trade(1, "later", price=0.46, shares=1.0), target(0)),
                policy=ReplayPolicy.V5_PERSISTENT_INTENT,
            )
        with self.assertRaises(ValueError):
            QuoteTargetEvent(
                occurred_at=START,
                target_price=0.45,
                target_size=10.0,
                queue_ahead=0.0,
                intent=intent(START),
            )


if __name__ == "__main__":
    unittest.main()
