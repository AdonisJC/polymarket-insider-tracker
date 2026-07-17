"""State-machine and counterexample tests for persistent maker quotes."""

from __future__ import annotations

from dataclasses import replace
import math
import unittest

from trading_core.maker_order_lifecycle import (
    DecisionReason,
    HealthState,
    LifecycleAction,
    OrderLifecycleState,
    QuoteIntentEnvelope,
    decide_order_lifecycle,
)


def intent() -> QuoteIntentEnvelope:
    return QuoteIntentEnvelope(
        min_price=0.39,
        preferred_price=0.40,
        max_price=0.41,
        min_remaining_size=8.0,
        preferred_size=10.0,
        max_remaining_size=12.0,
    )


def working(**changes) -> OrderLifecycleState:
    state = OrderLifecycleState(
        health=HealthState.HEALTHY,
        has_working_order=True,
        intent=intent(),
        order_price=0.40,
        remaining_size=10.0,
        keep_value_lcb=0.05,
        replacement_value_lcb=0.06,
        replacement_advantage_lcb=0.001,
        minimum_replacement_advantage=0.01,
    )
    return replace(state, **changes)


class MakerOrderLifecycleTests(unittest.TestCase):
    def test_preferred_price_and_size_are_not_equality_targets(self) -> None:
        shifted = QuoteIntentEnvelope(
            0.39, 0.405, 0.41, 8.0, 11.5, 12.0, tick_size=0.001,
        )
        result = decide_order_lifecycle(working(intent=shifted, order_price=0.391, remaining_size=8.1))
        self.assertEqual(result.action, LifecycleAction.KEEP)
        self.assertEqual(result.reason, DecisionReason.INTENT_ENVELOPE_HOLDS)
        self.assertTrue(result.price_within_intent)
        self.assertTrue(result.size_within_intent)

    def test_off_tick_price_inside_numeric_range_is_not_authorized(self) -> None:
        result = decide_order_lifecycle(working(order_price=0.405))
        self.assertEqual(result.action, LifecycleAction.CANCEL_THEN_REPLACE)
        self.assertEqual(result.reason, DecisionReason.PRICE_OUTSIDE_INTENT)
        self.assertFalse(result.price_within_intent)

    def test_safe_incumbent_survives_one_tick_preferred_price_drift(self) -> None:
        drifted = QuoteIntentEnvelope(
            0.46, 0.48, 0.49, 8.0, 10.0, 12.0, tick_size=0.01,
        )
        result = decide_order_lifecycle(working(
            intent=drifted,
            order_price=0.49,
            keep_value_lcb=None,
            keep_value_ucb=None,
            replacement_value_lcb=None,
            replacement_advantage_lcb=None,
        ))
        self.assertEqual(result.action, LifecycleAction.FREEZE)
        self.assertEqual(result.reason, DecisionReason.VALUATION_UNAVAILABLE)
        self.assertTrue(result.price_within_intent)

    def test_confirmed_positive_incremental_advantage_replaces(self) -> None:
        result = decide_order_lifecycle(working(
            replacement_value_lcb=0.09,
            replacement_advantage_lcb=0.02,
            replacement_signal_confirmed=True,
        ))
        self.assertEqual(result.action, LifecycleAction.CANCEL_THEN_REPLACE)
        self.assertEqual(result.reason, DecisionReason.REPLACEMENT_ADVANTAGE)

    def test_unconfirmed_replacement_signal_preserves_queue(self) -> None:
        result = decide_order_lifecycle(working(
            replacement_advantage_lcb=0.02,
            replacement_signal_confirmed=False,
        ))
        self.assertEqual(result.action, LifecycleAction.KEEP)
        self.assertEqual(result.reason, DecisionReason.REPLACEMENT_NOT_CONFIRMED)

    def test_negative_continuation_without_better_replacement_cancels(self) -> None:
        result = decide_order_lifecycle(working(
            keep_value_lcb=-0.02,
            keep_value_ucb=-0.001,
            replacement_value_lcb=-0.01,
            replacement_advantage_lcb=0.005,
        ))
        self.assertEqual(result.action, LifecycleAction.CANCEL)
        self.assertEqual(result.reason, DecisionReason.CONTINUATION_VALUE_NEGATIVE)

    def test_outside_price_envelope_replaces_only_with_positive_candidate(self) -> None:
        replace_result = decide_order_lifecycle(working(
            order_price=0.42,
            replacement_value_lcb=0.03,
        ))
        cancel_result = decide_order_lifecycle(working(
            order_price=0.42,
            replacement_value_lcb=-0.01,
        ))
        self.assertEqual(replace_result.action, LifecycleAction.CANCEL_THEN_REPLACE)
        self.assertEqual(cancel_result.action, LifecycleAction.CANCEL)
        self.assertEqual(replace_result.reason, DecisionReason.PRICE_OUTSIDE_INTENT)

    def test_partial_fill_below_envelope_adds_without_canceling_old_order(self) -> None:
        result = decide_order_lifecycle(working(remaining_size=7.0, add_allowed=True))
        self.assertEqual(result.action, LifecycleAction.ADD)
        self.assertEqual(result.reason, DecisionReason.SIZE_BELOW_INTENT)

    def test_transient_feed_gap_freezes_but_hard_risk_still_cancels(self) -> None:
        frozen = decide_order_lifecycle(working(health=HealthState.SUSPECT))
        canceled = decide_order_lifecycle(working(
            health=HealthState.SUSPECT,
            risk_limit_breached=True,
        ))
        self.assertEqual(frozen.action, LifecycleAction.FREEZE)
        self.assertEqual(frozen.reason, DecisionReason.DATA_SUSPECT)
        self.assertEqual(canceled.action, LifecycleAction.CANCEL)
        self.assertEqual(canceled.reason, DecisionReason.RISK_LIMIT_BREACH)

    def test_unrecoverable_feed_cancels_existing_and_freezes_new(self) -> None:
        existing = decide_order_lifecycle(working(health=HealthState.UNRECOVERABLE))
        absent = decide_order_lifecycle(OrderLifecycleState(
            health=HealthState.UNRECOVERABLE,
            has_working_order=False,
            intent=intent(),
        ))
        self.assertEqual(existing.action, LifecycleAction.CANCEL)
        self.assertEqual(absent.action, LifecycleAction.FREEZE)
        self.assertEqual(existing.reason, DecisionReason.DATA_UNRECOVERABLE)

    def test_unknown_venue_state_must_reconcile_before_hard_or_soft_action(self) -> None:
        result = decide_order_lifecycle(working(
            venue_state_known=False,
            emergency_stop=True,
            replacement_advantage_lcb=1.0,
            replacement_signal_confirmed=True,
        ))
        self.assertEqual(result.action, LifecycleAction.RECONCILE_UNKNOWN)
        self.assertEqual(result.reason, DecisionReason.VENUE_STATE_UNKNOWN)

        unseen = decide_order_lifecycle(OrderLifecycleState(
            health=HealthState.HEALTHY,
            has_working_order=False,
            venue_state_known=False,
            intent=intent(),
        ))
        self.assertEqual(unseen.action, LifecycleAction.RECONCILE_UNKNOWN)

    def test_negative_continuation_does_not_wait_for_unconfirmed_replacement(self) -> None:
        result = decide_order_lifecycle(working(
            keep_value_lcb=-0.01,
            keep_value_ucb=-0.001,
            replacement_value_lcb=0.05,
            replacement_advantage_lcb=0.02,
            replacement_signal_confirmed=False,
        ))
        self.assertEqual(result.action, LifecycleAction.CANCEL)
        self.assertEqual(result.reason, DecisionReason.CONTINUATION_VALUE_NEGATIVE)

    def test_uncertain_continuation_interval_preserves_queue(self) -> None:
        result = decide_order_lifecycle(working(
            keep_value_lcb=-0.01,
            keep_value_ucb=0.01,
        ))
        self.assertEqual(result.action, LifecycleAction.KEEP)
        self.assertEqual(result.reason, DecisionReason.INTENT_ENVELOPE_HOLDS)

    def test_hard_safety_has_priority_over_replacement(self) -> None:
        result = decide_order_lifecycle(working(
            market_terminal=True,
            replacement_advantage_lcb=1.0,
            replacement_signal_confirmed=True,
        ))
        self.assertEqual(result.action, LifecycleAction.CANCEL)
        self.assertEqual(result.reason, DecisionReason.MARKET_TERMINAL)

    def test_missing_intent_cancels_existing_but_healthy_intent_adds_new(self) -> None:
        canceled = decide_order_lifecycle(working(intent=None))
        added = decide_order_lifecycle(OrderLifecycleState(
            health=HealthState.HEALTHY,
            has_working_order=False,
            intent=intent(),
        ))
        self.assertEqual(canceled.action, LifecycleAction.CANCEL)
        self.assertEqual(canceled.reason, DecisionReason.NO_ACTIVE_INTENT)
        self.assertEqual(added.action, LifecycleAction.ADD)
        self.assertEqual(added.reason, DecisionReason.NO_WORKING_ORDER)

    def test_missing_valuation_freezes_instead_of_guessing(self) -> None:
        result = decide_order_lifecycle(working(keep_value_lcb=None))
        self.assertEqual(result.action, LifecycleAction.FREEZE)
        self.assertEqual(result.reason, DecisionReason.VALUATION_UNAVAILABLE)

    def test_invalid_or_non_finite_state_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            QuoteIntentEnvelope(0.41, 0.40, 0.42, 1.0, 2.0, 3.0)
        with self.assertRaises(ValueError):
            replace(working(), replacement_advantage_lcb=math.nan)
        with self.assertRaises(ValueError):
            OrderLifecycleState(
                health=HealthState.HEALTHY,
                has_working_order=False,
                intent=intent(),
                order_price=0.40,
            )


if __name__ == "__main__":
    unittest.main()
