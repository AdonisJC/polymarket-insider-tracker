"""Integration tests for the pure maker order lifecycle controller."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import unittest

from trading_core.maker_market_phase import MarketPhase
from trading_core.maker_order_controller import (
    MakerOrderController,
    OrderControllerInput,
    WorkingMakerOrder,
    control_maker_order,
)
from trading_core.maker_order_lifecycle import (
    DecisionReason,
    HealthState,
    LifecycleAction,
)
from trading_core.maker_order_value import (
    OrderValueInputs,
    QueueEstimate,
    QueueFlowEvidence,
)
from trading_core.maker_quote_intent import PriceTickRange, QuoteIntent, QuotePurpose


NOW = datetime(2026, 7, 17, 12, 0, tzinfo=timezone.utc)


def _intent(**changes) -> QuoteIntent:
    values = {
        "market_id": "condition-1",
        "event_id": "event-1",
        "token_id": "yes",
        "complement_token_id": "no",
        "side": "BUY",
        "purpose": QuotePurpose.ENTRY,
        "price_range": PriceTickRange(0.44, 0.46, 0.01),
        "placement_price": 0.45,
        "minimum_remaining_size": 8.0,
        "target_remaining_size": 10.0,
        "maximum_remaining_size": 12.0,
        "expected_net_ev_lcb_usdc": 0.02,
        "condition_risk_permitted": True,
        "portfolio_risk_permitted": True,
        "market_phase": MarketPhase.NORMAL,
        "issued_at": NOW,
        "valid_until": NOW + timedelta(minutes=30),
        "strategy_version": "maker-v5",
        "evidence_version": "evidence-v5",
        "watermark_identity": "healthy-epoch-7",
    }
    values.update(changes)
    return QuoteIntent(**values)


def _working(**changes) -> WorkingMakerOrder:
    values = {
        "market_id": "condition-1",
        "event_id": "event-1",
        "token_id": "yes",
        "complement_token_id": "no",
        "side": "BUY",
        "price": 0.45,
        "remaining_size": 10.0,
        "strategy_version": "maker-v5",
        "evidence_version": "evidence-v5",
        "watermark_identity": "healthy-epoch-7",
    }
    values.update(changes)
    return WorkingMakerOrder(**values)


def _value(*, price=0.45, remaining=10.0, queue=20.0, edge=0.02, sparse=False):
    flow = QueueFlowEvidence(
        same_price_volume_blocks=((40.0,) if sparse else (40.0,) * 12),
        block_seconds=60.0,
    )
    return OrderValueInputs(
        price=price,
        remaining_shares=remaining,
        queue=QueueEstimate(queue, queue),
        horizon_seconds=60.0,
        gross_edge_per_share=edge,
        markout_mean_per_share=0.001,
        markout_stderr_per_share=0.0001,
        markout_sample_count=60,
        inventory_risk_delta_usdc=0.0,
        capital_cost_usdc_per_second=0.0,
        flow=flow,
    )


def _state(**changes) -> OrderControllerInput:
    values = {
        "observed_at": NOW + timedelta(minutes=5),
        "health": HealthState.HEALTHY,
        "intent": _intent(),
        "working_order": _working(),
        "keep_value_inputs": _value(queue=0.0),
        "replacement_value_inputs": _value(queue=35.0),
    }
    values.update(changes)
    return OrderControllerInput(**values)


class MakerOrderControllerTests(unittest.TestCase):
    def test_healthy_order_inside_intent_preserves_queue(self):
        result = control_maker_order(_state())
        self.assertEqual(result.lifecycle.action, LifecycleAction.KEEP)
        self.assertEqual(result.lifecycle.reason, DecisionReason.INTENT_ENVELOPE_HOLDS)
        self.assertGreater(result.values.comparison.queue_position_value_usdc, 0.0)
        self.assertEqual(result.intent_id, _intent().intent_id)

    def test_complete_confirmed_value_advantage_replaces(self):
        state = _state(
            keep_value_inputs=_value(queue=1_000.0, edge=0.01),
            replacement_value_inputs=_value(queue=0.0, edge=0.05),
            replacement_signal_confirmed=True,
        )
        result = control_maker_order(state)
        self.assertTrue(result.values.comparison.replacement_dominates)
        self.assertEqual(result.lifecycle.action, LifecycleAction.CANCEL_THEN_REPLACE)
        self.assertEqual(result.lifecycle.reason, DecisionReason.REPLACEMENT_ADVANTAGE)

    def test_incomplete_replacement_evidence_cannot_soft_replace(self):
        state = _state(
            keep_value_inputs=_value(queue=1_000.0, edge=0.01),
            replacement_value_inputs=_value(queue=0.0, edge=0.50, sparse=True),
            replacement_signal_confirmed=True,
        )
        result = control_maker_order(state)
        self.assertFalse(result.values.comparison.evidence_complete)
        self.assertFalse(result.values.comparison.replacement_dominates)
        self.assertNotEqual(result.lifecycle.action, LifecycleAction.CANCEL_THEN_REPLACE)

    def test_hard_risk_and_unknown_venue_override_profitable_replacement(self):
        profitable = {
            "keep_value_inputs": _value(queue=1_000.0, edge=0.01),
            "replacement_value_inputs": _value(queue=0.0, edge=0.50),
            "replacement_signal_confirmed": True,
        }
        risk = control_maker_order(_state(
            **profitable,
            portfolio_risk_permitted=False,
        ))
        unknown = control_maker_order(_state(
            **profitable,
            venue_state_known=False,
            emergency_stop=True,
        ))
        self.assertEqual(risk.lifecycle.action, LifecycleAction.CANCEL)
        self.assertEqual(risk.lifecycle.reason, DecisionReason.RISK_LIMIT_BREACH)
        self.assertEqual(unknown.lifecycle.action, LifecycleAction.RECONCILE_UNKNOWN)

    def test_expired_intent_cancels_an_existing_order(self):
        expired = _intent(valid_until=NOW + timedelta(minutes=1))
        result = control_maker_order(_state(
            observed_at=NOW + timedelta(minutes=2),
            intent=expired,
        ))
        self.assertFalse(result.values.intent_active)
        self.assertEqual(result.lifecycle.action, LifecycleAction.CANCEL)
        self.assertEqual(result.lifecycle.reason, DecisionReason.NO_ACTIVE_INTENT)

    def test_incumbent_inside_price_band_still_obeys_buy_notional_authority(self):
        intent = _intent(
            price_range=PriceTickRange(0.46, 0.49, 0.01),
            placement_price=0.48,
            target_remaining_size=10.0,
            maximum_remaining_size=12.0,
            maximum_notional_usdc=5.0,
        )
        permitted = control_maker_order(_state(
            intent=intent,
            working_order=_working(price=0.49, remaining_size=10.2),
            keep_value_inputs=None,
            replacement_value_inputs=None,
        ))
        breached = control_maker_order(_state(
            intent=intent,
            working_order=_working(price=0.49, remaining_size=10.3),
            keep_value_inputs=None,
            replacement_value_inputs=None,
        ))
        self.assertEqual(permitted.lifecycle.action, LifecycleAction.FREEZE)
        self.assertEqual(permitted.lifecycle.reason, DecisionReason.VALUATION_UNAVAILABLE)
        self.assertEqual(breached.lifecycle.action, LifecycleAction.CANCEL)
        self.assertEqual(breached.lifecycle.reason, DecisionReason.RISK_LIMIT_BREACH)

    def test_rounding_tail_drift_keeps_queue_until_the_plan_budget_really_falls(self):
        stable_budget = _intent(
            price_range=PriceTickRange(0.55, 0.57, 0.01),
            placement_price=0.56,
            minimum_remaining_size=8.0,
            target_remaining_size=8.92,
            maximum_remaining_size=9.0,
            maximum_notional_usdc=5.0,
        )
        incumbent = _working(price=0.57, remaining_size=8.77)
        kept = control_maker_order(_state(
            intent=stable_budget,
            working_order=incumbent,
            keep_value_inputs=None,
            replacement_value_inputs=None,
        ))
        reduced_budget = replace(stable_budget, maximum_notional_usdc=4.998)
        canceled = control_maker_order(_state(
            intent=reduced_budget,
            working_order=incumbent,
            keep_value_inputs=None,
            replacement_value_inputs=None,
        ))
        self.assertEqual(kept.lifecycle.action, LifecycleAction.FREEZE)
        self.assertEqual(canceled.lifecycle.action, LifecycleAction.CANCEL)
        self.assertEqual(canceled.lifecycle.reason, DecisionReason.RISK_LIMIT_BREACH)

    def test_version_or_watermark_change_is_hard_cancel(self):
        version = control_maker_order(_state(
            working_order=_working(strategy_version="old"),
        ))
        watermark = control_maker_order(_state(
            working_order=_working(watermark_identity="old-epoch"),
        ))
        self.assertEqual(version.lifecycle.action, LifecycleAction.CANCEL)
        self.assertEqual(version.lifecycle.reason, DecisionReason.STRATEGY_VERSION_CHANGED)
        self.assertEqual(watermark.lifecycle.action, LifecycleAction.CANCEL)
        self.assertEqual(watermark.lifecycle.reason, DecisionReason.EVIDENCE_VERSION_CHANGED)

    def test_suspect_health_freezes_mutation(self):
        result = control_maker_order(_state(health=HealthState.SUSPECT))
        self.assertEqual(result.lifecycle.action, LifecycleAction.FREEZE)
        self.assertEqual(result.lifecycle.reason, DecisionReason.DATA_SUSPECT)

    def test_absent_order_adds_only_with_complete_candidate_evidence(self):
        complete = control_maker_order(_state(
            working_order=None,
            keep_value_inputs=None,
        ))
        incomplete = control_maker_order(_state(
            working_order=None,
            keep_value_inputs=None,
            replacement_value_inputs=_value(sparse=True),
        ))
        self.assertEqual(complete.lifecycle.action, LifecycleAction.ADD)
        self.assertEqual(incomplete.lifecycle.action, LifecycleAction.FREEZE)

    def test_identity_mismatch_cancels_as_no_active_intent_for_that_lane(self):
        result = control_maker_order(_state(
            working_order=_working(token_id="other-token"),
        ))
        self.assertFalse(result.values.working_identity_matches_intent)
        self.assertEqual(result.lifecycle.action, LifecycleAction.CANCEL)
        self.assertEqual(result.lifecycle.reason, DecisionReason.NO_ACTIVE_INTENT)

    def test_value_inputs_must_match_order_and_intent(self):
        with self.assertRaises(ValueError):
            _state(keep_value_inputs=_value(price=0.44))
        with self.assertRaises(ValueError):
            _state(replacement_value_inputs=_value(price=0.47))
        with self.assertRaises(ValueError):
            _state(replacement_value_inputs=_value(price=0.44))
        with self.assertRaises(ValueError):
            _state(working_order=None, keep_value_inputs=_value())

    def test_facade_and_function_are_deterministically_identical(self):
        state = _state()
        self.assertEqual(MakerOrderController.decide(state), control_maker_order(state))

    def test_exit_intent_can_add_a_complete_risk_reducing_negative_ev_quote(self):
        intent = _intent(
            side="SELL",
            purpose=QuotePurpose.EXIT,
            market_phase=MarketPhase.EXIT_ONLY,
            expected_net_ev_lcb_usdc=-0.05,
        )
        candidate = _value(edge=-0.01)
        result = control_maker_order(_state(
            intent=intent,
            working_order=None,
            keep_value_inputs=None,
            replacement_value_inputs=candidate,
        ))
        self.assertEqual(result.lifecycle.action, LifecycleAction.ADD)

    def test_research_entry_is_explicitly_authorized_for_shadow_cold_start_only(self):
        research = _intent(
            purpose=QuotePurpose.RESEARCH_ENTRY,
            expected_net_ev_lcb_usdc=-0.01,
        )
        sparse = _value(sparse=True)
        denied = control_maker_order(_state(
            intent=research, working_order=None, keep_value_inputs=None,
            replacement_value_inputs=sparse,
        ))
        allowed = control_maker_order(_state(
            intent=research, working_order=None, keep_value_inputs=None,
            replacement_value_inputs=sparse, research_allowed=True,
        ))
        self.assertEqual(denied.lifecycle.action, LifecycleAction.FREEZE)
        self.assertEqual(allowed.lifecycle.action, LifecycleAction.ADD)

    def test_research_entry_with_incomplete_keep_evidence_freezes_without_a_ticket(self):
        # Without a configured research ticket, a RESEARCH_ENTRY lane with
        # incomplete keep-value evidence still FREEZES on the working order,
        # preserving the original conservative behaviour for cohorts that do
        # not allocate an exploration budget.
        research = _intent(
            purpose=QuotePurpose.RESEARCH_ENTRY,
            expected_net_ev_lcb_usdc=-0.01,
        )
        result = control_maker_order(_state(
            intent=research,
            working_order=_working(),
            keep_value_inputs=_value(sparse=True),
            replacement_value_inputs=_value(sparse=True, queue=35.0),
            research_allowed=True,
            research_ticket_usdc=0.0,
        ))
        self.assertEqual(result.lifecycle.action, LifecycleAction.FREEZE)
        self.assertEqual(result.lifecycle.reason, DecisionReason.VALUATION_UNAVAILABLE)

    def test_research_entry_with_incomplete_keep_evidence_keeps_via_bounded_loss_prior(self):
        # The cold-start deadlock breaker: a RESEARCH_ENTRY lane with a
        # configured research ticket no longer FREEZES on missing keep-value
        # evidence.  The order is KEPT inside the intent envelope using a
        # symmetric bounded-loss prior of +/-research_ticket_usdc, so it can
        # keep resting at a live price and be traded through to seed markout.
        research = _intent(
            purpose=QuotePurpose.RESEARCH_ENTRY,
            expected_net_ev_lcb_usdc=-0.01,
        )
        ticket = 5.0
        result = control_maker_order(_state(
            intent=research,
            working_order=_working(),
            keep_value_inputs=_value(sparse=True),
            replacement_value_inputs=_value(sparse=True, queue=35.0),
            research_allowed=True,
            research_ticket_usdc=ticket,
        ))
        self.assertEqual(result.lifecycle.action, LifecycleAction.KEEP)
        self.assertEqual(result.lifecycle.reason, DecisionReason.INTENT_ENVELOPE_HOLDS)
        self.assertAlmostEqual(result.lifecycle.keep_value_lcb, -ticket)
        self.assertAlmostEqual(result.lifecycle_state.keep_value_ucb, ticket)

    def test_research_entry_bounded_prior_does_not_mask_hard_safety(self):
        # The conservative prior unlocks valuation but never overrides the
        # hard-safety branch.  An emergency stop still cancels the research order.
        research = _intent(
            purpose=QuotePurpose.RESEARCH_ENTRY,
            expected_net_ev_lcb_usdc=-0.01,
        )
        result = control_maker_order(_state(
            intent=research,
            working_order=_working(),
            keep_value_inputs=_value(sparse=True),
            replacement_value_inputs=_value(sparse=True, queue=35.0),
            research_allowed=True,
            research_ticket_usdc=5.0,
            emergency_stop=True,
        ))
        self.assertEqual(result.lifecycle.action, LifecycleAction.CANCEL)
        self.assertEqual(result.lifecycle.reason, DecisionReason.EMERGENCY_STOP)

    def test_research_entry_bounded_prior_lets_price_drift_requote_via_cancel(self):
        # When the market drifts so the resting price falls outside the intent
        # envelope, the bounded-loss prior must not trap the order.  The normal
        # PRICE_OUTSIDE_INTENT path cancels (replacement evidence is incomplete,
        # so it cannot soft-replace), and the next cycle re-adds at the fresh
        # touch.  This is the requote mechanism that the freeze was blocking.
        research = _intent(
            purpose=QuotePurpose.RESEARCH_ENTRY,
            expected_net_ev_lcb_usdc=-0.01,
        )
        # Price 0.43 is outside the intent range [0.44, 0.46] but its notional
        # 0.43 * 10 = 4.3 stays under the BUY maximum_notional_usdc of 4.5, so
        # the only lifecycle trigger is the price envelope, not a risk breach.
        stale = _working(price=0.43, remaining_size=10.0)
        result = control_maker_order(_state(
            intent=research,
            working_order=stale,
            keep_value_inputs=_value(price=0.43, queue=0.0, sparse=True),
            replacement_value_inputs=_value(sparse=True, queue=35.0),
            research_allowed=True,
            research_ticket_usdc=5.0,
        ))
        self.assertEqual(result.lifecycle.action, LifecycleAction.CANCEL)
        self.assertEqual(result.lifecycle.reason, DecisionReason.PRICE_OUTSIDE_INTENT)

    def test_entry_intent_still_freezes_on_incomplete_keep_evidence(self):
        # The conservative prior is reserved for RESEARCH_ENTRY only.  A
        # production ENTRY lane with incomplete keep-value evidence still
        # FREEZES, so the production gate cannot be bypassed by a ticket.
        entry = _intent(
            purpose=QuotePurpose.ENTRY,
            expected_net_ev_lcb_usdc=0.02,
        )
        result = control_maker_order(_state(
            intent=entry,
            working_order=_working(),
            keep_value_inputs=_value(sparse=True),
            replacement_value_inputs=_value(sparse=True, queue=35.0),
            research_allowed=True,
            research_ticket_usdc=5.0,
        ))
        self.assertEqual(result.lifecycle.action, LifecycleAction.FREEZE)
        self.assertEqual(result.lifecycle.reason, DecisionReason.VALUATION_UNAVAILABLE)

    def test_research_entry_bounded_prior_exits_once_real_evidence_arrives(self):
        # Once enough fills accumulate that keep-value evidence becomes
        # complete, the bounded-loss prior steps aside and the real estimate
        # governs the lifecycle.  This is what lets the system graduate from
        # research to production: the prior is a bridge, not a permanent crutch.
        research = _intent(
            purpose=QuotePurpose.RESEARCH_ENTRY,
            expected_net_ev_lcb_usdc=-0.01,
        )
        complete_keep = _value(queue=0.0)
        result = control_maker_order(_state(
            intent=research,
            working_order=_working(),
            keep_value_inputs=complete_keep,
            replacement_value_inputs=_value(sparse=True, queue=35.0),
            research_allowed=True,
            research_ticket_usdc=5.0,
        ))
        self.assertEqual(result.lifecycle.action, LifecycleAction.KEEP)
        self.assertEqual(
            result.lifecycle.keep_value_lcb,
            result.values.keep.net_value_lcb_usdc,
        )
        self.assertNotAlmostEqual(result.lifecycle.keep_value_lcb, -5.0)


if __name__ == "__main__":
    unittest.main()
