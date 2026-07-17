"""Tests for the pure queue-aware maker order value model."""

from __future__ import annotations

from dataclasses import replace
import math
import unittest

from trading_core.maker_order_value import (
    OrderValueInputs,
    QueueEstimate,
    QueueFlowEvidence,
    compare_keep_and_replace,
    estimate_order_value,
)


def _inputs(**changes) -> OrderValueInputs:
    values = {
        "price": 0.45,
        "remaining_shares": 10.0,
        "queue": QueueEstimate(20.0, 30.0),
        "horizon_seconds": 60.0,
        "gross_edge_per_share": 0.02,
        "markout_mean_per_share": 0.001,
        "markout_stderr_per_share": 0.0002,
        "markout_sample_count": 60,
        "inventory_risk_delta_usdc": 0.01,
        "capital_cost_usdc_per_second": 0.0,
        "flow": QueueFlowEvidence(
            same_price_volume_blocks=(40.0,) * 12,
            block_seconds=60.0,
        ),
    }
    values.update(changes)
    return OrderValueInputs(**values)


class TestQueueAwareOrderValue(unittest.TestCase):
    def test_queue_interval_is_validated_and_midpoint_cannot_overflow(self):
        with self.assertRaises(ValueError):
            QueueEstimate(-1.0, 2.0)
        with self.assertRaises(ValueError):
            QueueEstimate(3.0, 2.0)
        with self.assertRaises(ValueError):
            QueueEstimate(0.0, math.inf)
        queue = QueueEstimate(1e308, 1e308)
        self.assertEqual(queue.midpoint_shares, 1e308)

    def test_sparse_flow_fails_closed_without_discarding_point_diagnostics(self):
        sparse = QueueFlowEvidence(
            same_price_volume_blocks=(100.0, 100.0),
            block_seconds=60.0,
            minimum_blocks=12,
        )
        result = estimate_order_value(_inputs(flow=sparse))
        self.assertGreater(result.expected_fill_shares, 0.0)
        self.assertFalse(result.flow_evidence_complete)
        self.assertFalse(result.evidence_complete)
        self.assertLessEqual(result.net_value_lcb_usdc, 0.0)
        self.assertTrue(any("sparse" in reason for reason in result.reasons))

    def test_explicit_conservative_intensity_completes_sparse_flow_evidence(self):
        flow = QueueFlowEvidence(
            same_price_volume_blocks=(100.0,),
            conservative_same_price_rate_per_second=0.75,
        )
        result = estimate_order_value(_inputs(flow=flow))
        self.assertTrue(result.flow_evidence_complete)
        self.assertTrue(result.evidence_complete)
        self.assertGreater(result.net_value_lcb_usdc, 0.0)

    def test_deep_queue_has_no_touch_fill_and_capital_cost_makes_waiting_negative(self):
        deep = _inputs(
            queue=QueueEstimate(25_000.0, 30_000.0),
            capital_cost_usdc_per_second=0.001,
        )
        result = estimate_order_value(deep)
        self.assertEqual(result.expected_fill_shares, 0.0)
        self.assertEqual(result.expected_fill_probability, 0.0)
        self.assertAlmostEqual(result.expected_outstanding_seconds, 60.0)
        self.assertAlmostEqual(result.net_value_usdc, -0.06)
        self.assertLess(result.net_value_lcb_usdc, 0.0)

    def test_strictly_through_flow_bypasses_a_deep_queue(self):
        through = _inputs(
            queue=QueueEstimate(1_000_000.0, 2_000_000.0),
            flow=QueueFlowEvidence(
                conservative_same_price_rate_per_second=0.0,
                strictly_through_rate_per_second=0.02,
            ),
        )
        result = estimate_order_value(through)
        expected_probability = 1.0 - math.exp(-1.2)
        self.assertAlmostEqual(result.expected_fill_probability, expected_probability)
        self.assertAlmostEqual(result.expected_fill_shares, 10.0 * expected_probability)
        self.assertGreater(result.net_value_lcb_usdc, 0.0)

    def test_adverse_markout_can_turn_positive_gross_edge_negative(self):
        toxic = _inputs(
            gross_edge_per_share=0.01,
            markout_mean_per_share=-0.03,
            markout_stderr_per_share=0.001,
        )
        result = estimate_order_value(toxic)
        self.assertLess(result.net_value_usdc, 0.0)
        self.assertLess(result.net_value_lcb_usdc, 0.0)
        self.assertTrue(any("adverse" in reason for reason in result.reasons))

    def test_toxic_fill_lower_bound_cannot_hide_behind_an_empty_deep_queue(self):
        toxic = _inputs(
            queue=QueueEstimate(1_000_000.0, 2_000_000.0),
            gross_edge_per_share=0.001,
            markout_mean_per_share=-0.03,
            flow=QueueFlowEvidence(
                conservative_same_price_rate_per_second=0.0,
            ),
        )
        result = estimate_order_value(toxic)
        self.assertEqual(result.expected_fill_shares, 0.0)
        self.assertLess(result.net_value_lcb_usdc, -0.20)

    def test_inventory_risk_delta_is_a_caller_supplied_value_component(self):
        neutral = estimate_order_value(_inputs(inventory_risk_delta_usdc=0.0))
        risky = estimate_order_value(_inputs(inventory_risk_delta_usdc=0.20))
        reducing = estimate_order_value(_inputs(inventory_risk_delta_usdc=-0.20))
        self.assertGreater(neutral.net_value_usdc, risky.net_value_usdc)
        self.assertGreater(reducing.net_value_usdc, neutral.net_value_usdc)

    def test_existing_queue_has_value_and_uncertain_replacement_does_not_dominate(self):
        keep = _inputs(queue=QueueEstimate(0.0, 0.0))
        fresh = replace(keep, queue=QueueEstimate(35.0, 35.0))
        comparison = compare_keep_and_replace(keep, fresh, replacement_cost_usdc=0.001)
        self.assertGreater(comparison.queue_position_value_usdc, 0.0)
        self.assertLess(comparison.incremental_value_usdc, 0.0)
        self.assertLess(comparison.incremental_value_lcb_usdc, 0.0)
        self.assertFalse(comparison.replacement_dominates)

    def test_materially_better_candidate_can_dominate_with_complete_evidence(self):
        keep = _inputs(
            queue=QueueEstimate(1_000.0, 1_000.0),
            capital_cost_usdc_per_second=0.001,
        )
        replacement = _inputs(
            queue=QueueEstimate(0.0, 0.0),
            gross_edge_per_share=0.04,
        )
        comparison = compare_keep_and_replace(keep, replacement)
        self.assertTrue(comparison.evidence_complete)
        self.assertGreater(comparison.incremental_value_lcb_usdc, 0.0)
        self.assertTrue(comparison.replacement_dominates)

    def test_replacement_requires_complete_evidence_even_with_positive_point_value(self):
        keep = _inputs(queue=QueueEstimate(1000.0, 1000.0))
        sparse = replace(
            _inputs(queue=QueueEstimate(0.0, 0.0), gross_edge_per_share=0.10),
            flow=QueueFlowEvidence(same_price_volume_blocks=(100.0,)),
        )
        comparison = compare_keep_and_replace(keep, sparse)
        self.assertGreater(comparison.incremental_value_usdc, 0.0)
        self.assertFalse(comparison.evidence_complete)
        self.assertFalse(comparison.replacement_dominates)

    def test_non_finite_and_invalid_numeric_inputs_fail_closed(self):
        invalid_changes = (
            {"price": 1.0},
            {"remaining_shares": 0.0},
            {"horizon_seconds": math.nan},
            {"markout_stderr_per_share": -0.1},
            {"capital_cost_usdc_per_second": -0.1},
        )
        for changes in invalid_changes:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                _inputs(**changes)
        with self.assertRaises(ValueError):
            QueueFlowEvidence(same_price_volume_blocks=(math.inf,))
        with self.assertRaises(ValueError):
            compare_keep_and_replace(_inputs(), _inputs(), replacement_cost_usdc=-0.01)

    def test_extreme_finite_through_rate_is_stable_and_deterministic(self):
        extreme = _inputs(
            queue=QueueEstimate(1e100, 1e100),
            flow=QueueFlowEvidence(
                conservative_same_price_rate_per_second=0.0,
                strictly_through_rate_per_second=1e308,
            ),
        )
        first = estimate_order_value(extreme)
        second = estimate_order_value(extreme)
        self.assertEqual(first, second)
        self.assertEqual(first.expected_fill_probability, 1.0)
        self.assertEqual(first.expected_fill_shares, 10.0)
        self.assertTrue(math.isfinite(first.net_value_lcb_usdc))


if __name__ == "__main__":
    unittest.main()
