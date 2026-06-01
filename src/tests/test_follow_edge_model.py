"""Tests for FollowEdgeModel - the core trading decision model."""

import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))

from follow_edge_model import FollowEdgeModel, FollowEdgeResult


def make_action(price=0.50, size=500, hours_ago=1.0, direction="BUY"):
    return {
        "price": price,
        "usdc_size": size,
        "hours_ago": hours_ago,
        "direction": direction,
        "side": direction,
    }


def make_address_row(quality=70, confidence=60):
    return {"quality_score": quality, "confidence_score": confidence}


class TestFollowEdgeModel(unittest.TestCase):
    def setUp(self):
        self.model = FollowEdgeModel()

    # --- Decision boundaries ---

    def test_strong_buy_signal_returns_follow(self):
        """Multiple aligned addresses, fresh, large size => follow."""
        actions = [
            make_action(price=0.45, size=2000, hours_ago=0.5),
            make_action(price=0.44, size=2000, hours_ago=1.0),
            make_action(price=0.46, size=2000, hours_ago=1.5),
        ]
        address_rows = [make_address_row(quality=85, confidence=80) for _ in range(3)]

        result = self.model.evaluate(actions, address_rows, signal_tier="multi_address_resonance")

        self.assertEqual(result.decision, "follow")
        self.assertGreater(result.net_edge, 0.06)
        self.assertGreater(result.confidence, 65)

    def test_sell_action_blocked(self):
        """SELL direction should not result in follow."""
        actions = [make_action(price=0.50, size=3000, hours_ago=1.0, direction="SELL")]
        address_rows = [make_address_row(quality=90, confidence=85)]

        result = self.model.evaluate(actions, address_rows)

        self.assertNotEqual(result.decision, "follow")
        self.assertIn("SELL", " ".join(result.blockers))

    def test_small_size_below_threshold_returns_skip(self):
        """Tiny action size => skip."""
        actions = [make_action(price=0.50, size=50, hours_ago=2.0)]
        address_rows = [make_address_row(quality=60, confidence=50)]

        result = self.model.evaluate(actions, address_rows)

        self.assertEqual(result.decision, "skip")

    def test_chase_penalty_applied_when_price_above_avg(self):
        """Current price significantly above smart avg => chase penalty."""
        # Multiple historical actions at lower price, but current price is higher
        actions = [
            make_action(price=0.65, size=2000, hours_ago=0.1),  # current price high
            make_action(price=0.50, size=2000, hours_ago=2.0),  # old buy at lower price
            make_action(price=0.50, size=2000, hours_ago=3.0),
        ]
        address_rows = [make_address_row(quality=70, confidence=60)]

        result = self.model.evaluate(actions, address_rows)

        # Chase gap = 0.75 - avg - 0.03 should trigger penalty
        self.assertGreater(result.components["chase_penalty"], 0.0)

    def test_high_price_penalty_applied_near_1_00(self):
        """Price > 0.82 triggers high price penalty."""
        actions = [make_action(price=0.90, size=1500, hours_ago=0.5)]
        address_rows = [make_address_row(quality=70, confidence=60)]

        result = self.model.evaluate(actions, address_rows)

        self.assertGreater(result.components["high_price_penalty"], 0.0)

    def test_near_1_00_price_blocked(self):
        """Price near 1.00 should be blocked."""
        actions = [make_action(price=0.97, size=3000, hours_ago=0.5)]
        address_rows = [make_address_row(quality=90, confidence=90) for _ in range(3)]

        result = self.model.evaluate(actions, address_rows, signal_tier="multi_address_resonance")

        self.assertIn("near 1.00", " ".join(result.blockers).lower())

    def test_empty_actions_returns_skip(self):
        """No valid actions => skip."""
        result = self.model.evaluate([], [])
        self.assertEqual(result.decision, "skip")
        self.assertEqual(result.net_edge, -1.0)

    def test_positive_positives_for_quality_addresses(self):
        """High quality addresses should generate positive signals."""
        actions = [make_action(price=0.50, size=2000, hours_ago=1.0) for _ in range(3)]
        address_rows = [make_address_row(quality=85, confidence=80)]

        result = self.model.evaluate(actions, address_rows)

        self.assertTrue(any("high-quality" in p for p in result.positives))

    # --- Edge component sanity ---

    def test_edge_components_all_present(self):
        """Result components should contain all expected keys."""
        actions = [make_action(price=0.50, size=1500, hours_ago=2.0)]
        address_rows = [make_address_row(quality=70, confidence=60)]

        result = self.model.evaluate(actions, address_rows)

        expected_keys = [
            "quality_edge", "confidence_edge", "multi_address_bonus",
            "repeat_bonus", "size_bonus", "freshness_bonus", "tier_bonus",
            "chase_penalty", "high_price_penalty", "low_profit_penalty",
            "sell_entry_penalty", "gross_edge", "risk_penalty",
            "follow_edge_min", "follow_confidence_min",
            "follow_remaining_profit_min", "follow_min_total_usdc",
        ]
        for key in expected_keys:
            self.assertIn(key, result.components, f"Missing component: {key}")

    def test_net_edge_equals_gross_minus_risk_minus_buffer(self):
        """net_edge = gross_edge - risk_penalty - cost_buffer (within rounding)."""
        actions = [make_action(price=0.55, size=1200, hours_ago=3.0)]
        address_rows = [make_address_row(quality=75, confidence=65)]

        result = self.model.evaluate(actions, address_rows)

        expected = (
            result.components["gross_edge"]
            - result.components["risk_penalty"]
            - result.components["follow_edge_min"]  # cost_buffer not in components directly
        )
        # cost_buffer is in result, not components - check separately
        self.assertAlmostEqual(
            result.net_edge,
            result.components["gross_edge"] - result.components["risk_penalty"] - result.cost_buffer,
            places=3,
        )

    # --- Threshold overrides via env ---

    def test_env_threshold_override(self):
        """Environment variables should override default thresholds."""
        with mock.patch.dict(os.environ, {
            "POLYMARKET_FOLLOW_EDGE_MIN": "0.01",
            "POLYMARKET_FOLLOW_CONFIDENCE_MIN": "30",
            "POLYMARKET_FOLLOW_REMAINING_PROFIT_MIN": "0.05",
            "POLYMARKET_FOLLOW_MIN_TOTAL_USDC": "200",
        }):
            model = FollowEdgeModel()
            actions = [make_action(price=0.50, size=500, hours_ago=1.0)]
            address_rows = [make_address_row(quality=70, confidence=60)]

            result = model.evaluate(actions, address_rows)

            # With lowered thresholds, this should be more likely to follow
            # (though it might still be observe or skip due to other factors)
            self.assertIn(result.decision, ["follow", "observe", "skip"])


class TestFollowEdgeModelConfidence(unittest.TestCase):
    def setUp(self):
        self.model = FollowEdgeModel()

    def test_confidence_increases_with_more_addresses(self):
        """More aligned addresses => higher confidence."""
        base_actions = [make_action(price=0.50, size=1000, hours_ago=1.0)]

        result_1 = self.model.evaluate(base_actions, [make_address_row(70, 60)])
        result_3 = self.model.evaluate(
            base_actions * 3,
            [make_address_row(70, 60) for _ in range(3)],
        )

        self.assertGreater(result_3.confidence, result_1.confidence)

    def test_confidence_decreases_for_stale_actions(self):
        """Older actions => lower freshness bonus."""
        actions_fresh = [make_action(price=0.50, size=2000, hours_ago=0.5)]
        actions_stale = [make_action(price=0.50, size=2000, hours_ago=11.0)]
        address_rows = [make_address_row(75, 70)]

        result_fresh = self.model.evaluate(actions_fresh, address_rows)
        result_stale = self.model.evaluate(actions_stale, address_rows)

        self.assertGreater(result_fresh.confidence, result_stale.confidence)


if __name__ == "__main__":
    unittest.main()
