"""Tests for production-safe trade decision shadow sizing."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from trade_decision_engine import DecisionConfig, PriceGeometrySizer, TradeDecisionEngine


class TestTradeDecisionEngine(unittest.TestCase):
    def test_price_geometry_keeps_core_range_full_size(self):
        geometry = PriceGeometrySizer().score(0.55)

        self.assertEqual(geometry["bucket"], "0.45-0.65")
        self.assertEqual(geometry["multiplier"], 1.0)

    def test_shadow_price_geometry_does_not_change_production_cap_by_default(self):
        engine = TradeDecisionEngine(
            DecisionConfig(
                max_single_trade=1000,
                price_geometry_shadow=True,
                price_geometry_active=False,
                feedback_shadow=False,
                feedback_active=False,
                followability_active=False,
            )
        )
        signal = {
            "market": "Will test happen?",
            "market_slug": "test-market",
            "market_type": "other",
            "outcome": "Yes",
            "side": "BUY",
            "score": 100,
            "total_usdc": 10000,
            "distinct_addresses": 4,
            "aux_hits": 4,
            "actions": [{"timestamp": 1770000000}],
        }

        decision = engine.decide_insider_entry(
            signal,
            latest_price=0.80,
            base_multiplier=0.25,
            market_multiplier=1.0,
            low_entry_multiplier=1.0,
            open_positions=[],
        )

        self.assertEqual(decision["position_cap_usdc"], 1000)
        self.assertEqual(decision["shadow"]["position_cap_usdc"], 650)
        self.assertLess(decision["shadow"]["position_multiplier"], decision["position_multiplier"])

    def test_active_price_geometry_can_reduce_production_cap_when_enabled(self):
        engine = TradeDecisionEngine(
            DecisionConfig(
                max_single_trade=1000,
                price_geometry_shadow=True,
                price_geometry_active=True,
                feedback_shadow=False,
                feedback_active=False,
                followability_active=False,
            )
        )
        signal = {
            "market": "Will test happen?",
            "market_slug": "test-market",
            "market_type": "other",
            "outcome": "Yes",
            "side": "BUY",
            "score": 100,
            "total_usdc": 10000,
            "distinct_addresses": 4,
            "aux_hits": 4,
            "actions": [{"timestamp": 1770000000}],
        }

        decision = engine.decide_insider_entry(
            signal,
            latest_price=0.80,
            base_multiplier=0.25,
            market_multiplier=1.0,
            low_entry_multiplier=1.0,
            open_positions=[],
        )

        self.assertEqual(decision["position_cap_usdc"], 650)
        self.assertTrue(decision["shadow"]["price_geometry_active"])

    def test_followability_active_drives_production_sizing(self):
        engine = TradeDecisionEngine(
            DecisionConfig(
                max_single_trade=1000,
                price_geometry_shadow=False,
                price_geometry_active=False,
                feedback_shadow=False,
                feedback_active=False,
                followability_active=True,
            )
        )
        signal = {
            "market": "Will test happen?",
            "market_slug": "test-market",
            "market_type": "other",
            "outcome": "Yes",
            "side": "BUY",
            "score": 100,
            "total_usdc": 60000,
            "market_recent_usdc": 60000,
            "distinct_addresses": 12,
            "aux_hits": 4,
            "latest_hours_ago": 0.03,
            "criteria": {
                "price_insensitive_flow": {"hit": True},
                "shared_funding_or_exit": {"hit": True},
                "new_or_low_history_wallet": {"hit": True},
                "multi_address_coordination": {"hit": True},
            },
            "actions": [{"timestamp": 1770000000}],
        }

        decision = engine.decide_insider_entry(
            signal,
            latest_price=0.42,
            base_multiplier=0.25,
            market_multiplier=0.35,
            low_entry_multiplier=0.35,
            open_positions=[],
        )

        self.assertGreaterEqual(decision["followability"]["score"], 75)
        self.assertEqual(decision["followability"]["decision"], "follow")
        self.assertGreater(decision["position_multiplier"], 0.20)

    def test_recovery_topology_caps_tail_loss_without_blocking_entry(self):
        engine = TradeDecisionEngine(
            DecisionConfig(
                max_single_trade=1000,
                price_geometry_shadow=False,
                price_geometry_active=False,
                feedback_shadow=False,
                feedback_active=False,
                followability_active=False,
                topology_loss_budget_active=True,
                topology_loss_budget_pct=0.50,
            )
        )
        signal = {
            "market": "Arizona Diamondbacks vs. Chicago Cubs",
            "market_slug": "mlb-ari-chc-2026-05-03",
            "market_type": "mlb",
            "outcome": "Arizona Diamondbacks",
            "side": "BUY",
            "score": 100,
            "total_usdc": 100000,
            "distinct_addresses": 12,
            "aux_hits": 5,
            "actions": [{"timestamp": 1770000000}],
        }

        decision = engine.decide_insider_entry(
            signal,
            latest_price=0.355,
            base_multiplier=0.25,
            market_multiplier=1.0,
            low_entry_multiplier=1.0,
            open_positions=[],
        )

        self.assertTrue(decision["allow_entry"])
        self.assertEqual(decision["market_structure"]["topology"]["risk_class"], "recovery")
        self.assertAlmostEqual(decision["loss_budget"]["estimated_adverse_loss_pct"], 0.75)
        self.assertEqual(decision["position_cap_usdc"], 666.67)

    def test_terminal_jump_convex_alpha_keeps_existing_structure_cap(self):
        engine = TradeDecisionEngine(
            DecisionConfig(
                max_single_trade=1000,
                price_geometry_shadow=False,
                price_geometry_active=False,
                feedback_shadow=False,
                feedback_active=False,
                followability_active=False,
                topology_loss_budget_active=True,
            )
        )
        signal = {
            "market": "Counter-Strike: Natus Vincere vs Vitality - Map 2 Winner",
            "market_slug": "cs-navi-vitality-2026-05-03-map-2-winner",
            "market_type": "esports",
            "outcome": "Vitality",
            "side": "BUY",
            "score": 100,
            "total_usdc": 100000,
            "distinct_addresses": 12,
            "aux_hits": 5,
            "actions": [{"timestamp": 1770000000}],
        }

        decision = engine.decide_insider_entry(
            signal,
            latest_price=0.235,
            base_multiplier=0.25,
            market_multiplier=1.0,
            low_entry_multiplier=1.0,
            open_positions=[],
        )

        self.assertEqual(decision["market_structure"]["topology"]["topology"], "terminal_jump")
        self.assertFalse(decision["loss_budget"]["applies"])
        self.assertEqual(decision["position_cap_usdc"], 700)


if __name__ == "__main__":
    unittest.main()
