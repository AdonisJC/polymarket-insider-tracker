"""Tests for TrendAnalyzer signal leg extraction."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))

from trend_analyzer import TrendAnalyzer


def make_action(hours_ago, direction, outcome="Yes", address="0xabc", market_slug="m1"):
    return {
        "hours_ago": hours_ago,
        "direction": direction,
        "side": direction,
        "outcome": outcome,
        "address": address,
        "market_slug": market_slug,
        "market": market_slug,
        "usdc_size": 1000,
        "price": 0.5,
    }


class TestTrendAnalyzerSignalLegs(unittest.TestCase):
    def setUp(self):
        self.analyzer = TrendAnalyzer(data_dir="data")

    def test_latest_sell_leg_invalidates_older_buy_leg(self):
        self.analyzer.flat_actions = [
            make_action(3.0, "BUY"),
            make_action(2.0, "BUY"),
            make_action(1.0, "SELL"),
        ]
        self.analyzer._build_address_history()

        latest = self.analyzer._extract_latest_directional_actions()

        self.assertEqual(len(latest), 1)
        self.assertEqual(latest[0]["direction"], "SELL")
        self.assertEqual(latest[0]["hours_ago"], 1.0)

    def test_rebuy_after_sell_keeps_only_new_buy_leg(self):
        self.analyzer.flat_actions = [
            make_action(4.0, "BUY"),
            make_action(3.0, "SELL"),
            make_action(2.0, "BUY"),
            make_action(1.0, "BUY"),
        ]
        self.analyzer._build_address_history()

        latest = self.analyzer._extract_latest_directional_actions()

        self.assertEqual(len(latest), 2)
        self.assertTrue(all(item["direction"] == "BUY" for item in latest))
        self.assertEqual([item["hours_ago"] for item in latest], [1.0, 2.0])

    def test_outcome_flip_invalidates_older_leg(self):
        self.analyzer.flat_actions = [
            make_action(3.0, "BUY", outcome="Yes"),
            make_action(2.0, "BUY", outcome="No"),
            make_action(1.0, "BUY", outcome="No"),
        ]
        self.analyzer._build_address_history()

        latest = self.analyzer._extract_latest_directional_actions()

        self.assertEqual(len(latest), 2)
        self.assertTrue(all(item["outcome"] == "No" for item in latest))
        self.assertEqual([item["hours_ago"] for item in latest], [1.0, 2.0])


if __name__ == "__main__":
    unittest.main()
