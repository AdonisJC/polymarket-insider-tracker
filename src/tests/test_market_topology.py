"""Tests for market topology classification."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from market_topology import MarketTopologyClassifier


class TestMarketTopologyClassifier(unittest.TestCase):
    def test_game_level_esports_is_terminal_jump(self):
        result = MarketTopologyClassifier.classify(
            market="LoL: Team A vs Team B - Game 1 Winner",
            slug="lol-a-b-2026-05-01-game1",
            market_type="esports",
            entry_price=0.55,
        )

        self.assertEqual(result.topology, "terminal_jump")
        self.assertEqual(result.risk_class, "strict")

    def test_bo3_match_is_reversal_capable(self):
        result = MarketTopologyClassifier.classify(
            market="LoL: Team A vs Team B (BO3) - LCK Rounds 1-2",
            slug="lol-a-b-2026-05-01",
            market_type="esports",
            entry_price=0.55,
        )

        self.assertEqual(result.topology, "reversal_capable")
        self.assertEqual(result.risk_class, "recovery")

    def test_spread_is_reversal_capable(self):
        result = MarketTopologyClassifier.classify(
            market="Spread: Celtics (-7.5)",
            slug="nba-phi-bos-2026-05-02-spread-home-7pt5",
            market_type="nba",
            entry_price=0.48,
        )

        self.assertEqual(result.topology, "reversal_capable")
        self.assertEqual(result.risk_class, "recovery")

    def test_unknown_esports_stays_strict_without_sizing_penalty(self):
        result = MarketTopologyClassifier.classify(
            market="LoL: Team A vs Team B",
            slug="lol-a-b-2026-05-01",
            market_type="esports",
            entry_price=0.55,
        )

        self.assertEqual(result.topology, "unknown")
        self.assertEqual(result.risk_class, "strict")
        self.assertEqual(result.cap_multiplier, 1.0)


if __name__ == "__main__":
    unittest.main()
