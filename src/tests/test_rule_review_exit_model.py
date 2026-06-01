"""Tests for the position lifecycle exit model."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from rule_review_analyzer import RuleReviewAnalyzer


class Trend:
    decision = "follow_trend"
    rule_review_decision = "enter_now"


def make_position(market_type="mlb", grace_count=0):
    return {
        "position_id": "p1",
        "entry_price": 0.60,
        "stop_loss_price": 0.48,
        "take_profit_price": 0.78,
        "insider_market_type": market_type,
        "market_title": "Los Angeles Dodgers vs. St. Louis Cardinals",
        "market_slug": "mlb-lad-stl-2026-05-01",
        "soft_stop_grace_count": grace_count,
    }


def make_runner_first_position(market_type="tennis", grace_count=0):
    position = make_position(market_type, grace_count)
    position["market_title"] = "Hamburg European Open: Player A vs Player B"
    position["market_slug"] = "atp-player-a-player-b-2026-05-01"
    position["adaptive_trade"] = {
        "quality_tier": "alpha_core",
        "profit_policy": {
            "mode": "expand_runner",
            "runner_first": True,
            "disable_no_fresh_profit_exit": True,
            "profit_protect_lock_ratio": 0.35,
            "runner_trailing_gap": 0.32,
        },
    }
    return position


class TestRuleReviewExitModel(unittest.TestCase):
    def setUp(self):
        self.review = RuleReviewAnalyzer(data_dir="data")

    def test_strict_market_enters_defense_when_signal_still_confirms(self):
        position = make_position("esports")
        position["market_title"] = "LoL: Team A vs Team B - Game 1 Winner"
        position["market_slug"] = "lol-team-a-team-b-2026-05-01-game1"

        result = self.review.review_open_position(position, 0.47, Trend())

        self.assertEqual(result.action, "hold")
        self.assertIn("defense window", result.reason)

    def test_strict_market_exits_when_soft_stop_loss_is_deep(self):
        position = make_position("esports")
        position["market_title"] = "LoL: Team A vs Team B - Game 1 Winner"
        position["market_slug"] = "lol-team-a-team-b-2026-05-01-game1"

        result = self.review.review_open_position(position, 0.45, Trend())

        self.assertEqual(result.action, "exit_now")
        self.assertIn("strict topology", result.reason)

    def test_bo3_esports_market_gets_recovery_cycle(self):
        position = make_position("esports")
        position["market_title"] = "LoL: Team A vs Team B (BO3) - LCK Rounds 1-2"
        position["market_slug"] = "lol-team-a-team-b-2026-05-01"

        result = self.review.review_open_position(position, 0.47, Trend())

        self.assertEqual(result.action, "hold")
        self.assertIn("defense window", result.reason)

    def test_recovery_market_gets_one_soft_stop_grace_cycle(self):
        result = self.review.review_open_position(make_position("mlb"), 0.47, Trend())

        self.assertEqual(result.action, "hold")
        self.assertIn("defense window", result.reason)
        self.assertEqual(result.state_updates["soft_stop_grace_count"], 1)

    def test_recovery_market_keeps_second_defense_cycle(self):
        result = self.review.review_open_position(make_position("soccer", grace_count=1), 0.47, Trend())

        self.assertEqual(result.action, "hold")
        self.assertIn("defense window", result.reason)

    def test_recovery_market_exits_after_defense_cycles_expire(self):
        result = self.review.review_open_position(make_position("soccer", grace_count=2), 0.47, Trend())

        self.assertEqual(result.action, "exit_now")
        self.assertIn("defense window expired", result.reason)

    def test_hard_stop_always_exits_recovery_market(self):
        result = self.review.review_open_position(make_position("mlb"), 0.32, Trend())

        self.assertEqual(result.action, "exit_now")
        self.assertIn("hard stop", result.reason)

    def test_take_profit_enters_profit_protection_instead_of_full_exit(self):
        result = self.review.review_open_position(make_position("mlb"), 0.79, Trend())

        self.assertEqual(result.action, "protect_profit")
        self.assertIn("profit protection", result.reason)
        self.assertEqual(result.state_updates["lifecycle_state"], "profit_protected")
        self.assertAlmostEqual(result.state_updates["profit_protect_lock_ratio"], 1.0)

    def test_runner_first_take_profit_protects_lightly(self):
        result = self.review.review_open_position(make_runner_first_position(), 0.79, Trend())

        self.assertEqual(result.action, "protect_profit")
        self.assertEqual(result.state_updates["lifecycle_state"], "profit_protected")
        self.assertAlmostEqual(result.state_updates["profit_protect_lock_ratio"], 0.35)
        self.assertIn("runner-first", result.risk_note)

    def test_runner_first_does_not_cash_out_profit_without_fresh_signal(self):
        result = self.review.review_open_position(make_runner_first_position(), 0.72, None)

        self.assertEqual(result.action, "hold")
        self.assertIn("no fresh trend signal", result.reason)
        self.assertIn("runner-first", result.risk_note)

    def test_profit_protected_runner_exits_on_trailing_floor(self):
        position = make_position("mlb")
        position["lifecycle_state"] = "runner"
        position["runner_peak_price"] = 0.90

        result = self.review.review_open_position(position, 0.70, Trend())

        self.assertEqual(result.action, "exit_now")
        self.assertIn("runner trailing", result.reason)

    def test_profit_protected_runner_holds_when_trend_continues(self):
        position = make_position("mlb")
        position["lifecycle_state"] = "runner"
        position["runner_peak_price"] = 0.82

        result = self.review.review_open_position(position, 0.88, Trend())

        self.assertEqual(result.action, "hold")
        self.assertEqual(result.state_updates["runner_peak_price"], 0.88)

    def test_soft_stop_exits_when_signal_no_longer_confirms(self):
        result = self.review.review_open_position(make_position("mlb"), 0.47, None)

        self.assertEqual(result.action, "exit_now")
        self.assertIn("signal no longer confirms", result.reason)


if __name__ == "__main__":
    unittest.main()
