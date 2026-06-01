"""Tests for insider-money same-market conflict handling."""

import os
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from insider_analyzer import InsiderMoneyAnalyzer


def make_analyzer():
    isolated_data_dir = tempfile.mkdtemp(prefix="insider-analyzer-risk-")
    os.environ["POLYMARKET_DATA_DIR"] = isolated_data_dir
    analyzer = object.__new__(InsiderMoneyAnalyzer)
    analyzer.data_dir = isolated_data_dir
    class NeutralEdgeAllocationKernel:
        def allocate(self, *_args, **_kwargs):
            return {
                "active": False,
                "position_multiplier": 1.0,
                "position_cap_multiplier": 1.0,
                "block_entry": False,
                "block_reason": "",
                "tier": "neutral",
                "adaptive_trade": {},
            }

    analyzer.edge_allocation_kernel = NeutralEdgeAllocationKernel()
    analyzer.market_conflict_score_gap = 8.0
    analyzer.market_conflict_size_ratio = 1.25
    analyzer.auto_trade = True
    analyzer.auto_trade_watch_enabled = False
    analyzer.auto_trade_min_score = 80
    analyzer.auto_trade_min_usdc = 1000.0
    analyzer.auto_trade_max_latest_hours = 2.0
    analyzer.auto_trade_allow_sell = False
    analyzer.auto_trade_max_entry_price = 0.85
    analyzer.auto_trade_min_remaining_minutes = 30
    analyzer.auto_trade_position_multiplier = 0.25
    analyzer.auto_trade_max_chase = 0.03
    analyzer.auto_trade_stop_loss_pct = 0.12
    analyzer.auto_trade_take_profit_pct = 0.20
    analyzer.reentry_memory_active = True
    analyzer.reentry_memory_lookback_hours = 6.0
    analyzer.reentry_memory_min_new_usdc = 10000.0
    analyzer.reentry_memory_min_new_addresses = 3
    analyzer.reentry_memory_hard_loss_pct = 0.08
    analyzer.reentry_memory_price_recovery_pct = 0.04
    analyzer.market_multipliers = {
        "esports": 1.0,
        "mlb": 1.0,
        "soccer": 0.8,
        "nhl": 0.6,
        "politics_geo": 0.6,
        "nba": 0.35,
        "tennis": 0.35,
        "other": 0.6,
    }
    analyzer.risk_market_types = {"nba", "tennis"}
    analyzer.risk_market_min_score = 100
    analyzer.risk_market_min_usdc = 50000.0
    analyzer.risk_market_min_entry_price = 0.55
    analyzer.low_entry_price_threshold = 0.45
    analyzer.low_entry_size_multiplier = 0.35
    analyzer.low_entry_require_group_usdc = 50000.0
    analyzer.tradable_score_active = True
    analyzer.tradable_min_score = 50.0
    return analyzer


class TestInsiderAnalyzerRisk(unittest.TestCase):
    def test_blocks_non_dominant_same_market_opposite_outcome(self):
        analyzer = make_analyzer()
        yes = {"market_slug": "m1", "outcome": "Yes", "score": 100, "total_usdc": 1000, "latest_hours_ago": 0.2}
        no = {"market_slug": "m1", "outcome": "No", "score": 100, "total_usdc": 950, "latest_hours_ago": 0.2}

        reason = analyzer._market_dominance_block_reason(yes, [yes, no])

        self.assertIn("conflicted", reason)

    def test_allows_clear_market_leader(self):
        analyzer = make_analyzer()
        yes = {"market_slug": "m1", "outcome": "Yes", "score": 100, "total_usdc": 2000, "latest_hours_ago": 0.2}
        no = {"market_slug": "m1", "outcome": "No", "score": 92, "total_usdc": 1000, "latest_hours_ago": 0.2}

        reason = analyzer._market_dominance_block_reason(yes, [yes, no])

        self.assertEqual(reason, "")
        self.assertTrue(yes["market_conflict_review"]["allowed"])

    def test_blocks_weaker_opposite_outcome(self):
        analyzer = make_analyzer()
        yes = {"market_slug": "m1", "outcome": "Yes", "score": 95, "total_usdc": 1200, "latest_hours_ago": 0.2}
        no = {"market_slug": "m1", "outcome": "No", "score": 100, "total_usdc": 2000, "latest_hours_ago": 0.2}

        reason = analyzer._market_dominance_block_reason(yes, [yes, no])

        self.assertIn("favors another outcome", reason)

    def test_duplicate_guard_allows_reversal_for_executor_exit_then_entry(self):
        analyzer = make_analyzer()

        class Executor:
            def get_open_positions(self):
                return [
                    {
                        "market_slug": "m1",
                        "outcome": "No",
                        "direction": "BUY",
                    }
                ]

        reason = analyzer._existing_open_position_reason(
            {"market_slug": "m1", "outcome": "Yes", "direction": "BUY"},
            Executor(),
        )

        self.assertEqual(reason, "")

    def test_duplicate_guard_still_blocks_same_outcome_duplicate(self):
        analyzer = make_analyzer()

        class Executor:
            def get_open_positions(self):
                return [
                    {
                        "market_slug": "m1",
                        "outcome": "Yes",
                        "direction": "BUY",
                    }
                ]

        reason = analyzer._existing_open_position_reason(
            {"market_slug": "m1", "outcome": "Yes", "direction": "BUY"},
            Executor(),
        )

        self.assertIn("already tracks", reason)

    def test_risk_market_is_sized_by_decision_engine_not_blocked_here(self):
        analyzer = make_analyzer()
        signal = {
            "tier": "highly_suspicious",
            "score": 100,
            "total_usdc": 25000,
            "latest_hours_ago": 0.1,
            "side": "BUY",
            "market_slug": "nba-bos-phi-2026-04-26",
            "market": "Celtics vs. 76ers",
            "market_type": "nba",
            "actions": [{"price": 0.7}],
        }

        reason = analyzer._auto_trade_block_reason(signal)

        self.assertEqual(reason, "")

    def test_profit_market_uses_followability_budget(self):
        analyzer = make_analyzer()
        signal = {
            "id": "lol-test::A::BUY",
            "tier": "highly_suspicious",
            "score": 100,
            "core_hits": 2,
            "aux_hits": 4,
            "total_usdc": 20000,
            "market_recent_usdc": 40000,
            "latest_hours_ago": 0.1,
            "action_count": 4,
            "distinct_addresses": 4,
            "market_slug": "lol-test-2026-04-26",
            "market": "LoL: Test Match",
            "outcome": "Team A",
            "side": "BUY",
            "addresses": [{"address": "0xabc"}],
            "actions": [{"address": "0xabc", "price": 0.7, "usdc_size": 20000}],
            "criteria": {
                "event_short_window": {"hit": True},
                "directional_concentration": {"hit": True},
                "multi_address_coordination": {"hit": True},
            },
        }

        trade = analyzer._trade_signal(signal)

        self.assertEqual(trade["insider_market_type"], "esports")
        self.assertGreater(trade["position_multiplier"], 0.10)
        self.assertLess(trade["position_multiplier"], 0.25)
        self.assertGreater(trade["position_cap_usdc"], 300)
        self.assertLessEqual(trade["position_cap_usdc"], 550)
        self.assertEqual(trade["market_structure"]["tier"], "low")
        self.assertIn("followability", trade["insider_position_sizing"])
        self.assertIn("multi_address_coordination", trade["insider_criteria_hits"])

    def test_nba_multiplier_reduces_size_without_blocking_when_confirmed(self):
        analyzer = make_analyzer()
        signal = {
            "id": "nba-test::A::BUY",
            "tier": "highly_suspicious",
            "score": 100,
            "core_hits": 2,
            "aux_hits": 4,
            "total_usdc": 80000,
            "market_recent_usdc": 120000,
            "latest_hours_ago": 0.1,
            "action_count": 4,
            "distinct_addresses": 4,
            "market_slug": "nba-bos-phi-2026-04-26",
            "market": "Celtics vs. 76ers",
            "outcome": "Celtics",
            "side": "BUY",
            "addresses": [{"address": "0xabc"}],
            "actions": [{"address": "0xabc", "price": 0.7, "usdc_size": 80000}],
            "criteria": {},
        }

        self.assertEqual(analyzer._auto_trade_block_reason(signal), "")
        trade = analyzer._trade_signal(signal)

        self.assertEqual(trade["insider_market_type"], "nba")
        self.assertGreater(trade["position_multiplier"], 0.13)
        self.assertLess(trade["position_multiplier"], 0.20)
        self.assertEqual(trade["insider_position_sizing"]["market_multiplier"], 0.35)
        self.assertIn("followability", trade["insider_position_sizing"])

    def test_esports_single_game_high_price_caps_exposure_without_blocking_alpha(self):
        analyzer = make_analyzer()
        signal = {
            "id": "lol-game2::A::BUY",
            "tier": "highly_suspicious",
            "score": 100,
            "core_hits": 2,
            "aux_hits": 5,
            "total_usdc": 75844,
            "market_recent_usdc": 90000,
            "latest_hours_ago": 0.1,
            "action_count": 12,
            "distinct_addresses": 12,
            "market_slug": "lol-dplus-kia-vs-nongshim-game-2-winner",
            "market": "LoL: Dplus KIA Challengers vs Nongshim Esports Academy - Game 2 Winner",
            "outcome": "Nongshim Esports Academy",
            "side": "BUY",
            "addresses": [{"address": "0xabc"}],
            "actions": [{"address": "0xabc", "price": 0.795, "usdc_size": 75844, "timestamp": 1770000000}],
            "criteria": {
                "event_short_window": {"hit": True},
                "directional_concentration": {"hit": True},
                "new_or_low_history_wallet": {"hit": True},
                "abnormal_position_size": {"hit": True},
                "shared_funding_or_exit": {"hit": True},
                "price_insensitive_flow": {"hit": True},
                "cold_market_burst": {"hit": True},
            },
        }

        trade = analyzer._trade_signal(signal)

        self.assertTrue(trade["trade_decision"]["allow_entry"])
        self.assertEqual(trade["market_structure"]["tier"], "extreme")
        self.assertGreater(trade["position_cap_usdc"], 250)
        self.assertLessEqual(trade["position_cap_usdc"], 300)

    def test_reentry_memory_blocks_recent_failed_signal_without_material_new_flow(self):
        analyzer = make_analyzer()
        closed_ts = int(time.time()) - 600
        signal = {
            "market_slug": "mlb-test",
            "outcome": "Atlanta Braves",
            "side": "BUY",
            "actions": [
                {"address": "0x1", "timestamp": closed_ts + 60, "price": 0.38, "usdc_size": 1000},
                {"address": "0x2", "timestamp": closed_ts - 60, "price": 0.64, "usdc_size": 50000},
            ],
        }

        class Executor:
            trade_state = {
                "closed_positions": [
                    {
                        "position_id": "p1",
                        "status": "closed",
                        "market_slug": "mlb-test",
                        "outcome": "Atlanta Braves",
                        "direction": "BUY",
                        "closed_at": closed_ts,
                        "exit_price": 0.38,
                        "realized_pnl_pct": -0.41,
                        "realized_pnl_usdc": -7.28,
                        "exit_reason": "system hard stop hit",
                    }
                ]
            }

        reason = analyzer._recent_failed_reentry_reason(signal, Executor())

        self.assertIn("recently closed at a loss", reason)
        self.assertFalse(signal["reentry_memory"]["fresh_confirmation"]["material"])

    def test_reentry_memory_blocks_recent_stop_until_price_recovers(self):
        analyzer = make_analyzer()
        closed_ts = int(time.time()) - 600
        signal = {
            "market_slug": "mlb-test",
            "outcome": "Atlanta Braves",
            "side": "BUY",
            "actions": [
                {"address": "0x1", "timestamp": closed_ts + 60, "price": 0.39, "usdc_size": 6000},
                {"address": "0x2", "timestamp": closed_ts + 70, "price": 0.39, "usdc_size": 6000},
                {"address": "0x3", "timestamp": closed_ts + 80, "price": 0.39, "usdc_size": 6000},
            ],
        }

        class Executor:
            trade_state = {
                "closed_positions": [
                    {
                        "position_id": "p1",
                        "status": "closed",
                        "market_slug": "mlb-test",
                        "outcome": "Atlanta Braves",
                        "direction": "BUY",
                        "closed_at": closed_ts,
                        "exit_price": 0.38,
                        "realized_pnl_pct": -0.41,
                        "realized_pnl_usdc": -7.28,
                        "exit_reason": "system hard stop hit",
                    }
                ]
            }

        reason = analyzer._recent_failed_reentry_reason(signal, Executor())

        self.assertIn("has not recovered", reason)
        self.assertTrue(signal["reentry_memory"]["fresh_confirmation"]["material"])

    def test_reentry_memory_allows_material_reconfirmation_after_small_loss(self):
        analyzer = make_analyzer()
        closed_ts = int(time.time()) - 600
        signal = {
            "market_slug": "mlb-test",
            "outcome": "Atlanta Braves",
            "side": "BUY",
            "actions": [
                {"address": "0x1", "timestamp": closed_ts + 60, "price": 0.65, "usdc_size": 6000},
                {"address": "0x2", "timestamp": closed_ts + 70, "price": 0.65, "usdc_size": 6000},
                {"address": "0x3", "timestamp": closed_ts + 80, "price": 0.65, "usdc_size": 6000},
            ],
        }

        class Executor:
            trade_state = {
                "closed_positions": [
                    {
                        "position_id": "p1",
                        "status": "closed",
                        "market_slug": "mlb-test",
                        "outcome": "Atlanta Braves",
                        "direction": "BUY",
                        "closed_at": closed_ts,
                        "exit_price": 0.64,
                        "realized_pnl_pct": -0.0078,
                        "realized_pnl_usdc": -0.15,
                        "exit_reason": "current trend review no longer supports the position",
                    }
                ]
            }

        reason = analyzer._recent_failed_reentry_reason(signal, Executor())

        self.assertEqual(reason, "")
        self.assertTrue(signal["reentry_memory"]["allowed"])


if __name__ == "__main__":
    unittest.main()
