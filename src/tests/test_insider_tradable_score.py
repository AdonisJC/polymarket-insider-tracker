"""Tests for insider signal tradability ranking."""

import os
import sys
import types
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

data_cache_stub = types.ModuleType("data_cache")


class PolymarketDataCache:
    pass


data_cache_stub.PolymarketDataCache = PolymarketDataCache
sys.modules.setdefault("data_cache", data_cache_stub)

from insider_analyzer import InsiderMoneyAnalyzer


def make_analyzer():
    analyzer = object.__new__(InsiderMoneyAnalyzer)
    analyzer.auto_trade = True
    analyzer.auto_trade_watch_enabled = False
    analyzer.auto_trade_min_score = 80
    analyzer.auto_trade_min_usdc = 1000
    analyzer.auto_trade_max_latest_hours = 2.0
    analyzer.auto_trade_min_remaining_minutes = 30
    analyzer.auto_trade_allow_sell = False
    analyzer.auto_trade_max_entry_price = 0.85
    analyzer.tradable_score_active = True
    analyzer.tradable_min_score = 50.0
    return analyzer


def signal(**overrides):
    base = {
        "tier": "highly_suspicious",
        "score": 100,
        "total_usdc": 5000,
        "latest_hours_ago": 0.05,
        "event_hours_remaining": 12,
        "side": "BUY",
        "outcome": "Yes",
        "distinct_addresses": 5,
        "aux_hits": 4,
        "actions": [{"price": 0.55}],
        "criteria": {
            "event_short_window": {"hit": True},
            "directional_concentration": {"hit": True},
            "new_or_low_history_wallet": {"hit": True},
            "abnormal_position_size": {"hit": True},
            "multi_address_coordination": {"hit": False},
            "shared_funding_or_exit": {"hit": True},
            "price_insensitive_flow": {"hit": True},
            "cold_market_burst": {"hit": False},
        },
        "followability": {"score": 70},
    }
    base.update(overrides)
    return base


class TestInsiderTradableScore(unittest.TestCase):
    def test_shared_price_insensitive_signal_scores_above_noisy_signal(self):
        analyzer = make_analyzer()
        good = signal()
        noisy = signal(
            actions=[{"price": 0.12}],
            distinct_addresses=1,
            aux_hits=2,
            criteria={
                "event_short_window": {"hit": True},
                "directional_concentration": {"hit": True},
                "new_or_low_history_wallet": {"hit": False},
                "abnormal_position_size": {"hit": False},
                "multi_address_coordination": {"hit": False},
                "shared_funding_or_exit": {"hit": False},
                "price_insensitive_flow": {"hit": False},
                "cold_market_burst": {"hit": True},
            },
            followability={"score": 55},
        )

        good_score = analyzer._tradable_insider_score(good)
        noisy_score = analyzer._tradable_insider_score(noisy)

        self.assertGreater(good_score["score"], noisy_score["score"])
        self.assertIn(good_score["decision"], {"tradable", "priority"})
        self.assertEqual(noisy_score["decision"], "observe_only")

    def test_sort_key_prefers_trade_quality_over_raw_size(self):
        analyzer = make_analyzer()
        smaller_better = signal(total_usdc=2000)
        larger_weaker = signal(total_usdc=50000, followability={"score": 52}, actions=[{"price": 0.18}], aux_hits=2)
        smaller_better["tradable_insider"] = analyzer._tradable_insider_score(smaller_better)
        larger_weaker["tradable_insider"] = analyzer._tradable_insider_score(larger_weaker)

        ranked = sorted([larger_weaker, smaller_better], key=analyzer._signal_sort_key, reverse=True)

        self.assertIs(ranked[0], smaller_better)

    def test_auto_trade_block_uses_tradability_without_position_sizing(self):
        analyzer = make_analyzer()
        weak = signal(followability={"score": 35}, actions=[{"price": 0.12}], aux_hits=2)
        weak["tradable_insider"] = analyzer._tradable_insider_score(weak)

        reason = analyzer._auto_trade_block_reason(weak)

        self.assertIn("tradable insider score", reason)


if __name__ == "__main__":
    unittest.main()
