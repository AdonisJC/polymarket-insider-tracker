"""Tests for SmartMoneyScorer - the address quality/confidence scoring model."""

import sys
import os
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))

from scorer import SmartMoneyScorer, AddressStats


def make_stats(
    address="0xtest",
    total_trades=100,
    winning_trades=60,
    settled_trades=50,
    total_invested=10000.0,
    total_returned=12000.0,
    min_trade_size=10.0,
    monthly_pnl=None,
    closed_pnls=None,
    active_months=3,
    unique_markets=15,
    largest_market_share=0.3,
    data_completeness=0.8,
):
    if monthly_pnl is None:
        monthly_pnl = {"2025-01": 500, "2025-02": 300, "2025-03": -100}
    if closed_pnls is None:
        closed_pnls = [100, -50, 200, -30, 150]
    return AddressStats(
        address=address,
        total_trades=total_trades,
        winning_trades=winning_trades,
        settled_trades=settled_trades,
        total_invested=total_invested,
        total_returned=total_returned,
        min_trade_size=min_trade_size,
        monthly_pnl=monthly_pnl,
        closed_pnls=closed_pnls,
        active_months=active_months,
        unique_markets=unique_markets,
        largest_market_share=largest_market_share,
        data_completeness=data_completeness,
    )


class TestAddressStats(unittest.TestCase):
    def test_win_rate_calculation(self):
        stats = make_stats(total_trades=100, winning_trades=30, settled_trades=50)
        self.assertAlmostEqual(stats.win_rate, 30 / 50, places=4)

    def test_pnl_rate_calculation(self):
        stats = make_stats(total_invested=10000, total_returned=12000)
        self.assertAlmostEqual(stats.pnl_rate, 0.20, places=4)

    def test_total_pnl(self):
        stats = make_stats(total_invested=10000, total_returned=12000)
        self.assertEqual(stats.total_pnl, 2000.0)

    def test_concentration_control(self):
        stats = make_stats(largest_market_share=0.3)
        self.assertAlmostEqual(stats.concentration_control, 0.7, places=4)

    def test_concentration_control_full_concentration(self):
        stats = make_stats(largest_market_share=1.0)
        self.assertAlmostEqual(stats.concentration_control, 0.0, places=4)


class TestSmartMoneyScorer(unittest.TestCase):
    def test_scoring_profitable_address(self):
        """Profitable address with good metrics should pass and get decent score."""
        stats = make_stats(
            total_trades=100,
            winning_trades=70,
            settled_trades=60,
            total_invested=10000,
            total_returned=15000,
            data_completeness=0.8,
            monthly_pnl={"2025-01": 500, "2025-02": 300, "2025-03": 200},
        )
        scorer = SmartMoneyScorer([stats])
        result = scorer.score(stats)

        self.assertTrue(result["passed"])
        self.assertGreater(result["total"], 0)
        self.assertGreater(result["quality_score"], 0)
        self.assertGreater(result["confidence_score"], 0)
        self.assertEqual(result["scoring_mode"], "simplified")
        self.assertIn("pnl_rate", result)
        self.assertIn("win_rate", result)
        self.assertIn("sample_size", result)
        self.assertIn("decay_factor", result)
        self.assertIn("randomness_p_value", result)

    def test_unprofitable_address_gets_low_score(self):
        """Losing address should get lower score."""
        stats_good = make_stats(
            address="0xgood",
            total_trades=100, winning_trades=70, settled_trades=60,
            total_invested=10000, total_returned=15000,
            data_completeness=0.8,
            monthly_pnl={"2025-01": 500, "2025-02": 300, "2025-03": 200},
        )
        stats_bad = make_stats(
            address="0xbad",
            total_trades=100, winning_trades=30, settled_trades=60,
            total_invested=10000, total_returned=5000,
            data_completeness=0.8,
            monthly_pnl={"2025-01": -200, "2025-02": -300, "2025-03": -100},
        )
        scorer = SmartMoneyScorer([stats_good, stats_bad])
        result_good = scorer.score(stats_good)
        result_bad = scorer.score(stats_bad)

        self.assertGreater(result_good["total"], result_bad["total"])

    def test_below_minimum_trades_fails(self):
        """Address with too few trades should not pass."""
        stats = make_stats(
            total_trades=10,
            settled_trades=5,
            data_completeness=0.8,
        )
        scorer = SmartMoneyScorer([stats])
        result = scorer.score(stats)

        self.assertFalse(result["passed"])

    def test_low_data_completeness_fails(self):
        """Address with incomplete data should not pass."""
        stats = make_stats(
            total_trades=100,
            settled_trades=60,
            data_completeness=0.1,
        )
        scorer = SmartMoneyScorer([stats])
        result = scorer.score(stats)

        self.assertFalse(result["passed"])

    def test_tier_assignment(self):
        """Score should be assigned a tier."""
        stats = make_stats(
            total_trades=200, winning_trades=150, settled_trades=120,
            total_invested=50000, total_returned=80000,
            data_completeness=0.9,
            monthly_pnl={f"2025-{m:02d}": 500 for m in range(1, 7)},
            active_months=6,
            unique_markets=30,
            largest_market_share=0.1,
        )
        scorer = SmartMoneyScorer([stats])
        result = scorer.score(stats)

        self.assertIn(result["tier"], ["Tier1", "Tier2", "Tier3"])

    def test_rank_all_returns_sorted_results(self):
        """rank_all should return addresses sorted by total_score descending."""
        stats_a = make_stats(
            address="0xaa",
            total_trades=200, winning_trades=150, settled_trades=120,
            total_invested=50000, total_returned=80000,
            data_completeness=0.9,
            monthly_pnl={f"2025-{m:02d}": 500 for m in range(1, 7)},
            active_months=6, unique_markets=30, largest_market_share=0.1,
        )
        stats_b = make_stats(
            address="0xbb",
            total_trades=100, winning_trades=55, settled_trades=50,
            total_invested=10000, total_returned=11000,
            data_completeness=0.7,
            monthly_pnl={"2025-01": 100, "2025-02": -50, "2025-03": 80},
            active_months=3, unique_markets=10, largest_market_share=0.4,
        )
        scorer = SmartMoneyScorer([stats_a, stats_b])
        ranked = scorer.rank_all(top_n=10)

        self.assertGreater(len(ranked), 0)
        for i in range(len(ranked) - 1):
            self.assertGreaterEqual(ranked[i]["total_score"], ranked[i + 1]["total_score"])

    def test_rank_all_assigns_ranks(self):
        """Each ranked result should have a rank field."""
        stats = make_stats(
            total_trades=200, winning_trades=150, settled_trades=120,
            total_invested=50000, total_returned=80000,
            data_completeness=0.9,
            monthly_pnl={f"2025-{m:02d}": 500 for m in range(1, 7)},
            active_months=6, unique_markets=30, largest_market_share=0.1,
        )
        scorer = SmartMoneyScorer([stats])
        ranked = scorer.rank_all(top_n=10)

        for item in ranked:
            self.assertIn("rank", item)
            self.assertIsInstance(item["rank"], int)


class TestScorerBenchmarks(unittest.TestCase):
    def test_benchmarks_calculated_from_filtered_pool(self):
        """Benchmarks should only include addresses that pass threshold."""
        stats = [
            make_stats(address=f"0x{i:04x}", total_trades=50 + i * 10,
                       winning_trades=30 + i * 5, settled_trades=25 + i * 5,
                       data_completeness=0.5 + i * 0.05)
            for i in range(10)
        ]
        scorer = SmartMoneyScorer(stats)

        self.assertIn("pnl_rate", scorer.benchmarks)
        self.assertIn("win_rate", scorer.benchmarks)
        self.assertTrue(len(scorer.benchmarks["pnl_rate"]) > 0)


if __name__ == "__main__":
    unittest.main()
