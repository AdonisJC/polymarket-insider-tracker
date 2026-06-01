import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from followability_scorer import FollowabilityConfig, FollowabilityScorer


class TestFollowabilityScorer(unittest.TestCase):
    def scorer(self):
        return FollowabilityScorer(
            FollowabilityConfig(
                active=True,
                min_samples=30,
                min_multiplier=0.45,
                max_multiplier=1.25,
                data_dir="data",
            )
        )

    def test_strong_fresh_broad_signal_is_followable(self):
        signal = {
            "market_type": "mlb",
            "score": 100,
            "distinct_addresses": 14,
            "market_recent_usdc": 75000,
            "latest_hours_ago": 0.02,
            "criteria": {
                "price_insensitive_flow": {"hit": True},
                "shared_funding_or_exit": {"hit": True},
                "new_or_low_history_wallet": {"hit": True},
                "multi_address_coordination": {"hit": True},
            },
        }

        result = self.scorer().score(signal, latest_price=0.42)

        self.assertEqual(result["decision"], "follow")
        self.assertGreaterEqual(result["score"], 75)
        self.assertGreaterEqual(result["budget_multiplier"], 0.95)

    def test_late_high_price_thin_signal_gets_small_budget(self):
        signal = {
            "market_type": "nba",
            "score": 82,
            "distinct_addresses": 3,
            "market_recent_usdc": 15000,
            "latest_hours_ago": 0.4,
            "criteria": {
                "cold_market_burst": {"hit": True},
                "abnormal_position_size": {"hit": True},
            },
        }

        result = self.scorer().score(signal, latest_price=0.82)

        self.assertIn(result["decision"], {"observe", "observe_only"})
        self.assertLessEqual(result["budget_multiplier"], 0.55)


if __name__ == "__main__":
    unittest.main()
