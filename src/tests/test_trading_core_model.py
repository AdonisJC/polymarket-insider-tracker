import math
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from trading_core.model import (
    FeatureLogisticConfig,
    HierarchicalModelConfig,
    MarketAnchoredHierarchicalModel,
    MarketFeatureLogisticModel,
    stable_logit,
    stable_sigmoid,
)
from trading_core.signal_engine import NetEdgeConfig, NetEdgeSignalEngine


class StableProbabilityMathTests(unittest.TestCase):
    def test_sigmoid_handles_extreme_values(self):
        self.assertEqual(stable_sigmoid(1000), 1.0)
        self.assertEqual(stable_sigmoid(-1000), 0.0)

    def test_logit_sigmoid_round_trip(self):
        for probability in (1e-6, 0.1, 0.5, 0.9, 1 - 1e-6):
            self.assertAlmostEqual(stable_sigmoid(stable_logit(probability)), probability, places=10)


class MarketAnchoredModelTests(unittest.TestCase):
    @staticmethod
    def rows(market, count, wins, market_probability=0.5):
        return [
            {"market_key": market, "market_probability": market_probability, "outcome": 1 if i < wins else 0}
            for i in range(count)
        ]

    def test_unseen_market_stays_near_market_anchor(self):
        model = MarketAnchoredHierarchicalModel(HierarchicalModelConfig(global_prior_precision=1000, market_prior_precision=30))
        model.fit([])
        estimate = model.predict(0.63, "unseen")
        self.assertAlmostEqual(estimate.probability, 0.63, places=6)
        self.assertEqual(estimate.market_sample_count, 0)

    def test_small_market_sample_is_shrunk_more_than_large_sample(self):
        config = HierarchicalModelConfig(global_prior_precision=1000, market_prior_precision=15)
        small = MarketAnchoredHierarchicalModel(config)
        small.fit(self.rows("tennis", 5, 5))
        large = MarketAnchoredHierarchicalModel(config)
        large.fit(self.rows("tennis", 100, 100))
        small_estimate = small.predict(0.5, "tennis")
        large_estimate = large.predict(0.5, "tennis")
        self.assertGreater(small_estimate.probability, 0.5)
        self.assertGreater(large_estimate.probability, small_estimate.probability)
        self.assertLess(large_estimate.standard_error, small_estimate.standard_error)

    def test_unresolved_rows_are_skipped_not_converted_to_losses(self):
        model = MarketAnchoredHierarchicalModel()
        summary = model.fit([
            {"market_key": "mlb", "market_probability": 0.5, "outcome": 1},
            {"market_key": "mlb", "market_probability": 0.5, "outcome": None},
        ])
        self.assertEqual(summary.sample_count, 1)
        self.assertEqual(summary.skipped_count, 1)


class MarketFeatureLogisticModelTests(unittest.TestCase):
    @staticmethod
    def feature_rows(repetitions):
        rows = []
        for _ in range(repetitions):
            rows.extend(
                [
                    {"market_key": "tennis", "market_probability": 0.5, "outcome": 1, "features": {"flow": 1}},
                    {"market_key": "tennis", "market_probability": 0.5, "outcome": 1, "features": {"flow": 1}},
                    {"market_key": "tennis", "market_probability": 0.5, "outcome": 0, "features": {"flow": -1}},
                    {"market_key": "tennis", "market_probability": 0.5, "outcome": 0, "features": {"flow": -1}},
                ]
            )
        return rows

    def test_feature_coefficient_has_expected_direction_and_small_sample_shrinks(self):
        config = FeatureLogisticConfig(
            feature_names=("flow",),
            global_prior_precision=100,
            feature_prior_precision=20,
            market_prior_precision=100,
        )
        small = MarketFeatureLogisticModel(config)
        large = MarketFeatureLogisticModel(config)
        small.fit(self.feature_rows(1))
        large.fit(self.feature_rows(30))
        self.assertGreater(small.coefficients["flow"], 0)
        self.assertGreater(large.coefficients["flow"], small.coefficients["flow"])
        positive = large.predict(0.5, "tennis", {"flow": 1})
        negative = large.predict(0.5, "tennis", {"flow": -1})
        self.assertGreater(positive.probability, 0.5)
        self.assertLess(negative.probability, 0.5)

    def test_collinear_features_remain_stable_under_l2_regularization(self):
        model = MarketFeatureLogisticModel(
            FeatureLogisticConfig(feature_names=("flow", "same_flow"), feature_prior_precision=10)
        )
        rows = []
        for row in self.feature_rows(10):
            row = dict(row)
            row["features"] = {"flow": row["features"]["flow"], "same_flow": row["features"]["flow"]}
            rows.append(row)
        summary = model.fit(rows)
        estimate = model.predict(0.5, "tennis", {"flow": 1, "same_flow": 1})
        self.assertTrue(math.isfinite(summary.coefficients["flow"]))
        self.assertTrue(math.isfinite(estimate.standard_error))
        self.assertGreater(estimate.probability, 0.5)


class NetEdgeDecisionTests(unittest.TestCase):
    def test_uncertain_edge_abstains(self):
        engine = NetEdgeSignalEngine()
        decision = engine.evaluate(
            probability=0.57,
            probability_standard_error=0.05,
            executable_price=0.50,
            fee=0.01,
            slippage=0.01,
            size=10,
        )
        self.assertEqual(decision.decision, "ABSTAIN")
        self.assertLessEqual(decision.net_edge_lcb, 0)

    def test_strong_net_cost_edge_trades(self):
        engine = NetEdgeSignalEngine(NetEdgeConfig(minimum_expected_profit=0.2))
        decision = engine.evaluate(
            probability=0.72,
            probability_standard_error=0.02,
            executable_price=0.50,
            fee=0.01,
            slippage=0.01,
            cost_standard_error=0.005,
            size=10,
        )
        self.assertEqual(decision.decision, "TRADE")
        self.assertGreater(decision.net_edge_lcb, 0)
        self.assertGreaterEqual(decision.probability_edge_positive, 0.95)


if __name__ == "__main__":
    unittest.main()
