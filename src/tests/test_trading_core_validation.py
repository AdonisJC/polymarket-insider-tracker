import math
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from trading_core.validation import (
    AdmissionThresholds,
    brier_score,
    build_admission_report,
    cluster_bootstrap,
    log_loss,
    partition_violations,
    point_in_time_violations,
    profit_factor,
)


class PointInTimeValidationTests(unittest.TestCase):
    def test_detects_late_feature(self):
        violations = point_in_time_violations([
            {"event_time": 1, "available_at": 3, "ingested_at": 3, "decision_at": 2},
        ])
        self.assertEqual(
            [violation.code for violation in violations],
            ["AVAILABLE_AFTER_DECISION", "INGESTED_AFTER_DECISION"],
        )

    def test_partition_never_falls_back_across_modes(self):
        problems = partition_violations(
            [
                {"execution_mode": "live", "strategy_version": "v1"},
                {"execution_mode": "dry_run", "strategy_version": "v1"},
            ],
            expected_mode="live",
            expected_strategy_version="v1",
        )
        self.assertIn("mixed execution modes", problems)
        self.assertIn("cohort is not exclusively live", problems)


class StatisticalMetricTests(unittest.TestCase):
    def test_standard_metrics(self):
        self.assertAlmostEqual(brier_score([1, 0], [0.8, 0.2]), 0.04)
        self.assertAlmostEqual(log_loss([1, 0], [0.8, 0.2]), -math.log(0.8))
        self.assertAlmostEqual(profit_factor([3, -1, 2, -1]), 2.5)

    def test_cluster_bootstrap_is_seeded_and_keeps_event_rows_together(self):
        rows = [
            {"event_id": "a", "pnl_usdc": 10},
            {"event_id": "a", "pnl_usdc": -3},
            {"event_id": "b", "pnl_usdc": -2},
            {"event_id": "c", "pnl_usdc": 1},
        ]
        first = cluster_bootstrap(rows, iterations=300, seed=7)
        second = cluster_bootstrap(rows, iterations=300, seed=7)
        self.assertEqual(first, second)
        self.assertEqual(first.cluster_count, 3)
        self.assertEqual(first.pnl_point, 6)


class AdmissionReportTests(unittest.TestCase):
    def test_censored_and_mixed_data_fail_admission(self):
        now = datetime.now(timezone.utc)
        rows = [
            {
                "root_position_id": "r1",
                "event_id": "e1",
                "execution_mode": "shadow",
                "strategy_version": "frozen-v1",
                "event_time": now.isoformat(),
                "available_at": now.isoformat(),
                "ingested_at": now.isoformat(),
                "decision_at": now.isoformat(),
                "status": "RESOLVED",
                "outcome": 1,
                "probability": 0.7,
                "benchmark_probability": 0.5,
                "pnl_usdc": 1,
            },
            {
                "root_position_id": "r2",
                "event_id": "e2",
                "execution_mode": "dry_run",
                "strategy_version": "frozen-v1",
                "event_time": now.isoformat(),
                "available_at": now.isoformat(),
                "ingested_at": now.isoformat(),
                "decision_at": (now + timedelta(days=1)).isoformat(),
                "status": "CENSORED",
            },
        ]
        report = build_admission_report(
            rows,
            expected_mode="shadow",
            expected_strategy_version="frozen-v1",
            initial_equity=100,
            bootstrap_iterations=50,
        )
        self.assertFalse(report.passed)
        self.assertFalse(report.checks["partition"])
        self.assertFalse(report.checks["censor_rate"])

    def test_admission_can_pass_with_explicit_small_test_thresholds(self):
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        rows = []
        # Calibrated 0.8/0.2 cohorts with positive PnL and no separation.
        for index in range(40):
            high_probability = (index // 10) % 2 == 0
            probability = 0.8 if high_probability else 0.2
            within_block = index % 10
            outcome = 1 if (within_block < 8 if high_probability else within_block < 2) else 0
            decision = start + timedelta(days=index)
            rows.append(
                {
                    "root_position_id": f"r{index}",
                    "event_id": f"e{index}",
                    "execution_mode": "shadow",
                    "strategy_version": "frozen-v1",
                    "event_time": decision.isoformat(),
                    "available_at": decision.isoformat(),
                    "ingested_at": decision.isoformat(),
                    "decision_at": decision.isoformat(),
                    "status": "RESOLVED",
                    "outcome": outcome,
                    "probability": probability,
                    "benchmark_probability": 0.5,
                    "pnl_usdc": 1.0,
                }
            )
        thresholds = AdmissionThresholds(
            minimum_root_positions=20,
            minimum_weeks=4,
            minimum_profit_factor_lower_bound=1.0,
            minimum_calibration_slope=0.0,
            maximum_calibration_slope=20.0,
            maximum_absolute_calibration_intercept=20.0,
            maximum_drawdown=0.2,
        )
        report = build_admission_report(
            rows,
            expected_mode="shadow",
            expected_strategy_version="frozen-v1",
            initial_equity=100,
            thresholds=thresholds,
            bootstrap_iterations=200,
            seed=9,
        )
        self.assertTrue(report.passed, report.reasons)


if __name__ == "__main__":
    unittest.main()
