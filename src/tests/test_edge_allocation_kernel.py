import unittest

from edge_allocation_kernel import EdgeAllocationKernel


class EdgeAllocationKernelPolicyTests(unittest.TestCase):
    def setUp(self):
        self.kernel = EdgeAllocationKernel(data_dir="data")
        self.kernel.strategy_learning_active = False
        self.positive_rows = [
            {
                "key": "market_type_entry:tennis:0.30-0.45",
                "count": 5,
                "entry": 100.0,
                "shrunk_roi_pct": 6.0,
                "terminal_rate_pct": 0.0,
            }
        ]

    def test_alpha_max_restores_recovery_size(self):
        policy = self.kernel._capital_allocation_policy(
            score=100,
            amount_factor=1.0,
            edge_factor=1.08,
            regime_factor=1.0,
            entry_bucket="0.30-0.45",
            topology_name="continuous",
            risk_class="recovery",
            strong_evidence=2,
            strong_pair=True,
            component_rows=self.positive_rows,
            recent_rows=self.positive_rows,
            alpha_router={"lane": "ALPHA_MAX"},
        )
        self.assertEqual(policy["mode"], "ATTACK_RESTORE")
        self.assertTrue(policy["allow_recovery_floor"])
        self.assertGreaterEqual(policy["recovery_multiplier"], 0.9)

    def test_explore_signal_does_not_restore_recovery_size(self):
        policy = self.kernel._capital_allocation_policy(
            score=92,
            amount_factor=0.8,
            edge_factor=1.0,
            regime_factor=1.0,
            entry_bucket="0.45-0.60",
            topology_name="continuous",
            risk_class="recovery",
            strong_evidence=1,
            strong_pair=False,
            component_rows=[],
            recent_rows=[],
            alpha_router={"lane": "EXPLORE"},
        )
        self.assertFalse(policy["allow_recovery_floor"])
        self.assertEqual(policy["recovery_multiplier"], 0.0)

    def test_probe_signal_does_not_restore_recovery_size(self):
        policy = self.kernel._capital_allocation_policy(
            score=100,
            amount_factor=1.0,
            edge_factor=1.08,
            regime_factor=1.0,
            entry_bucket="0.60-0.75",
            topology_name="continuous",
            risk_class="recovery",
            strong_evidence=2,
            strong_pair=True,
            component_rows=self.positive_rows,
            recent_rows=self.positive_rows,
            alpha_router={"lane": "PROBE"},
        )
        self.assertNotEqual(policy["mode"], "ATTACK_RESTORE")
        self.assertFalse(policy["allow_recovery_floor"])

    def test_router_attack_allows_only_alpha_core_budget(self):
        attack = self.kernel._alpha_router_policy(
            market_type="tennis",
            entry_price=0.45,
            entry_bucket="0.45-0.60",
            score=100,
            hits=["price_insensitive_flow", "shared_funding_or_exit"],
            strong_evidence=2,
            strong_pair=True,
            topology_name="continuous",
            risk_class="recovery",
        )
        self.assertEqual(attack["lane"], "ALPHA_MAX")
        self.assertEqual(attack["runner_policy"], "expand")
        self.assertTrue(attack["alpha_core"])
        profit_policy = self.kernel._align_alpha_profit_policy(
            {"mode": "standard_runner", "profit_protect_lock_ratio": 1.0, "runner_trailing_gap": 0.16},
            attack,
        )
        self.assertEqual(profit_policy["mode"], "expand_runner")
        self.assertTrue(profit_policy["runner_first"])
        self.assertTrue(profit_policy["disable_no_fresh_profit_exit"])
        self.assertLessEqual(profit_policy["profit_protect_lock_ratio"], 0.35)
        self.assertGreaterEqual(profit_policy["runner_trailing_gap"], 0.32)

        probe = self.kernel._alpha_router_policy(
            market_type="esports",
            entry_price=0.70,
            entry_bucket="0.60-0.75",
            score=100,
            hits=["price_insensitive_flow", "shared_funding_or_exit"],
            strong_evidence=2,
            strong_pair=True,
            topology_name="continuous",
            risk_class="recovery",
        )
        self.assertEqual(probe["lane"], "NO_EDGE")
        self.assertEqual(probe["observed_lane"], "PROBE")
        self.assertTrue(probe["block_entry"])

        ignored = self.kernel._alpha_router_policy(
            market_type="nba",
            entry_price=0.55,
            entry_bucket="0.45-0.60",
            score=100,
            hits=["price_insensitive_flow", "shared_funding_or_exit"],
            strong_evidence=2,
            strong_pair=True,
            topology_name="continuous",
            risk_class="recovery",
        )
        self.assertEqual(ignored["lane"], "NO_EDGE")
        self.assertTrue(ignored["block_entry"])

    def test_convex_alpha_routes_only_fresh_low_price_strong_structure(self):
        convex = self.kernel._alpha_router_policy(
            market_type="esports",
            entry_price=0.34,
            entry_bucket="0.30-0.45",
            score=100,
            hits=[
                "price_insensitive_flow",
                "shared_funding_or_exit",
                "abnormal_position_size",
                "new_or_low_history_wallet",
                "cold_market_burst",
            ],
            strong_evidence=2,
            strong_pair=True,
            topology_name="terminal_jump",
            risk_class="strict",
            total_usdc=34896,
            market_recent_usdc=75222,
            distinct_addresses=95,
            latest_hours_ago=0.05,
        )
        self.assertEqual(convex["lane"], "CONVEX_ALPHA")
        self.assertTrue(convex["alpha_core"])
        self.assertEqual(convex["runner_policy"], "expand")

        weak = self.kernel._alpha_router_policy(
            market_type="esports",
            entry_price=0.34,
            entry_bucket="0.30-0.45",
            score=100,
            hits=[
                "shared_funding_or_exit",
                "abnormal_position_size",
                "new_or_low_history_wallet",
                "cold_market_burst",
            ],
            strong_evidence=1,
            strong_pair=False,
            topology_name="terminal_jump",
            risk_class="strict",
            total_usdc=34896,
            market_recent_usdc=75222,
            distinct_addresses=95,
            latest_hours_ago=0.05,
        )
        self.assertNotEqual(weak["lane"], "CONVEX_ALPHA")

    def test_convex_alpha_uses_wider_runner_than_standard_alpha(self):
        convex = self.kernel._policy_for_lane("CONVEX_ALPHA", "test")
        profit_policy = self.kernel._align_alpha_profit_policy(
            {"mode": "standard_runner", "profit_protect_lock_ratio": 1.0, "runner_trailing_gap": 0.16},
            convex,
        )
        self.assertEqual(profit_policy["mode"], "expand_runner")
        self.assertTrue(profit_policy["runner_first"])
        self.assertLessEqual(profit_policy["profit_protect_lock_ratio"], 0.25)
        self.assertGreaterEqual(profit_policy["runner_trailing_gap"], 0.38)

    def test_strategy_learning_can_drive_route_and_execution_policy(self):
        self.kernel.strategy_learning_active = True
        key = self.kernel._strategy_learning_key(
            market_type="tennis",
            entry_bucket="0.30-0.45",
            hits=["price_insensitive_flow", "shared_funding_or_exit"],
        )
        self.kernel._load_strategy_learning_profile = lambda: {
            "generated_at": "test",
            "rules": {
                key: {
                    "target_lane": "CONVEX_ALPHA",
                    "action": "promote",
                    "reason": "unit positive EV",
                    "execution_policy": {
                        "profit_mode": "runner_first",
                        "profit_lock_ratio": 0.22,
                        "runner_gap": 0.40,
                        "loss_mode": "patient_confirmed",
                        "no_fresh_loss_exit_pct": 0.09,
                        "strict_defense_cycles": 1,
                        "recovery_defense_cycles": 2,
                        "signal_first_defense_cycles": 2,
                        "terminal_defense_max_loss_pct": 0.24,
                        "size_intensity": 1.18,
                    },
                }
            },
        }
        base = self.kernel._policy_for_lane("ALPHA_MAX", "base")
        learned = self.kernel._apply_strategy_learning(
            base,
            market_type="tennis",
            entry_bucket="0.30-0.45",
            hits=["price_insensitive_flow", "shared_funding_or_exit"],
            terminal_like=False,
        )
        self.assertEqual(learned["lane"], "CONVEX_ALPHA")
        self.assertEqual(learned["runner_policy"], "expand")
        self.assertEqual(learned["adaptive_policy"]["profit_lock_ratio"], 0.22)

        profit_policy = self.kernel._align_alpha_profit_policy(
            {"mode": "standard_runner", "profit_protect_lock_ratio": 1.0, "runner_trailing_gap": 0.16},
            learned,
        )
        self.assertAlmostEqual(profit_policy["profit_protect_lock_ratio"], 0.22)
        self.assertAlmostEqual(profit_policy["runner_trailing_gap"], 0.40)

        loss_policy = self.kernel._align_adaptive_loss_policy(
            {"mode": "normal_defense", "no_fresh_loss_exit_pct": 0.065},
            learned,
        )
        self.assertEqual(loss_policy["mode"], "patient_confirmed")
        self.assertAlmostEqual(loss_policy["no_fresh_loss_exit_pct"], 0.09)

    def test_mlb_convex_alpha_requires_extreme_broad_reversal(self):
        convex = self.kernel._alpha_router_policy(
            market_type="mlb",
            entry_price=0.175,
            entry_bucket="0.01-0.30",
            score=100,
            hits=[
                "price_insensitive_flow",
                "shared_funding_or_exit",
                "abnormal_position_size",
                "new_or_low_history_wallet",
            ],
            strong_evidence=2,
            strong_pair=True,
            topology_name="reversal_capable",
            risk_class="recovery",
            total_usdc=37225,
            market_recent_usdc=79523,
            distinct_addresses=102,
            latest_hours_ago=0.05,
        )
        self.assertEqual(convex["lane"], "CONVEX_ALPHA")

        too_narrow = self.kernel._alpha_router_policy(
            market_type="mlb",
            entry_price=0.175,
            entry_bucket="0.01-0.30",
            score=100,
            hits=[
                "price_insensitive_flow",
                "shared_funding_or_exit",
                "abnormal_position_size",
                "new_or_low_history_wallet",
            ],
            strong_evidence=2,
            strong_pair=True,
            topology_name="reversal_capable",
            risk_class="recovery",
            total_usdc=37225,
            market_recent_usdc=79523,
            distinct_addresses=40,
            latest_hours_ago=0.05,
        )
        self.assertNotEqual(too_narrow["lane"], "CONVEX_ALPHA")

    def test_router_does_not_treat_strict_risk_class_as_terminal_block(self):
        routed = self.kernel._alpha_router_policy(
            market_type="tennis",
            entry_price=0.48,
            entry_bucket="0.45-0.60",
            score=100,
            hits=["multi_address_coordination", "shared_funding_or_exit", "cold_market_burst"],
            strong_evidence=2,
            strong_pair=False,
            topology_name="unknown",
            risk_class="strict",
        )
        self.assertEqual(routed["lane"], "ALPHA_MAX")

    def test_mlb_requires_strongest_flow_for_probe_budget(self):
        blocked = self.kernel._alpha_router_policy(
            market_type="mlb",
            entry_price=0.46,
            entry_bucket="0.45-0.60",
            score=100,
            hits=["shared_funding_or_exit", "cold_market_burst"],
            strong_evidence=1,
            strong_pair=False,
            topology_name="reversal_capable",
            risk_class="recovery",
        )
        self.assertEqual(blocked["lane"], "NO_EDGE")

        probe = self.kernel._alpha_router_policy(
            market_type="mlb",
            entry_price=0.46,
            entry_bucket="0.45-0.60",
            score=100,
            hits=["price_insensitive_flow", "shared_funding_or_exit"],
            strong_evidence=2,
            strong_pair=True,
            topology_name="reversal_capable",
            risk_class="recovery",
        )
        self.assertEqual(probe["lane"], "NO_EDGE")
        self.assertEqual(probe["observed_lane"], "PROBE")

    def test_alpha_max_capital_restore_is_route_aware_on_jumpy_topology(self):
        policy = self.kernel._capital_allocation_policy(
            score=100,
            amount_factor=1.0,
            edge_factor=0.98,
            regime_factor=0.84,
            entry_bucket="0.45-0.60",
            topology_name="terminal_jump",
            risk_class="strict",
            strong_evidence=2,
            strong_pair=True,
            component_rows=[],
            recent_rows=[],
            alpha_router={"lane": "ALPHA_MAX"},
        )
        self.assertEqual(policy["mode"], "ATTACK_RESTORE")
        self.assertTrue(policy["allow_recovery_floor"])

    def test_convex_alpha_capital_restore_is_route_aware_on_jumpy_topology(self):
        policy = self.kernel._capital_allocation_policy(
            score=100,
            amount_factor=1.0,
            edge_factor=0.98,
            regime_factor=0.84,
            entry_bucket="0.30-0.45",
            topology_name="terminal_jump",
            risk_class="strict",
            strong_evidence=2,
            strong_pair=True,
            component_rows=[],
            recent_rows=[],
            alpha_router={"lane": "CONVEX_ALPHA"},
        )
        self.assertEqual(policy["mode"], "ATTACK_RESTORE")
        self.assertTrue(policy["allow_recovery_floor"])


if __name__ == "__main__":
    unittest.main()
