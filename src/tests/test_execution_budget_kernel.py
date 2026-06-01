import unittest

from execution_budget_kernel import ExecutionBudgetKernel


class ExecutionBudgetKernelTests(unittest.TestCase):
    def test_recovery_attack_restores_size(self):
        signal = {
            "signal_source": "insider_money",
            "adaptive_trade": {"alpha_router": {"lane": "ALPHA_MAX"}},
            "edge_allocation": {"capital_allocation": {"recovery_multiplier": 1.0}},
        }
        budget = ExecutionBudgetKernel().allocate(
            signal,
            nominal_amount=100,
            account_state={"state": "RECOVERY", "position_multiplier": 0.35},
            account_regime={"state": "RECOVERY", "multiplier": 0.35, "reason": "recovery base"},
        )
        self.assertGreaterEqual(budget["amount"], 85)

    def test_recovery_convex_alpha_restores_size(self):
        signal = {
            "signal_source": "insider_money",
            "adaptive_trade": {"alpha_router": {"lane": "CONVEX_ALPHA"}},
            "edge_allocation": {"capital_allocation": {"recovery_multiplier": 1.0}},
        }
        budget = ExecutionBudgetKernel().allocate(
            signal,
            nominal_amount=100,
            account_state={"state": "RECOVERY", "position_multiplier": 0.35},
            account_regime={"state": "RECOVERY", "multiplier": 0.35, "reason": "recovery base"},
        )
        self.assertGreaterEqual(budget["amount"], 85)

    def test_probe_is_observe_only_in_alpha_core_mode(self):
        signal = {"adaptive_trade": {"alpha_router": {"lane": "PROBE"}}}
        budget = ExecutionBudgetKernel().allocate(
            signal,
            nominal_amount=100,
            account_state={"state": "RECOVERY", "position_multiplier": 0.80},
            account_regime={"state": "RECOVERY", "multiplier": 0.80, "reason": "base"},
        )
        self.assertEqual(budget["amount"], 0)
        self.assertIn("alpha-core-only execution guard", budget["reason"])

        small_recovery = ExecutionBudgetKernel().allocate(
            signal,
            nominal_amount=100,
            account_state={"state": "RECOVERY", "position_multiplier": 0.35},
            account_regime={"state": "RECOVERY", "multiplier": 0.35, "reason": "base"},
        )
        self.assertEqual(small_recovery["amount"], 0)

    def test_execution_cap_still_wins(self):
        signal = {
            "adaptive_trade": {"alpha_router": {"lane": "ALPHA_MAX"}},
            "edge_allocation": {"capital_allocation": {"recovery_multiplier": 1.0}},
        }
        budget = ExecutionBudgetKernel().allocate(
            signal,
            nominal_amount=100,
            account_state={"state": "RECOVERY", "position_multiplier": 0.35},
            account_regime={"state": "RECOVERY", "multiplier": 1.0, "reason": "attack"},
            execution_cap=40,
        )
        self.assertEqual(budget["amount"], 40)

    def test_cash_budget_caps_alpha_without_fixed_floor(self):
        signal = {
            "adaptive_trade": {"alpha_router": {"lane": "ALPHA_MAX"}},
            "edge_allocation": {"capital_allocation": {"recovery_multiplier": 1.0}},
        }
        budget = ExecutionBudgetKernel().allocate(
            signal,
            nominal_amount=100,
            account_state={"state": "RECOVERY", "position_multiplier": 0.35, "equity_usdc": 131.36},
            account_regime={"state": "RECOVERY", "multiplier": 0.35, "reason": "base"},
            cash_balance_usdc=61.42,
            equity_usdc=131.36,
        )
        self.assertAlmostEqual(budget["amount"], 53.48, places=2)
        self.assertEqual(budget["cash_reserve_usdc"], 2.0)
        self.assertEqual(budget["cash_budget_pct"], 0.9)

    def test_cash_budget_uses_convex_alpha_pct(self):
        signal = {
            "adaptive_trade": {"alpha_router": {"lane": "CONVEX_ALPHA"}},
            "edge_allocation": {"capital_allocation": {"recovery_multiplier": 1.0}},
        }
        budget = ExecutionBudgetKernel().allocate(
            signal,
            nominal_amount=100,
            account_state={"state": "RECOVERY", "position_multiplier": 0.35, "equity_usdc": 131.36},
            account_regime={"state": "RECOVERY", "multiplier": 0.35, "reason": "base"},
            cash_balance_usdc=61.42,
            equity_usdc=131.36,
        )
        self.assertAlmostEqual(budget["amount"], 56.45, places=2)
        self.assertEqual(budget["cash_budget_pct"], 0.95)

    def test_cash_budget_keeps_probe_smaller_than_alpha(self):
        signal = {"adaptive_trade": {"alpha_router": {"lane": "PROBE"}}}
        budget = ExecutionBudgetKernel().allocate(
            signal,
            nominal_amount=100,
            account_state={"state": "RECOVERY", "position_multiplier": 0.35, "equity_usdc": 131.36},
            account_regime={"state": "RECOVERY", "multiplier": 0.35, "reason": "base"},
            cash_balance_usdc=61.42,
            equity_usdc=131.36,
        )
        self.assertEqual(budget["amount"], 0)


if __name__ == "__main__":
    unittest.main()
