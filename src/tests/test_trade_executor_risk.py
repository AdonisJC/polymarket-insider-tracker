"""Tests for trade executor position ledger and market-level risk guards."""

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from trade_executor import TradeConfig, TradeExecutor


def make_executor(state=None):
    executor = object.__new__(TradeExecutor)
    tmpdir = tempfile.mkdtemp()
    executor.config = TradeConfig(
        data_dir="data",
        max_single_trade=1000,
        max_daily_trade=3000,
        dry_run=True,
        max_market_exposure=2000,
    )
    executor.daily_traded = 0.0
    executor.trade_state = state or {"date": "2026-04-26", "trades": [], "open_positions": [], "closed_positions": []}
    executor.state_path = os.path.join(tmpdir, "trade-state.json")
    executor.ledger_dir = os.path.join(tmpdir, "dry-run-ledger")
    return executor


class TestTradeExecutorRisk(unittest.TestCase):
    def test_market_exposure_allows_same_outcome_until_cap(self):
        executor = make_executor(
            {
                "date": "2026-04-26",
                "trades": [],
                "open_positions": [
                    {
                        "position_id": "p1",
                        "status": "open",
                        "market_slug": "m1",
                        "outcome": "Yes",
                        "direction": "BUY",
                        "entry_amount": 900,
                    }
                ],
                "closed_positions": [],
            }
        )
        ok, reason = executor.risk_check(
            {"trade_intent": "entry", "trend_strength": 90},
            800,
            {"market_slug": "m1", "trade_outcome": "Yes", "trade_side": "BUY", "reference_price": 0.5},
        )
        self.assertTrue(ok, reason)

    def test_market_exposure_blocks_conflicting_outcome(self):
        executor = make_executor(
            {
                "date": "2026-04-26",
                "trades": [],
                "open_positions": [
                    {
                        "position_id": "p1",
                        "status": "open",
                        "market_slug": "m1",
                        "outcome": "Yes",
                        "direction": "BUY",
                        "entry_amount": 900,
                    }
                ],
                "closed_positions": [],
            }
        )
        ok, reason = executor.risk_check(
            {"trade_intent": "entry", "trend_strength": 90},
            800,
            {"market_slug": "m1", "trade_outcome": "No", "trade_side": "BUY", "reference_price": 0.5},
        )
        self.assertFalse(ok)
        self.assertIn("conflicting open position", reason)

    def test_market_exposure_cap_blocks_over_allocating_same_market(self):
        executor = make_executor(
            {
                "date": "2026-04-26",
                "trades": [],
                "open_positions": [
                    {
                        "position_id": "p1",
                        "status": "open",
                        "market_slug": "m1",
                        "outcome": "Yes",
                        "direction": "BUY",
                        "entry_amount": 1500,
                    }
                ],
                "closed_positions": [],
            }
        )
        ok, reason = executor.risk_check(
            {"trade_intent": "entry", "trend_strength": 90},
            600,
            {"market_slug": "m1", "trade_outcome": "Yes", "trade_side": "BUY", "reference_price": 0.5},
        )
        self.assertFalse(ok)
        self.assertIn("Market exposure cap", reason)

    def test_entry_cap_uses_clob_effective_price_when_available(self):
        executor = make_executor()

        ok, reason = executor.risk_check(
            {
                "trade_intent": "entry",
                "trend_strength": 90,
                "max_entry_price": 0.85,
                "auto_trade_liquidity": {
                    "sufficient": True,
                    "effective_price": 0.79,
                    "best_ask": 0.79,
                },
            },
            50,
            {
                "market_slug": "m1",
                "trade_outcome": "Yes",
                "trade_side": "BUY",
                "reference_price": 0.875,
                "price_source": "gamma",
            },
        )

        self.assertTrue(ok, reason)

    def test_entry_cap_still_blocks_clob_chasing(self):
        executor = make_executor()

        ok, reason = executor.risk_check(
            {
                "trade_intent": "entry",
                "trend_strength": 90,
                "max_entry_price": 0.29,
                "auto_trade_liquidity": {
                    "sufficient": True,
                    "effective_price": 0.32,
                    "best_ask": 0.32,
                },
            },
            50,
            {
                "market_slug": "m1",
                "trade_outcome": "Yes",
                "trade_side": "BUY",
                "reference_price": 0.295,
                "price_source": "gamma",
            },
        )

        self.assertFalse(ok)
        self.assertIn("clob_effective_buy", reason)

    def test_live_risk_allows_order_below_cash_without_fixed_min_balance_floor(self):
        executor = make_executor()
        executor.config.dry_run = False
        executor.config.min_balance_usdc = 60
        executor.effective_single_trade_cap = lambda signal=None: 1000
        executor.effective_daily_trade_cap = lambda: 3000
        executor._market_conflict_reason = lambda resolved_market: ""
        executor.market_exposure = lambda slug: 0.0
        executor._market_exposure_cap = lambda: 0.0
        executor.check_wallet_balance = lambda: {
            "usdc": 55.24,
            "pusd": 55.24,
            "usdce": 0.0,
            "available_collateral": 55.24,
            "matic": 10.0,
            "sufficient": True,
        }

        ok, reason = executor.risk_check(
            {"trade_intent": "entry", "trend_strength": 90},
            52.43,
            {"market_slug": "m1", "trade_outcome": "Yes", "trade_side": "BUY", "reference_price": 0.5},
        )

        self.assertTrue(ok, reason)

    def test_live_risk_blocks_only_when_cash_aware_amount_exceeds_available_collateral(self):
        executor = make_executor()
        executor.config.dry_run = False
        executor.config.min_balance_usdc = 60
        executor.effective_single_trade_cap = lambda signal=None: 1000
        executor.effective_daily_trade_cap = lambda: 3000
        executor._market_conflict_reason = lambda resolved_market: ""
        executor.market_exposure = lambda slug: 0.0
        executor._market_exposure_cap = lambda: 0.0
        executor.check_wallet_balance = lambda: {
            "usdc": 55.24,
            "pusd": 55.24,
            "usdce": 0.0,
            "available_collateral": 55.24,
            "matic": 10.0,
            "sufficient": True,
        }

        ok, reason = executor.risk_check(
            {"trade_intent": "entry", "trend_strength": 90},
            56.00,
            {"market_slug": "m1", "trade_outcome": "Yes", "trade_side": "BUY", "reference_price": 0.5},
        )

        self.assertFalse(ok)
        self.assertIn("Available collateral", reason)

    def test_close_at_zero_moves_position_to_closed_with_full_loss(self):
        executor = make_executor(
            {
                "date": "2026-04-26",
                "trades": [],
                "open_positions": [
                    {
                        "position_id": "p1",
                        "status": "open",
                        "market_slug": "m1",
                        "outcome": "Yes",
                        "direction": "BUY",
                        "entry_price": 0.5,
                        "entry_amount": 1000,
                    }
                ],
                "closed_positions": [],
            }
        )
        executor._close_position_record(
            "p1",
            {"resolved_market": {"reference_price": 0.0}, "tx_hash": "x", "order_id": "x"},
            "terminal market price reached",
        )
        self.assertEqual(executor.trade_state["open_positions"], [])
        self.assertEqual(len(executor.trade_state["closed_positions"]), 1)
        self.assertEqual(executor.trade_state["closed_positions"][0]["realized_pnl_pct"], -1.0)

    def test_partial_profit_protection_keeps_runner_open(self):
        executor = make_executor(
            {
                "date": "2026-04-26",
                "trades": [],
                "open_positions": [
                    {
                        "position_id": "p1",
                        "status": "open",
                        "market_slug": "m1",
                        "outcome": "Yes",
                        "direction": "BUY",
                        "entry_price": 0.5,
                        "entry_amount": 1000,
                        "share_size": 2000,
                    }
                ],
                "closed_positions": [],
            }
        )
        executor._close_position_record(
            "p1",
            {
                "resolved_market": {"reference_price": 0.7},
                "tx_hash": "x",
                "order_id": "x",
                "partial_exit": True,
                "close_share_size": 785.714286,
                "state_updates": {
                    "lifecycle_state": "profit_protected",
                    "runner_peak_price": 0.7,
                    "profit_protect_lock_ratio": 0.55,
                },
            },
            "system profit protection trigger",
        )
        self.assertEqual(len(executor.trade_state["open_positions"]), 1)
        self.assertEqual(len(executor.trade_state["closed_positions"]), 1)
        runner = executor.trade_state["open_positions"][0]
        closed = executor.trade_state["closed_positions"][0]
        self.assertEqual(runner["lifecycle_state"], "runner")
        self.assertAlmostEqual(runner["share_size"], 1214.285714)
        self.assertEqual(runner["entry_amount"], 607.14)
        self.assertTrue(closed["partial_exit"])
        self.assertEqual(closed["parent_position_id"], "p1")
        self.assertEqual(closed["entry_amount"], 392.86)
        self.assertEqual(closed["realized_pnl_usdc"], 157.14)


if __name__ == "__main__":
    unittest.main()
