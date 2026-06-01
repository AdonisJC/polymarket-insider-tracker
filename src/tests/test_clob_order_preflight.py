"""Tests for CLOB market order preflight checks."""

import os
import sys
import types
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

eth_account_stub = types.ModuleType("eth_account")
eth_account_stub.Account = object
sys.modules.setdefault("eth_account", eth_account_stub)

web3_stub = types.ModuleType("web3")


class Web3:
    @staticmethod
    def to_checksum_address(value):
        return value


web3_stub.Web3 = Web3
sys.modules.setdefault("web3", web3_stub)

data_cache_stub = types.ModuleType("data_cache")


class PolymarketDataCache:
    @classmethod
    def default(cls):
        return cls()


data_cache_stub.PolymarketDataCache = PolymarketDataCache
sys.modules.setdefault("data_cache", data_cache_stub)

price_resolver_stub = types.ModuleType("price_resolver")


class PriceResolver:
    def __init__(self, *args, **kwargs):
        pass


price_resolver_stub.PriceResolver = PriceResolver
sys.modules.setdefault("price_resolver", price_resolver_stub)

trading_control_stub = types.ModuleType("trading_control")
trading_control_stub.is_trading_paused = lambda *args, **kwargs: (False, {})
sys.modules.setdefault("trading_control", trading_control_stub)

from trade_executor import TradeConfig, TradeExecutor


def make_executor(min_order_usdc=0.01):
    executor = object.__new__(TradeExecutor)
    executor.config = TradeConfig(clob_min_order_usdc=min_order_usdc)
    return executor


def market(side="BUY", price=0.5):
    return {
        "token_id": "123",
        "trade_side": side,
        "reference_price": price,
    }


class TestClobOrderPreflight(unittest.TestCase):
    def test_valid_buy_order_passes(self):
        executor = make_executor()

        reason = executor._clob_market_order_block_reason(market("BUY", 0.5), 10)

        self.assertEqual(reason, "")

    def test_tiny_sell_notional_is_blocked_before_clob_submission(self):
        executor = make_executor(min_order_usdc=0.01)

        reason = executor._clob_market_order_block_reason(market("SELL", 0.50), 0.001)

        self.assertIn("below minimum", reason)

    def test_untradable_reference_price_is_blocked(self):
        executor = make_executor()

        reason = executor._clob_market_order_block_reason(market("SELL", 0.0), 10)

        self.assertIn("reference price", reason)

    def test_zero_serialized_units_are_blocked(self):
        executor = make_executor(min_order_usdc=0)

        reason = executor._clob_market_order_block_reason(market("SELL", 0.50), 0.0000001)

        self.assertIn("round to zero", reason)


if __name__ == "__main__":
    unittest.main()
