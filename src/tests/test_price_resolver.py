"""Tests for the unified position price resolver."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from price_resolver import PriceResolver


class FakeResponse:
    def __init__(self, payload, status_code=200):
        self.payload = payload
        self.status_code = status_code

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"status {self.status_code}")

    def json(self):
        return self.payload


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, params or {}, timeout))
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return FakeResponse(item)


class FakeCache:
    def __init__(self, asset_row=None, market_row=None):
        self.asset_row = asset_row or {}
        self.market_row = market_row or {}

    def get_latest_asset_price(self, asset_id, max_age_seconds=1800):
        return self.asset_row if asset_id else {}

    def get_latest_market_price(self, market_slug, outcome, max_age_seconds=1800):
        return self.market_row


class TestPriceResolver(unittest.TestCase):
    def test_resolves_live_clob_midpoint_by_token(self):
        resolver = PriceResolver(
            cache=FakeCache(),
            session=FakeSession([{"mid": "0.61"}]),
            request_timeout=5,
        )

        snapshot = resolver.resolve_position({"token_id": "token-1", "market_slug": "m1", "outcome": "Yes"})

        self.assertEqual(snapshot.quality, "live_clob")
        self.assertEqual(snapshot.price, 0.61)
        self.assertFalse(snapshot.fallback)

    def test_falls_back_to_asset_cache_when_live_sources_fail(self):
        resolver = PriceResolver(
            cache=FakeCache(asset_row={"price": 0.44, "timestamp": 1, "source": "global_trades", "asset_id": "token-1"}),
            session=FakeSession([RuntimeError("clob down"), RuntimeError("clob down"), RuntimeError("clob down")]),
            request_timeout=5,
        )

        snapshot = resolver.resolve_position(
            {"token_id": "token-1", "market_slug": "m1", "outcome": "Yes"},
            allow_gamma=False,
        )

        self.assertEqual(snapshot.quality, "recent_trade_cache")
        self.assertEqual(snapshot.price, 0.44)
        self.assertTrue(snapshot.fallback)

    def test_gamma_can_match_by_token_id(self):
        resolver = PriceResolver(
            cache=FakeCache(),
            session=FakeSession(
                [
                    RuntimeError("clob down"),
                    RuntimeError("clob down"),
                    RuntimeError("clob down"),
                    {"outcomes": '["Yes","No"]', "clobTokenIds": '["token-1","token-2"]', "outcomePrices": '["0.33","0.67"]'},
                ]
            ),
            request_timeout=5,
        )

        snapshot = resolver.resolve_position({"token_id": "token-2", "market_slug": "m1", "outcome": "No"})

        self.assertEqual(snapshot.quality, "gamma")
        self.assertEqual(snapshot.price, 0.67)


if __name__ == "__main__":
    unittest.main()
