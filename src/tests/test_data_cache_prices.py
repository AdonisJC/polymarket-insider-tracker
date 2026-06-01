"""Tests for cached market price marks."""

import os
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from data_cache import PolymarketDataCache


class TestDataCachePrices(unittest.TestCase):
    def test_latest_market_price_is_indexed_from_global_trades(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
            cache = PolymarketDataCache(os.path.join(tmpdir, "cache.sqlite"))
            now_ts = int(time.time())

            cache.store_global_trades(
                [
                    {
                        "slug": "m1",
                        "title": "Market 1",
                        "outcome": "Yes",
                        "asset": "asset-1",
                        "price": 0.42,
                        "timestamp": now_ts - 10,
                        "transactionHash": "0x1",
                    }
                ]
            )

            row = cache.get_latest_market_price("m1", "Yes", max_age_seconds=60)
            self.assertEqual(row["market_slug"], "m1")
            self.assertEqual(row["outcome"], "Yes")
            self.assertEqual(row["price"], 0.42)

            asset_row = cache.get_latest_asset_price("asset-1", max_age_seconds=60)
            self.assertEqual(asset_row["asset_id"], "asset-1")
            self.assertEqual(asset_row["price"], 0.42)

    def test_latest_market_price_honors_max_age(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
            cache = PolymarketDataCache(os.path.join(tmpdir, "cache.sqlite"))
            cache.store_global_trades(
                [
                    {
                        "slug": "m1",
                        "outcome": "Yes",
                        "asset": "asset-1",
                        "price": 0.42,
                        "timestamp": int(time.time()) - 3600,
                    }
                ]
            )

            self.assertEqual(cache.get_latest_market_price("m1", "Yes", max_age_seconds=60), {})


if __name__ == "__main__":
    unittest.main()
