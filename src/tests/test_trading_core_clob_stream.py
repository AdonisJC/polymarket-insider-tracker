from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import unittest

from trading_core.clob_stream import CLOBMarketStream, normalize_market_message
from trading_core.database import TradingCoreDB
from trading_core.event_store import EventStore


class TradingCoreCLOBStreamTests(unittest.TestCase):
    def test_last_trade_is_canonical_directional_flow(self):
        now = datetime(2026, 7, 11, tzinfo=timezone.utc)
        events = normalize_market_message(
            {
                "event_type": "last_trade_price",
                "asset_id": "token-1",
                "market": "market-1",
                "price": "0.456",
                "side": "BUY",
                "size": "10",
                "timestamp": "1750428146322",
            },
            now,
        )
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].event_type, "CLOB_TRADE")
        self.assertEqual(events[0].economic_side, "BUY")
        self.assertAlmostEqual(events[0].notional_usdc, 4.56)
        self.assertEqual(events[0].available_at, now)

    def test_price_changes_are_not_misclassified_as_trades(self):
        events = normalize_market_message(
            {
                "event_type": "price_change",
                "market": "market-1",
                "timestamp": "1757908892351",
                "price_changes": [
                    {"asset_id": "token-1", "price": "0.5", "size": "200", "side": "BUY", "hash": "h1"},
                    {"asset_id": "token-2", "price": "0.6", "size": "0", "side": "SELL", "hash": "h2"},
                ],
            }
        )
        self.assertEqual([event.event_type for event in events], ["BOOK_DELTA:0", "BOOK_DELTA:1"])

    def test_source_clock_ahead_moves_availability_forward(self):
        received = datetime.fromtimestamp(1_750_428_146.0, tz=timezone.utc)
        event = normalize_market_message(
            {
                "event_type": "last_trade_price",
                "asset_id": "token-1",
                "market": "market-1",
                "price": "0.5",
                "side": "BUY",
                "size": "1",
                "timestamp": "1750428146322",
            },
            received,
        )[0]
        self.assertGreater(event.available_at, received)
        self.assertEqual(event.ingested_at, event.available_at)

    def test_disjoint_shards_publish_incomplete_zero_length_aggregate(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "core.sqlite3")
            store = EventStore(db)
            now = datetime.now(timezone.utc)
            store.record_watermark(
                source="clob_market_ws", stream="market:g:0",
                covered_from=now, covered_until=now + timedelta(seconds=1),
                observed_count=1, complete=True, checked_at=now + timedelta(seconds=1),
            )
            store.record_watermark(
                source="clob_market_ws", stream="market:g:1",
                covered_from=now + timedelta(seconds=2), covered_until=now + timedelta(seconds=3),
                observed_count=1, complete=True, checked_at=now + timedelta(seconds=3),
            )
            CLOBMarketStream(store)._refresh_aggregate("g", 2)
            conn = db.connect()
            try:
                row = conn.execute(
                    "SELECT complete,covered_from,covered_until FROM source_watermark WHERE stream='market'"
                ).fetchone()
            finally:
                conn.close()
            self.assertEqual(row["complete"], 0)
            self.assertEqual(row["covered_from"], row["covered_until"])
            self.assertEqual(row["covered_until"], (now + timedelta(seconds=1)).isoformat().replace("+00:00", "Z"))

    def test_staged_shard_startup_advances_without_false_regression(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "core.sqlite3")
            store = EventStore(db)
            stream = CLOBMarketStream(store)
            now = datetime.now(timezone.utc)
            for index in range(2):
                store.record_watermark(
                    source="clob_market_ws", stream=f"market:g:{index}",
                    covered_from=now, covered_until=now,
                    observed_count=0, complete=False, checked_at=now,
                )
            stream._refresh_aggregate("g", 2)

            store.record_watermark(
                source="clob_market_ws", stream="market:g:0",
                covered_from=now + timedelta(seconds=1),
                covered_until=now + timedelta(seconds=3),
                observed_count=1, complete=True,
                checked_at=now + timedelta(seconds=3),
            )
            stream._refresh_aggregate("g", 2)

            store.record_watermark(
                source="clob_market_ws", stream="market:g:1",
                covered_from=now + timedelta(seconds=2),
                covered_until=now + timedelta(seconds=4),
                observed_count=1, complete=True,
                checked_at=now + timedelta(seconds=4),
            )
            stream._refresh_aggregate("g", 2)
            conn = db.connect()
            try:
                row = conn.execute(
                    "SELECT complete,covered_from,covered_until FROM source_watermark WHERE stream='market'"
                ).fetchone()
            finally:
                conn.close()
            self.assertEqual(row["complete"], 1)
            self.assertEqual(row["covered_from"], (now + timedelta(seconds=2)).isoformat().replace("+00:00", "Z"))
            self.assertEqual(row["covered_until"], (now + timedelta(seconds=3)).isoformat().replace("+00:00", "Z"))


if __name__ == "__main__":
    unittest.main()
