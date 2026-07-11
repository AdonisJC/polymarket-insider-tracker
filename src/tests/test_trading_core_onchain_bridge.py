from datetime import datetime, timezone
from pathlib import Path
import sqlite3
import tempfile
import unittest

from trading_core.database import TradingCoreDB
from trading_core.onchain_bridge import OnchainCacheBridge


class TradingCoreOnchainBridgeTests(unittest.TestCase):
    def test_bridge_emits_both_wallet_sides_and_is_incremental(self):
        with tempfile.TemporaryDirectory() as directory:
            cache_path = Path(directory) / "cache.sqlite"
            source = sqlite3.connect(cache_path)
            source.executescript(
                """
                CREATE TABLE onchain_order_fills(
                    record_id TEXT PRIMARY KEY,exchange_address TEXT,block_number INTEGER,
                    log_index INTEGER,transaction_hash TEXT,timestamp INTEGER,order_hash TEXT,
                    maker TEXT,taker TEXT,trader TEXT,side TEXT,asset_id TEXT,
                    maker_asset_id TEXT,taker_asset_id TEXT,maker_amount_filled TEXT,
                    taker_amount_filled TEXT,price REAL,size REAL,usdc_size REAL,fee TEXT,
                    payload_json TEXT
                );
                CREATE TABLE onchain_indexer_state(name TEXT PRIMARY KEY,value TEXT,updated_at INTEGER);
                CREATE TABLE token_market_map(
                    asset_id TEXT PRIMARY KEY,market_slug TEXT,market_title TEXT,
                    outcome TEXT,condition_id TEXT,updated_at INTEGER
                );
                """
            )
            now = datetime.now(timezone.utc)
            source.execute(
                "INSERT INTO onchain_indexer_state VALUES(?,?,?)",
                ("onchain:last_scanned_block", "101", int(now.timestamp())),
            )
            source.execute(
                "INSERT INTO token_market_map VALUES(?,?,?,?,?,?)",
                ("token-1", "market-slug", "Market", "Yes", "condition-1", int(now.timestamp())),
            )
            source.execute(
                "INSERT INTO onchain_order_fills VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    "fill-1", "0xexchange", 100, 1, "0xtx", int(now.timestamp()), "order",
                    "0xmaker", "0xtaker", "0xmaker", "BUY", "token-1", "0", "token-1",
                    "500000000", "1000000000", 0.5, 1000.0, 500.0, "0", "{}",
                ),
            )
            source.commit()
            source.close()

            db = TradingCoreDB(Path(directory) / "core.sqlite")
            bridge = OnchainCacheBridge(db, cache_path)
            first = bridge.run(observed_at=now)
            second = bridge.run(observed_at=now)
            self.assertEqual(first["canonical_events_inserted"], 2)
            self.assertEqual(second["canonical_events_inserted"], 0)
            self.assertTrue(first["confirmed_cache_complete"])
            conn = db.connect()
            try:
                rows = conn.execute(
                    "SELECT actor,actor_role,economic_side,market_id FROM canonical_event ORDER BY actor_role"
                ).fetchall()
                watermark = conn.execute(
                    "SELECT complete FROM source_watermark WHERE source='polygon_order_filled' AND stream='confirmed_fills'"
                ).fetchone()
            finally:
                conn.close()
            self.assertEqual(
                [tuple(row) for row in rows],
                [
                    ("0xmaker", "maker", "BUY", "condition-1"),
                    ("0xtaker", "taker", "SELL", "condition-1"),
                ],
            )
            self.assertEqual(watermark["complete"], 1)


if __name__ == "__main__":
    unittest.main()
