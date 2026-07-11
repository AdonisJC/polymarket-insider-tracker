from pathlib import Path
import tempfile
import unittest

from trading_core.database import TradingCoreDB
from trading_core.event_store import EventStore
from trading_core.market_universe import ActiveMarketUniverse


class Response:
    def __init__(self, value): self.value = value
    def raise_for_status(self): return None
    def json(self): return self.value


class Session:
    def __init__(self, pages): self.pages = list(pages)
    def get(self, *args, **kwargs): return Response(self.pages.pop(0))


class TradingCoreUniverseTests(unittest.TestCase):
    def test_active_tokens_are_deduplicated_and_atomically_written(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "core.sqlite3")
            db.migrate()
            target = Path(directory) / "tokens.txt"
            result = ActiveMarketUniverse(
                EventStore(db),
                Session([
                    {
                        "events": [{"id": "e1", "markets": [{
                            "active": True, "closed": False, "acceptingOrders": True,
                            "enableOrderBook": True, "liquidityNum": 20000,
                            "clobTokenIds": '["t2","t1"]',
                        }]}],
                        "next_cursor": "next-1",
                    },
                    {"events": [], "next_cursor": ""},
                ]),
            ).refresh(target)
            self.assertEqual(result["token_count"], 2)
            self.assertEqual(target.read_text(encoding="utf-8").splitlines(), ["t1", "t2"])
            conn = db.connect()
            try:
                payload = __import__("json").loads(
                    conn.execute("SELECT payload_json FROM canonical_event").fetchone()[0]
                )
            finally:
                conn.close()
            self.assertNotIn("markets", payload["event"])


if __name__ == "__main__":
    unittest.main()
