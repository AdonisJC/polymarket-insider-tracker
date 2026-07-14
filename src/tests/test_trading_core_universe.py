from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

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

    def test_hot_execution_universe_is_bounded_and_preserves_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "core.sqlite3")
            db.migrate()
            with db.transaction() as conn:
                conn.execute(
                    """INSERT INTO maker_inventory(
                           mode,token_id,shares,cost_basis_usdc,realized_pnl_usdc,
                           fee_usdc,rebate_usdc,updated_at
                       ) VALUES('shadow','t5',2,1,0,0,0,datetime('now'))"""
                )
            markets = []
            for index in range(3):
                markets.append({
                    "id": f"m{index}", "conditionId": f"m{index}",
                    "active": True, "closed": False, "acceptingOrders": True,
                    "enableOrderBook": True, "liquidityNum": 20000 - index,
                    "rewardPool": 100 - index,
                    "clobTokenIds": [f"t{index * 2 + 1}", f"t{index * 2 + 2}"],
                })
            target = root / "maker-token-ids.txt"
            discovery = root / "all-token-ids.txt"
            with patch.dict(
                "os.environ",
                {"POLYMARKET_CORE_DISCOVERY_TOKEN_FILE": str(discovery)},
            ):
                result = ActiveMarketUniverse(
                    EventStore(db),
                    Session([{"events": [{"id": "e1", "markets": markets}], "next_cursor": ""}]),
                ).refresh(target, candidate_market_limit=1)
            self.assertEqual(result["token_count"], 6)
            self.assertEqual(result["candidate_market_count"], 1)
            self.assertEqual(target.read_text(encoding="utf-8").splitlines(), ["t5", "t6"])
            self.assertEqual(len(discovery.read_text(encoding="utf-8").splitlines()), 6)

    def test_hot_universe_reserves_bounded_rotation_slots(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "core.sqlite3")
            markets = []
            for index in range(8):
                markets.append({
                    "id": f"m{index}", "conditionId": f"m{index}",
                    "active": True, "closed": False, "acceptingOrders": True,
                    "enableOrderBook": True, "liquidityNum": 20000 - index,
                    "rewardPool": 100 - index,
                    "volume24hr": 1000 - index,
                    "clobTokenIds": [f"t{index}a", f"t{index}b"],
                })
            target = root / "tokens.txt"
            with patch.dict(
                "os.environ",
                {"POLYMARKET_CORE_MAKER_EXPLORATION_FRACTION": "0.5"},
            ):
                result = ActiveMarketUniverse(
                    EventStore(db),
                    Session([{"events": [{"id": "e1", "markets": markets}], "next_cursor": ""}]),
                ).refresh(target, candidate_market_limit=4)
            selected = set(target.read_text(encoding="utf-8").splitlines())
            self.assertEqual(result["candidate_market_count"], 4)
            self.assertEqual(result["exploration_market_count"], 2)
            self.assertTrue({"t0a", "t0b", "t1a", "t1b"}.issubset(selected))
            self.assertEqual(len(selected), 8)


if __name__ == "__main__":
    unittest.main()
