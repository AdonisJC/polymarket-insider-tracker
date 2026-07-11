from datetime import datetime, timezone
from pathlib import Path
import tempfile
import unittest

from trading_core.config import CoreConfig
from trading_core.contracts import CanonicalEvent, ExecutionMode
from trading_core.database import TradingCoreDB
from trading_core.event_store import EventStore
from trading_core.polymarket_api import SourceCoverageError
from trading_core.shadow_worker import ShadowDecisionWorker


class TradingCoreWorkerTests(unittest.TestCase):
    def test_rowid_cursor_does_not_reprocess_ignored_trade(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "core.sqlite3")
            db.migrate()
            now = datetime.now(timezone.utc)
            EventStore(db).append(
                CanonicalEvent(
                    event_id="hash-like-id-z",
                    source="polygon_order_filled",
                    source_id="trade-1",
                    event_time=now,
                    available_at=now,
                    ingested_at=now,
                    event_type="ORDER_FILLED",
                    market_id="m1",
                    token_id="t1",
                    actor="0xwallet",
                    economic_side="SELL",
                    shares=1,
                    notional_usdc=0.5,
                    price=0.5,
                )
            )
            worker = ShadowDecisionWorker(
                db,
                CoreConfig(mode=ExecutionMode.SHADOW),
                minimum_source_notional_usdc=500,
            )
            first = worker.run_once()
            second = worker.run_once()
            self.assertEqual(first["seen"], 1)
            self.assertEqual(first["abstained"], 1)
            self.assertEqual(second["seen"], 0)

    def test_non_executable_book_is_abstention_not_worker_error(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "core.sqlite3")
            db.migrate()
            now = datetime.now(timezone.utc)
            EventStore(db).append(
                CanonicalEvent(
                    event_id="eligible-event",
                    source="polygon_order_filled",
                    source_id="eligible-trade",
                    event_time=now,
                    available_at=now,
                    ingested_at=now,
                    event_type="ORDER_FILLED",
                    market_id="m1",
                    token_id="t1",
                    actor="0xwallet",
                    economic_side="BUY",
                    shares=1000,
                    notional_usdc=500,
                    price=0.5,
                )
            )
            worker = ShadowDecisionWorker(db, CoreConfig(mode=ExecutionMode.SHADOW))

            def unavailable(*args, **kwargs):
                raise SourceCoverageError("CLOB book is missing executable two-sided depth")

            worker._evaluate_row = unavailable
            result = worker.run_once()
            self.assertEqual(result["errors"], 0)
            self.assertEqual(result["abstained"], 1)

    def test_token_outside_active_universe_is_not_actionable(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "core.sqlite3")
            db.migrate()
            now = datetime.now(timezone.utc)
            EventStore(db).append(
                CanonicalEvent(
                    event_id="inactive-event", source="polygon_order_filled",
                    source_id="inactive-trade", event_time=now, available_at=now,
                    ingested_at=now, event_type="ORDER_FILLED", market_id="m1",
                    token_id="inactive", actor="0xwallet", economic_side="BUY",
                    shares=1000, notional_usdc=500, price=0.5,
                )
            )
            worker = ShadowDecisionWorker(
                db,
                CoreConfig(mode=ExecutionMode.SHADOW),
                allowed_token_ids={"active"},
            )
            result = worker.run_once()
            self.assertEqual(result["errors"], 0)
            self.assertEqual(result["abstained"], 1)


if __name__ == "__main__":
    unittest.main()
