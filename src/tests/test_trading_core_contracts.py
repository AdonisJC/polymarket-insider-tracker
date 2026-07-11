from __future__ import annotations

from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import tempfile
import unittest

from trading_core.config import CoreConfig
from trading_core.contracts import CanonicalEvent, ContractError, ExecutionMode, assert_point_in_time
from trading_core.database import TradingCoreDB
from trading_core.feature_store import FeatureStore


UTC = timezone.utc


class TradingCoreContractTests(unittest.TestCase):
    def test_naive_time_is_rejected(self):
        now = datetime.now(UTC)
        with self.assertRaises(ContractError):
            CanonicalEvent(
                event_id="e1",
                source="test",
                source_id="1",
                event_time=now.replace(tzinfo=None),
                available_at=now,
                ingested_at=now,
                event_type="TRADE",
            )

    def test_future_information_is_rejected(self):
        now = datetime.now(UTC)
        event = CanonicalEvent(
            event_id="e1",
            source="test",
            source_id="1",
            event_time=now,
            available_at=now + timedelta(seconds=2),
            ingested_at=now + timedelta(seconds=3),
            event_type="TRADE",
        )
        with self.assertRaises(ContractError):
            assert_point_in_time(event, now + timedelta(seconds=1))

    def test_live_mode_needs_static_live_gate(self):
        config = CoreConfig(mode=ExecutionMode.LIVE, live_enabled=False)
        with self.assertRaises(ContractError):
            config.validate()

    def test_schema_and_feature_snapshot_are_replayable(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "core.sqlite3")
            db.migrate()
            self.assertEqual(db.quick_check(), "ok")
            store = FeatureStore(db)
            now = datetime.now(UTC)
            first = store.create_snapshot(
                as_of=now,
                market_id="m1",
                token_id="t1",
                feature_version="v1",
                event_ids=(),
                features={"signal_age": 2.0},
            )
            second = store.create_snapshot(
                as_of=now,
                market_id="m1",
                token_id="t1",
                feature_version="v1",
                event_ids=(),
                features={"signal_age": 2.0},
            )
            self.assertEqual(first, second)


if __name__ == "__main__":
    unittest.main()
