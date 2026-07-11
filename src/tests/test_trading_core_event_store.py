"""Contract tests for the append-only canonical event store."""

from datetime import datetime, timedelta, timezone
import os
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from trading_core.contracts import CanonicalEvent
from trading_core.database import TradingCoreDB
from trading_core.event_store import (
    EventConflictError,
    EventStore,
    WatermarkRegressionError,
)


UTC = timezone.utc
T0 = datetime(2026, 1, 1, tzinfo=UTC)


def event(
    event_id: str,
    *,
    source_id: str | None = None,
    event_time: datetime = T0,
    available_at: datetime | None = None,
    ingested_at: datetime | None = None,
    payload=None,
) -> CanonicalEvent:
    available_at = available_at or event_time
    ingested_at = ingested_at or available_at
    return CanonicalEvent(
        event_id=event_id,
        source="clob",
        source_id=source_id or event_id,
        event_time=event_time,
        available_at=available_at,
        ingested_at=ingested_at,
        event_type="TRADE",
        market_id="market-1",
        token_id="token-1",
        economic_side="BUY",
        shares=10,
        notional_usdc=4,
        price=0.4,
        payload=payload or {"raw": event_id},
    )


class TestEventStore(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = TradingCoreDB(os.path.join(self.tmp.name, "core.sqlite"))
        self.store = EventStore(self.db)

    def tearDown(self):
        self.tmp.cleanup()

    def test_append_is_idempotent_but_conflicting_identity_is_rejected(self):
        original = event("evt-1")
        self.assertTrue(self.store.append(original).inserted)
        self.assertFalse(self.store.append(original).inserted)

        with self.assertRaises(EventConflictError):
            self.store.append(event("evt-1", payload={"changed": True}))
        with self.assertRaises(EventConflictError):
            self.store.append(event("different-id", source_id="evt-1"))

        conn = self.db.connect()
        try:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM canonical_event").fetchone()[0], 1)
        finally:
            conn.close()

    def test_replayed_fact_keeps_first_observation_time(self):
        first = event(
            "evt-replay",
            available_at=T0 + timedelta(seconds=1),
            ingested_at=T0 + timedelta(seconds=1),
        )
        replay = event(
            "evt-replay",
            available_at=T0 + timedelta(minutes=5),
            ingested_at=T0 + timedelta(minutes=5),
        )
        self.assertTrue(self.store.append(first).inserted)
        result = self.store.append(replay)
        self.assertFalse(result.inserted)
        self.assertEqual(result.event.available_at, first.available_at)
        self.assertEqual(result.event.ingested_at, first.ingested_at)

    def test_content_addressed_snapshot_repoll_is_idempotent(self):
        first = event("snapshot-1", event_time=T0)
        first = CanonicalEvent(
            **{
                name: getattr(first, name)
                for name in first.__dataclass_fields__
                if name not in {"event_type"}
            },
            event_type="MARKET_METADATA_SNAPSHOT",
        )
        later = CanonicalEvent(
            **{
                name: getattr(first, name)
                for name in first.__dataclass_fields__
                if name not in {"event_time", "available_at", "ingested_at"}
            },
            event_time=T0 + timedelta(minutes=5),
            available_at=T0 + timedelta(minutes=5),
            ingested_at=T0 + timedelta(minutes=5),
        )
        self.assertTrue(self.store.append(first).inserted)
        self.assertFalse(self.store.append(later).inserted)

    def test_canonical_rows_cannot_be_updated_or_deleted_even_with_raw_sql(self):
        self.store.append(event("evt-immutable"))
        for sql in (
            "UPDATE canonical_event SET quality='changed' WHERE event_id='evt-immutable'",
            "DELETE FROM canonical_event WHERE event_id='evt-immutable'",
        ):
            conn = self.db.connect()
            try:
                with self.assertRaises(sqlite3.IntegrityError):
                    conn.execute(sql)
            finally:
                conn.close()

    def test_point_in_time_query_uses_availability_and_ingestion_not_event_time(self):
        immediate = event("early", event_time=T0)
        late = event(
            "late",
            event_time=T0 - timedelta(days=10),
            available_at=T0 + timedelta(hours=1),
            ingested_at=T0 + timedelta(hours=2),
        )
        self.store.append_many([immediate, late])

        self.assertEqual(
            [row.event_id for row in self.store.events_as_of(T0 + timedelta(minutes=30))],
            ["early"],
        )
        # available_at alone is insufficient: ingestion also gates visibility.
        self.assertEqual(
            [row.event_id for row in self.store.events_as_of(T0 + timedelta(hours=1, minutes=30))],
            ["early"],
        )
        self.assertEqual(
            {row.event_id for row in self.store.events_as_of(T0 + timedelta(hours=2))},
            {"early", "late"},
        )

    def test_watermarks_keep_append_only_history_and_reject_regression(self):
        first = self.store.record_watermark(
            source="polygon", stream="fills", covered_from=T0,
            covered_until=T0 + timedelta(hours=1), observed_count=12,
            cursor="100", complete=True, checked_at=T0 + timedelta(hours=1, minutes=1),
        )
        second = self.store.record_watermark(
            source="polygon", stream="fills", covered_from=T0,
            covered_until=T0 + timedelta(hours=2), observed_count=20,
            cursor="200", complete=True, checked_at=T0 + timedelta(hours=2, minutes=1),
        )
        self.assertEqual(
            self.store.watermark_as_of(
                "polygon", "fills", T0 + timedelta(hours=1, minutes=30)
            ).watermark_id,
            first.watermark_id,
        )
        self.assertEqual(
            self.store.watermark_as_of(
                "polygon", "fills", T0 + timedelta(hours=3)
            ).watermark_id,
            second.watermark_id,
        )
        with self.assertRaises(WatermarkRegressionError):
            self.store.record_watermark(
                source="polygon", stream="fills", covered_from=T0,
                covered_until=T0 + timedelta(minutes=90), observed_count=15,
                checked_at=T0 + timedelta(hours=3),
            )

        conn = self.db.connect()
        try:
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM source_watermark_history").fetchone()[0],
                2,
            )
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute("DELETE FROM source_watermark_history")
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main()
