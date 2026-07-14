from datetime import datetime, timedelta, timezone
import argparse
from contextlib import redirect_stdout
import io
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from trading_core.database import TradingCoreDB
from trading_core.cli import command_backup_core, command_maintain_core
from trading_core.event_store import EventStore
from trading_core.maintenance import CoreMaintenance
from trading_core.sqlite_runtime import wal_reset_safe


NOW = datetime(2026, 7, 12, 10, 0, tzinfo=timezone.utc)


def state(*, available_at=NOW, bid=.4, ask=.6):
    return {
        "token_id": "token",
        "market_id": "market",
        "event_time": available_at.isoformat(),
        "available_at": available_at.isoformat(),
        "snapshot_at": NOW.isoformat(),
        "connection_epoch": (NOW - timedelta(seconds=1)).isoformat(),
        "tick_size": .01,
        "bids": [{"price": bid, "size": 10}],
        "asks": [{"price": ask, "size": 12}],
        "updated_at": available_at.isoformat(),
    }


class CoreMaintenanceTests(unittest.TestCase):
    def test_cli_maintenance_and_backup_use_requested_database(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = root / "core.sqlite3"
            TradingCoreDB(database).migrate()
            backup_dir = root / "backups"
            backup_dir.mkdir()
            stale_partial = backup_dir / ".trading-core-v2-old.sqlite3.partial-123"
            stale_partial.write_bytes(b"incomplete")
            output = io.StringIO()
            with redirect_stdout(output):
                self.assertEqual(
                    command_maintain_core(
                        argparse.Namespace(
                            db=str(database),
                            mid_retention_minutes=120,
                            inactive_book_retention_hours=24,
                        )
                    ),
                    0,
                )
                with patch.object(
                    TradingCoreDB,
                    "quick_check",
                    side_effect=AssertionError("backup report must reuse validated result"),
                ):
                    self.assertEqual(
                        command_backup_core(
                            argparse.Namespace(db=str(database), directory=str(backup_dir))
                        ),
                        0,
                    )
            self.assertEqual(len(list((root / "backups").glob("*.sqlite3"))), 1)
            self.assertFalse(stale_partial.exists())

    def test_book_state_is_upserted_and_mid_samples_are_second_bounded(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "core.sqlite3")
            store = EventStore(db)
            store.append_many_and_watermark(
                [], source="clob_market_ws", stream="market:test:0",
                covered_from=NOW - timedelta(seconds=1), covered_until=NOW,
                observed_count=1, checked_at=NOW, book_states=[state()],
            )
            store.append_many_with_book_state(
                [], [state(available_at=NOW + timedelta(milliseconds=500), bid=.42, ask=.62)],
            )
            conn = db.connect()
            try:
                current = conn.execute(
                    "SELECT bids_json,available_at FROM clob_book_state WHERE token_id='token'"
                ).fetchone()
                samples = conn.execute("SELECT COUNT(*) FROM clob_mid_sample").fetchone()[0]
            finally:
                conn.close()
            self.assertIn("0.42", current["bids_json"])
            self.assertEqual(samples, 1)

    def test_online_backup_is_complete_and_independent(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "core.sqlite3")
            db.migrate()
            target = root / "backups" / "core-copy.sqlite3"
            db.backup_to(target)
            self.assertTrue(target.exists())
            self.assertEqual(TradingCoreDB(target).quick_check(), "ok")

    def test_online_backup_compacts_freelist_instead_of_copying_hot_pages(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "core.sqlite3")
            db.migrate()
            conn = db.connect()
            try:
                conn.execute("CREATE TABLE backup_compaction_probe(payload TEXT NOT NULL)")
                conn.executemany(
                    "INSERT INTO backup_compaction_probe(payload) VALUES(?)",
                    (("x" * 4096,) for _ in range(512)),
                )
                conn.commit()
                conn.execute("DELETE FROM backup_compaction_probe")
                conn.commit()
                source_pages = int(conn.execute("PRAGMA page_count").fetchone()[0])
                self.assertGreater(int(conn.execute("PRAGMA freelist_count").fetchone()[0]), 0)
            finally:
                conn.close()

            target = root / "backups" / "compact.sqlite3"
            db.backup_to(target)
            backup = sqlite3.connect(target)
            try:
                target_pages = int(backup.execute("PRAGMA page_count").fetchone()[0])
            finally:
                backup.close()
            self.assertLess(target_pages, source_pages)

    def test_wal_runtime_policy_accepts_only_fixed_lines(self):
        self.assertFalse(wal_reset_safe("3.37.2"))
        self.assertFalse(wal_reset_safe("3.50.6"))
        self.assertTrue(wal_reset_safe("3.44.6"))
        self.assertTrue(wal_reset_safe("3.50.7"))
        self.assertTrue(wal_reset_safe("3.51.3"))
        self.assertTrue(wal_reset_safe("3.53.3"))


if __name__ == "__main__":
    unittest.main()
