from pathlib import Path
import sqlite3
import tempfile
import unittest

from trading_core.database import MIGRATIONS, TradingCoreDB


class TradingCoreDatabaseMigrationTests(unittest.TestCase):
    @staticmethod
    def _install_pre_r20_schema(path: Path) -> None:
        conn = sqlite3.connect(path)
        try:
            pre_r20 = []
            for sql in MIGRATIONS:
                if "maker metric evidence versioning" in sql:
                    break
                pre_r20.append(sql)
            for version, sql in enumerate(pre_r20, start=1):
                conn.executescript(sql)
                conn.execute(
                    "INSERT OR IGNORE INTO core_schema_version(version,applied_at) VALUES(?,datetime('now'))",
                    (version,),
                )
                conn.commit()
        finally:
            conn.close()

    def test_real_pre_r20_schema_and_partial_upgrade_are_repeatable(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "r19.sqlite3"
            self._install_pre_r20_schema(path)
            conn = sqlite3.connect(path)
            try:
                old_columns = {
                    str(row[1]) for row in conn.execute("PRAGMA table_info(maker_metric_snapshot)")
                }
                self.assertNotIn("strategy_version", old_columns)
                self.assertNotIn("data_quality_version", old_columns)
                # Model an interrupted first attempt after only one ALTER.
                conn.execute(
                    """ALTER TABLE maker_metric_snapshot ADD COLUMN
                       strategy_version TEXT NOT NULL DEFAULT 'legacy-unversioned'"""
                )
                conn.execute(
                    """ALTER TABLE maker_order ADD COLUMN
                       data_quality_version TEXT NOT NULL DEFAULT 'legacy-unversioned'"""
                )
                conn.execute(
                    """ALTER TABLE maker_fill ADD COLUMN
                       strategy_version TEXT NOT NULL DEFAULT 'legacy-unversioned'"""
                )
                conn.commit()
            finally:
                conn.close()

            db = TradingCoreDB(path)
            db.migrate()
            db.migrate()

            conn = db.connect()
            try:
                columns = {
                    str(row[1]) for row in conn.execute("PRAGMA table_info(maker_metric_snapshot)")
                }
                indexes = {
                    str(row[1]) for row in conn.execute("PRAGMA index_list(maker_metric_snapshot)")
                }
                order_columns = {
                    str(row[1]) for row in conn.execute("PRAGMA table_info(maker_order)")
                }
                fill_columns = {
                    str(row[1]) for row in conn.execute("PRAGMA table_info(maker_fill)")
                }
                tables = {
                    str(row[0]) for row in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    )
                }
                migration_rows = conn.execute(
                    "SELECT COUNT(*) FROM core_schema_version WHERE version=?",
                    (len(MIGRATIONS),),
                ).fetchone()[0]
            finally:
                conn.close()
            self.assertIn("strategy_version", columns)
            self.assertIn("data_quality_version", columns)
            self.assertIn("idx_maker_metric_strategy_time", indexes)
            self.assertIn("data_quality_version", order_columns)
            self.assertIn("strategy_version", fill_columns)
            self.assertIn("data_quality_version", fill_columns)
            self.assertIn("maker_inventory_versioned", tables)
            self.assertIn("maker_evidence_observation", tables)
            self.assertEqual(migration_rows, 1)


if __name__ == "__main__":
    unittest.main()
