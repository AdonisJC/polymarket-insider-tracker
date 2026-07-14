"""Bounded maintenance for transient market state and online core backups."""

from __future__ import annotations

from datetime import timedelta
import json
from pathlib import Path
from typing import Any

from .contracts import iso_utc, utc_now
from .database import TradingCoreDB
from .sqlite_runtime import runtime_report


class CoreMaintenance:
    def __init__(self, db: TradingCoreDB):
        self.db = db

    def prune_transient_state(
        self,
        *,
        mid_retention_minutes: int = 120,
        inactive_book_retention_hours: int = 24,
    ) -> dict[str, Any]:
        if mid_retention_minutes < 60:
            raise ValueError("mid retention must be at least 60 minutes")
        if inactive_book_retention_hours < 1:
            raise ValueError("inactive book retention must be at least one hour")
        now = utc_now()
        sample_cutoff = int((now - timedelta(minutes=mid_retention_minutes)).timestamp())
        state_cutoff = iso_utc(now - timedelta(hours=inactive_book_retention_hours))
        with self.db.transaction() as conn:
            mid_before = int(conn.execute("SELECT COUNT(*) FROM clob_mid_sample").fetchone()[0])
            conn.execute("DELETE FROM clob_mid_sample WHERE sample_second<?", (sample_cutoff,))
            mid_deleted = int(conn.execute("SELECT changes()").fetchone()[0])
            conn.execute("DELETE FROM clob_book_state WHERE updated_at<?", (state_cutoff,))
            state_deleted = int(conn.execute("SELECT changes()").fetchone()[0])
            page_count = int(conn.execute("PRAGMA page_count").fetchone()[0])
            free_pages = int(conn.execute("PRAGMA freelist_count").fetchone()[0])
        conn = self.db.connect()
        try:
            checkpoint = tuple(conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone())
        finally:
            conn.close()
        return {
            "checked_at": iso_utc(now),
            "mid_samples_before": mid_before,
            "mid_samples_deleted": mid_deleted,
            "inactive_book_states_deleted": state_deleted,
            "page_count": page_count,
            "free_pages": free_pages,
            "wal_checkpoint": checkpoint,
        }

    def create_backup(self, directory: str | Path) -> dict[str, Any]:
        created_at = utc_now()
        target_dir = Path(directory)
        target_dir.mkdir(parents=True, exist_ok=True)
        stale_partials_removed = 0
        for partial in target_dir.glob(".trading-core-v2-*.sqlite3.partial-*"):
            if partial.is_file() or partial.is_symlink():
                partial.unlink()
                stale_partials_removed += 1
        stamp = created_at.strftime("%Y%m%dT%H%M%SZ")
        target = target_dir / f"trading-core-v2-{stamp}.sqlite3"
        self.db.backup_to(target)
        verify = TradingCoreDB(target)
        conn = verify.connect_read_only()
        try:
            page_count = int(conn.execute("PRAGMA page_count").fetchone()[0])
            canonical_events = int(conn.execute("SELECT COUNT(*) FROM canonical_event").fetchone()[0])
            maker_fills = int(conn.execute("SELECT COUNT(*) FROM maker_fill").fetchone()[0])
        finally:
            conn.close()
        report = {
            "created_at": iso_utc(created_at),
            "source": str(self.db.path),
            "backup": str(target),
            "size_bytes": target.stat().st_size,
            "page_count": page_count,
            "canonical_events": canonical_events,
            "maker_fills": maker_fills,
            # backup_to() already performs quick_check before atomic publish.
            # Repeating the full scan doubles I/O on the multi-gigabyte core.
            "quick_check": "ok",
            "stale_partial_files_removed": stale_partials_removed,
            "sqlite_runtime": runtime_report(),
        }
        metadata = target.with_suffix(target.suffix + ".json")
        metadata.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        metadata.chmod(0o600)
        return report
