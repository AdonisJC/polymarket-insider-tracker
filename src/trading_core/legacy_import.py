"""Evidence-preserving importer for the legacy cache.

Legacy rows are marked as historical backfills.  Their ingestion time is now,
so they cannot accidentally masquerade as point-in-time data in an old replay.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
from typing import Any

from .contracts import CanonicalEvent, stable_id, utc_now
from .event_store import EventStore


def _timestamp(value: Any) -> datetime:
    try:
        return datetime.fromtimestamp(int(value), tz=timezone.utc)
    except (TypeError, ValueError, OSError):
        return datetime.fromtimestamp(0, tz=timezone.utc)


class LegacyCacheImporter:
    def __init__(self, event_store: EventStore):
        self.event_store = event_store

    def import_cache(self, cache_path: str | Path, *, batch_size: int = 1000) -> dict[str, int]:
        source = sqlite3.connect(Path(cache_path))
        source.row_factory = sqlite3.Row
        counts: dict[str, int] = {}
        try:
            tables = {
                row[0]
                for row in source.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            if "onchain_order_fills" in tables:
                counts["onchain_order_fills"] = self._import_onchain(source, batch_size)
            for table in ("global_trades", "activity_trades", "closed_positions"):
                if table in tables:
                    counts[table] = self._import_record_table(source, table, batch_size)
        finally:
            source.close()
        return counts

    def _import_onchain(self, source: sqlite3.Connection, batch_size: int) -> int:
        now = utc_now()
        imported = 0
        cursor = source.execute("SELECT * FROM onchain_order_fills ORDER BY block_number, log_index")
        while True:
            rows = cursor.fetchmany(batch_size)
            if not rows:
                break
            events = []
            for row in rows:
                payload = dict(row)
                event_time = _timestamp(row["timestamp"])
                source_id = str(row["record_id"] or f"{row['transaction_hash']}:{row['log_index']}")
                side = str(row["side"] or "").upper()
                events.append(
                    CanonicalEvent(
                        event_id=stable_id("event", {"source": "legacy_polygon", "id": source_id}),
                        source="legacy_polygon",
                        source_id=source_id,
                        event_time=event_time,
                        available_at=now,
                        ingested_at=now,
                        event_type="ORDER_FILLED",
                        market_id="",
                        token_id=str(row["asset_id"] or ""),
                        actor=str(row["trader"] or "").lower(),
                        actor_role="legacy_decoder_trader",
                        economic_side=side if side in {"BUY", "SELL"} else "",
                        shares=float(row["size"] or 0),
                        notional_usdc=float(row["usdc_size"] or 0),
                        price=float(row["price"]) if row["price"] is not None else None,
                        block_number=int(row["block_number"]),
                        tx_hash=str(row["transaction_hash"] or ""),
                        log_index=int(row["log_index"]),
                        normalizer_version="legacy-import-v1",
                        quality="historical_backfill_non_point_in_time",
                        payload=payload,
                    )
                )
            imported += sum(result.inserted for result in self.event_store.append_many(events))
        return imported

    def _import_record_table(self, source: sqlite3.Connection, table: str, batch_size: int) -> int:
        now = utc_now()
        imported = 0
        cursor = source.execute(f"SELECT * FROM {table} ORDER BY timestamp, record_id")
        while True:
            rows = cursor.fetchmany(batch_size)
            if not rows:
                break
            events = []
            for row in rows:
                payload = json.loads(row["payload_json"] or "{}")
                event_time = _timestamp(row["timestamp"])
                source_id = str(row["record_id"])
                events.append(
                    CanonicalEvent(
                        event_id=stable_id("event", {"source": f"legacy_{table}", "id": source_id}),
                        source=f"legacy_{table}",
                        source_id=source_id,
                        event_time=event_time,
                        available_at=now,
                        ingested_at=now,
                        event_type=table.upper(),
                        market_id=str(payload.get("conditionId") or payload.get("slug") or ""),
                        token_id=str(payload.get("asset") or ""),
                        actor=str(row["address"] or "").lower(),
                        economic_side=str(payload.get("side") or "").upper(),
                        shares=float(payload.get("size") or 0),
                        notional_usdc=float(payload.get("usdcSize") or 0),
                        price=float(payload["price"]) if payload.get("price") is not None else None,
                        normalizer_version="legacy-import-v1",
                        quality="historical_backfill_non_point_in_time",
                        payload=payload,
                    )
                )
            imported += sum(result.inserted for result in self.event_store.append_many(events))
        return imported
