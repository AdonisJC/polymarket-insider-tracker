"""Incremental bridge from the confirmed Polygon cache into canonical facts."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sqlite3
from typing import Any, Mapping

from .contracts import CanonicalEvent, parse_utc, stable_id, utc_now
from .database import TradingCoreDB
from .event_store import EventStore


def _event_time(value: Any) -> datetime:
    try:
        return datetime.fromtimestamp(int(value), tz=timezone.utc)
    except (TypeError, ValueError, OSError):
        return datetime.fromtimestamp(0, tz=timezone.utc)


def _opposite(side: str) -> str:
    return "SELL" if side == "BUY" else "BUY" if side == "SELL" else ""


class OnchainCacheBridge:
    CURSOR_NAME = "onchain_cache_bridge_v1"

    def __init__(self, db: TradingCoreDB, cache_path: str | Path):
        self.db = db
        self.events = EventStore(db)
        self.cache_path = Path(cache_path)

    def run(
        self,
        *,
        limit: int = 10_000,
        bootstrap_seconds: int = 900,
        minimum_notional_usdc: float = 100.0,
        observed_at: datetime | None = None,
    ) -> Mapping[str, Any]:
        observed_at = observed_at or utc_now()
        limit = max(1, int(limit))
        bootstrap_seconds = max(300, int(bootstrap_seconds))
        minimum_notional_usdc = max(0.0, float(minimum_notional_usdc))
        source = sqlite3.connect(self.cache_path)
        source.row_factory = sqlite3.Row
        try:
            self._validate(source)
            block, log_index, record_id = self._cursor()
            if block < 0:
                rows = source.execute(
                    """
                    SELECT f.*,m.market_slug,m.market_title,m.outcome,m.condition_id
                      FROM onchain_order_fills f
                      LEFT JOIN token_market_map m ON m.asset_id=f.asset_id
                     WHERE f.timestamp >= ? AND f.usdc_size >= ?
                     ORDER BY f.block_number,f.log_index,f.record_id
                     LIMIT ?
                    """,
                    (
                        int((observed_at - timedelta(seconds=bootstrap_seconds)).timestamp()),
                        minimum_notional_usdc,
                        limit + 1,
                    ),
                ).fetchall()
            else:
                rows = source.execute(
                    """
                SELECT f.*,m.market_slug,m.market_title,m.outcome,m.condition_id
                  FROM onchain_order_fills f
                  LEFT JOIN token_market_map m ON m.asset_id=f.asset_id
                 WHERE f.usdc_size >= ? AND (
                       f.block_number > ?
                    OR (f.block_number=? AND f.log_index > ?)
                    OR (f.block_number=? AND f.log_index=? AND f.record_id > ?))
                 ORDER BY f.block_number,f.log_index,f.record_id
                 LIMIT ?
                """,
                    (
                        minimum_notional_usdc,
                        block,
                        block,
                        log_index,
                        block,
                        log_index,
                        record_id,
                        limit + 1,
                    ),
                ).fetchall()
            caught_up = len(rows) <= limit
            rows = rows[:limit]
            state = source.execute(
                "SELECT value,updated_at FROM onchain_indexer_state WHERE name='onchain:last_scanned_block'"
            ).fetchone()
            total_rows = source.execute(
                "SELECT COUNT(*) FROM onchain_order_fills WHERE usdc_size >= ?",
                (minimum_notional_usdc,),
            ).fetchone()[0]
        finally:
            source.close()

        events = []
        ignored = {
            value.strip().lower()
            for value in os.getenv("POLYMARKET_ONCHAIN_EXCHANGE_ADDRESSES", "").split(",")
            if value.strip()
        }
        for row in rows:
            ignored.add(str(row["exchange_address"] or "").lower())
            maker = str(row["maker"] or "").lower()
            taker = str(row["taker"] or "").lower()
            maker_side = str(row["side"] or "").upper()
            for actor, role, side in (
                (maker, "maker", maker_side),
                (taker, "taker", _opposite(maker_side)),
            ):
                if not actor or actor in ignored or side not in {"BUY", "SELL"}:
                    continue
                source_id = f"{row['record_id']}:{role}:{actor}"
                payload = {
                    "record_id": str(row["record_id"]),
                    "exchange_address": str(row["exchange_address"] or ""),
                    "maker": maker,
                    "taker": taker,
                    "actor_role": role,
                    "market_slug": str(row["market_slug"] or ""),
                    "market_title": str(row["market_title"] or ""),
                    "outcome": str(row["outcome"] or ""),
                    "confirmed_cache": True,
                }
                events.append(
                    CanonicalEvent(
                        event_id=stable_id("event", {"source": "polygon_order_filled", "source_id": source_id}),
                        source="polygon_order_filled",
                        source_id=source_id,
                        event_time=_event_time(row["timestamp"]),
                        available_at=observed_at,
                        ingested_at=observed_at,
                        event_type="ORDER_FILLED",
                        market_id=str(row["condition_id"] or row["market_slug"] or ""),
                        token_id=str(row["asset_id"] or ""),
                        actor=actor,
                        actor_role=role,
                        economic_side=side,
                        shares=max(0.0, float(row["size"] or 0)),
                        notional_usdc=max(0.0, float(row["usdc_size"] or 0)),
                        price=float(row["price"]) if row["price"] is not None else None,
                        block_number=int(row["block_number"]),
                        tx_hash=str(row["transaction_hash"] or ""),
                        log_index=int(row["log_index"]),
                        normalizer_version="polygon-cache-bridge-v1",
                        quality="confirmed_chain_cache",
                        payload=payload,
                    )
                )
        inserted = sum(result.inserted for result in self.events.append_many(events))
        if rows:
            last = rows[-1]
            self._set_cursor(int(last["block_number"]), int(last["log_index"]), str(last["record_id"]))

        state_age = None
        complete = False
        scanned_block = ""
        if state is not None:
            state_age = max(0.0, observed_at.timestamp() - int(state["updated_at"]))
            complete = state_age <= 180 and caught_up
            scanned_block = str(state["value"])
        conn = self.db.connect()
        try:
            existing = conn.execute(
                "SELECT covered_from FROM source_watermark WHERE source='polygon_order_filled' AND stream='confirmed_fills'"
            ).fetchone()
        finally:
            conn.close()
        covered_from = (
            parse_utc(str(existing["covered_from"]))
            if existing is not None
            else observed_at - timedelta(seconds=bootstrap_seconds)
        )
        self.events.record_watermark(
            source="polygon_order_filled",
            stream="confirmed_fills",
            covered_from=covered_from,
            covered_until=observed_at,
            observed_count=int(total_rows),
            cursor=scanned_block,
            complete=complete,
            checked_at=observed_at,
            details={
                "cache_path": str(self.cache_path),
                "state_age_seconds": state_age,
                "new_cache_rows": len(rows),
                "new_canonical_events": inserted,
                "bootstrap_seconds": bootstrap_seconds,
                "minimum_notional_usdc": minimum_notional_usdc,
                "caught_up": caught_up,
            },
        )
        return {
            "cache_rows_seen": len(rows),
            "canonical_events_inserted": inserted,
            "confirmed_cache_complete": complete,
            "last_scanned_block": scanned_block,
            "caught_up": caught_up,
        }

    @staticmethod
    def _validate(source: sqlite3.Connection) -> None:
        tables = {row[0] for row in source.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        required = {"onchain_order_fills", "onchain_indexer_state", "token_market_map"}
        missing = required - tables
        if missing:
            raise RuntimeError(f"on-chain cache missing tables: {sorted(missing)}")

    def _cursor(self) -> tuple[int, int, str]:
        conn = self.db.connect()
        try:
            row = conn.execute(
                "SELECT cursor_value FROM worker_cursor WHERE worker_name=?",
                (self.CURSOR_NAME,),
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            return -1, -1, ""
        value = json.loads(str(row["cursor_value"]))
        return int(value["block"]), int(value["log_index"]), str(value["record_id"])

    def _set_cursor(self, block: int, log_index: int, record_id: str) -> None:
        value = json.dumps(
            {"block": block, "log_index": log_index, "record_id": record_id},
            sort_keys=True,
            separators=(",", ":"),
        )
        with self.db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO worker_cursor(worker_name,cursor_value,updated_at) VALUES(?,?,?)
                ON CONFLICT(worker_name) DO UPDATE SET
                    cursor_value=excluded.cursor_value,updated_at=excluded.updated_at
                """,
                (self.CURSOR_NAME, value, utc_now().isoformat()),
            )
