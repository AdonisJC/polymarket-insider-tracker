"""Append-only canonical event storage with point-in-time visibility.

The store deliberately distinguishes an event's economic time from the time at
which it became available to the system.  Backtests must query by
``available_at`` *and* ``ingested_at`` so late-arriving facts cannot leak into
an earlier decision.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import json
import sqlite3
from typing import Any, Iterable, Mapping

from .contracts import (
    CanonicalEvent,
    ContractError,
    iso_utc,
    parse_utc,
    stable_id,
    stable_json,
)
from .database import TradingCoreDB


class EventConflictError(ContractError):
    """A deduplication identity was reused for different immutable facts."""


class WatermarkRegressionError(ContractError):
    """A source attempted to move its verified coverage backwards."""


@dataclass(frozen=True, slots=True)
class AppendResult:
    event: CanonicalEvent
    inserted: bool


@dataclass(frozen=True, slots=True)
class CoverageWatermark:
    watermark_id: str
    source: str
    stream: str
    covered_from: datetime
    covered_until: datetime
    observed_count: int
    cursor: str
    complete: bool
    checked_at: datetime
    details: Mapping[str, Any]


_EVENT_COLUMNS = (
    "event_id", "source", "source_id", "event_type", "event_time",
    "available_at", "ingested_at", "market_id", "token_id", "actor",
    "actor_role", "economic_side", "shares", "notional_usdc", "price",
    "block_number", "tx_hash", "log_index", "normalizer_version", "quality",
    "payload_json", "schema_version",
)


def _event_content(event: CanonicalEvent) -> dict[str, Any]:
    """Return the canonical representation used for conflict detection."""
    return {
        "event_id": event.event_id,
        "source": event.source,
        "source_id": event.source_id,
        "event_type": event.event_type,
        "event_time": iso_utc(event.event_time),
        "available_at": iso_utc(event.available_at),
        "ingested_at": iso_utc(event.ingested_at),
        "market_id": event.market_id,
        "token_id": event.token_id,
        "actor": event.actor,
        "actor_role": event.actor_role,
        "economic_side": event.economic_side,
        "shares": float(event.shares),
        "notional_usdc": float(event.notional_usdc),
        "price": None if event.price is None else float(event.price),
        "block_number": event.block_number,
        "tx_hash": event.tx_hash,
        "log_index": event.log_index,
        "normalizer_version": event.normalizer_version,
        "quality": event.quality,
        "payload": dict(event.payload),
        "schema_version": event.schema_version,
    }


def _source_fact_content(event: CanonicalEvent) -> dict[str, Any]:
    """Canonical source fact, excluding first-observation provenance.

    A reconnect may replay byte-equivalent source data at a later wall-clock
    time.  That is the same immutable fact, not a correction.  The stored row
    keeps the original conservative availability/ingestion timestamps.
    """
    content = _event_content(event)
    if event.event_type in {"MARKET_METADATA_SNAPSHOT", "ACCOUNT_POSITION"} or (
        event.source == "clob_market_rest" and event.event_type == "MARKET_RESOLVED"
    ):
        # For content-addressed snapshots, event_time is the poll time.  The
        # watermark proves later re-observation; identical content must not
        # create another fact or conflict with the first observation.  The
        # REST resolution is likewise terminal state observed by polling; its
        # first availability remains stored even if two operators race.
        content.pop("event_time")
    content.pop("available_at")
    content.pop("ingested_at")
    return content


def _row_to_event(row: sqlite3.Row) -> CanonicalEvent:
    return CanonicalEvent(
        event_id=row["event_id"],
        source=row["source"],
        source_id=row["source_id"],
        event_type=row["event_type"],
        event_time=parse_utc(row["event_time"]),
        available_at=parse_utc(row["available_at"]),
        ingested_at=parse_utc(row["ingested_at"]),
        market_id=row["market_id"],
        token_id=row["token_id"],
        actor=row["actor"],
        actor_role=row["actor_role"],
        economic_side=row["economic_side"],
        shares=float(row["shares"]),
        notional_usdc=float(row["notional_usdc"]),
        price=None if row["price"] is None else float(row["price"]),
        block_number=row["block_number"],
        tx_hash=row["tx_hash"],
        log_index=row["log_index"],
        normalizer_version=row["normalizer_version"],
        quality=row["quality"],
        payload=json.loads(row["payload_json"]),
        schema_version=int(row["schema_version"]),
    )


class EventStore:
    """Canonical event repository backed by :class:`TradingCoreDB`.

    Public protocol:

    * ``append`` / ``append_many`` are idempotent for equivalent source facts;
      reconnect-time differences retain the first observation timestamps.
    * a reused event or source identity with different content is a conflict.
    * ``events_as_of`` exposes only facts available and ingested by that time.
    * watermark history is append-only even though ``source_watermark`` keeps a
      convenient latest-value projection.
    """

    def __init__(self, db: TradingCoreDB, *, migrate: bool = True):
        self.db = db
        if migrate:
            self.db.migrate()
        self._install_guards()

    def _install_guards(self) -> None:
        with self.db.transaction() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS source_watermark_history (
                    watermark_id TEXT PRIMARY KEY,
                    source TEXT NOT NULL,
                    stream TEXT NOT NULL,
                    covered_from TEXT NOT NULL,
                    covered_until TEXT NOT NULL,
                    observed_count INTEGER NOT NULL CHECK(observed_count >= 0),
                    cursor TEXT NOT NULL DEFAULT '',
                    complete INTEGER NOT NULL CHECK(complete IN (0, 1)),
                    checked_at TEXT NOT NULL,
                    details_json TEXT NOT NULL DEFAULT '{}'
                );
                CREATE INDEX IF NOT EXISTS idx_watermark_history_asof
                    ON source_watermark_history(source, stream, checked_at, covered_until);

                CREATE TRIGGER IF NOT EXISTS canonical_event_no_update
                BEFORE UPDATE ON canonical_event BEGIN
                    SELECT RAISE(ABORT, 'canonical_event is append-only');
                END;
                CREATE TRIGGER IF NOT EXISTS canonical_event_no_delete
                BEFORE DELETE ON canonical_event BEGIN
                    SELECT RAISE(ABORT, 'canonical_event is append-only');
                END;
                CREATE TRIGGER IF NOT EXISTS watermark_history_no_update
                BEFORE UPDATE ON source_watermark_history BEGIN
                    SELECT RAISE(ABORT, 'watermark history is append-only');
                END;
                CREATE TRIGGER IF NOT EXISTS watermark_history_no_delete
                BEFORE DELETE ON source_watermark_history BEGIN
                    SELECT RAISE(ABORT, 'watermark history is append-only');
                END;
                """
            )

    @staticmethod
    def _insert_event(conn: sqlite3.Connection, event: CanonicalEvent) -> AppendResult:
        content = _event_content(event)
        values = (
            event.event_id, event.source, event.source_id, event.event_type,
            iso_utc(event.event_time), iso_utc(event.available_at), iso_utc(event.ingested_at),
            event.market_id, event.token_id, event.actor, event.actor_role,
            event.economic_side, event.shares, event.notional_usdc, event.price,
            event.block_number, event.tx_hash, event.log_index, event.normalizer_version,
            event.quality, stable_json(dict(event.payload)), event.schema_version,
        )
        try:
            conn.execute(
                f"INSERT INTO canonical_event({','.join(_EVENT_COLUMNS)}) "
                f"VALUES({','.join('?' for _ in _EVENT_COLUMNS)})",
                values,
            )
            return AppendResult(event=event, inserted=True)
        except sqlite3.IntegrityError as exc:
            row = conn.execute(
                """SELECT * FROM canonical_event
                   WHERE event_id=? OR (source=? AND source_id=?)""",
                (event.event_id, event.source, event.source_id),
            ).fetchone()
            if row is None:
                raise
            existing = _row_to_event(row)
            if stable_json(_source_fact_content(existing)) != stable_json(
                _source_fact_content(event)
            ):
                raise EventConflictError(
                    f"immutable event identity conflicts with {existing.event_id}"
                ) from exc
            return AppendResult(event=existing, inserted=False)

    def append(self, event: CanonicalEvent) -> AppendResult:
        if not isinstance(event, CanonicalEvent):
            raise TypeError("event must be CanonicalEvent")
        with self.db.transaction() as conn:
            return self._insert_event(conn, event)

    def append_many(self, events: Iterable[CanonicalEvent]) -> list[AppendResult]:
        items = list(events)
        if any(not isinstance(event, CanonicalEvent) for event in items):
            raise TypeError("all events must be CanonicalEvent")
        with self.db.transaction() as conn:
            return [self._insert_event(conn, event) for event in items]

    @staticmethod
    def _upsert_clob_book_states(
        conn: sqlite3.Connection,
        states: Iterable[Mapping[str, Any]],
    ) -> int:
        written = 0
        for state in states:
            token_id = str(state.get("token_id") or "")
            market_id = str(state.get("market_id") or "")
            if not token_id or not market_id:
                raise ContractError("CLOB book state requires token_id and market_id")
            event_time = parse_utc(str(state["event_time"]))
            available_at = parse_utc(str(state["available_at"]))
            snapshot_at = parse_utc(str(state["snapshot_at"]))
            connection_epoch = parse_utc(str(state["connection_epoch"]))
            tick_size = float(state.get("tick_size") or 0)
            if tick_size <= 0 or snapshot_at < connection_epoch:
                raise ContractError("CLOB book state lacks a current-epoch snapshot")
            bids = list(state.get("bids") or [])
            asks = list(state.get("asks") or [])
            updated_at = parse_utc(str(state.get("updated_at") or state["available_at"]))
            conn.execute(
                """INSERT INTO clob_book_state(
                       token_id,market_id,event_time,available_at,snapshot_at,
                       connection_epoch,tick_size,bids_json,asks_json,updated_at
                   ) VALUES(?,?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(token_id) DO UPDATE SET
                       market_id=excluded.market_id,
                       event_time=excluded.event_time,
                       available_at=excluded.available_at,
                       snapshot_at=excluded.snapshot_at,
                       connection_epoch=excluded.connection_epoch,
                       tick_size=excluded.tick_size,
                       bids_json=excluded.bids_json,
                       asks_json=excluded.asks_json,
                       updated_at=excluded.updated_at
                   WHERE julianday(excluded.available_at)>=julianday(clob_book_state.available_at)""",
                (
                    token_id, market_id, iso_utc(event_time), iso_utc(available_at),
                    iso_utc(snapshot_at), iso_utc(connection_epoch), tick_size,
                    stable_json(bids), stable_json(asks), iso_utc(updated_at),
                ),
            )
            written += int(conn.execute("SELECT changes()").fetchone()[0] > 0)
            if bids and asks:
                try:
                    best_bid = max(float(row["price"]) for row in bids)
                    best_ask = min(float(row["price"]) for row in asks)
                except (KeyError, TypeError, ValueError):
                    continue
                mid = (best_bid + best_ask) / 2.0
                if 0 < best_bid < best_ask < 1 and 0 < mid < 1:
                    sample_second = int(available_at.timestamp())
                    conn.execute(
                        """INSERT INTO clob_mid_sample(
                               token_id,sample_second,market_id,mid_price,
                               best_bid,best_ask,available_at
                           ) VALUES(?,?,?,?,?,?,?)
                           ON CONFLICT(token_id,sample_second) DO UPDATE SET
                               market_id=excluded.market_id,
                               mid_price=excluded.mid_price,
                               best_bid=excluded.best_bid,
                               best_ask=excluded.best_ask,
                               available_at=excluded.available_at
                           WHERE julianday(excluded.available_at)>=julianday(clob_mid_sample.available_at)""",
                        (
                            token_id, sample_second, market_id, mid,
                            best_bid, best_ask, iso_utc(available_at),
                        ),
                    )
        return written

    def append_many_with_book_state(
        self,
        events: Iterable[CanonicalEvent],
        book_states: Iterable[Mapping[str, Any]],
    ) -> list[AppendResult]:
        items = list(events)
        states = list(book_states)
        if any(not isinstance(event, CanonicalEvent) for event in items):
            raise TypeError("all events must be CanonicalEvent")
        with self.db.transaction() as conn:
            results = [self._insert_event(conn, event) for event in items]
            self._upsert_clob_book_states(conn, states)
            return results

    def append_many_and_watermark(
        self,
        events: Iterable[CanonicalEvent],
        *,
        source: str,
        stream: str,
        covered_from: datetime,
        covered_until: datetime,
        observed_count: int,
        cursor: str = "",
        complete: bool = True,
        checked_at: datetime,
        details: Mapping[str, Any] | None = None,
        book_states: Iterable[Mapping[str, Any]] = (),
    ) -> tuple[list[AppendResult], CoverageWatermark]:
        """Atomically append a microbatch and advance its source watermark."""

        items = list(events)
        states = list(book_states)
        if any(not isinstance(event, CanonicalEvent) for event in items):
            raise TypeError("all events must be CanonicalEvent")
        if not source or not stream:
            raise ContractError("watermark source and stream are required")
        if covered_until < covered_from:
            raise ContractError("covered_until cannot precede covered_from")
        if observed_count < 0:
            raise ContractError("observed_count cannot be negative")
        payload = {
            "source": source,
            "stream": stream,
            "covered_from": iso_utc(covered_from),
            "covered_until": iso_utc(covered_until),
            "observed_count": observed_count,
            "cursor": cursor,
            "complete": bool(complete),
            "checked_at": iso_utc(checked_at),
            "details": dict(details or {}),
        }
        watermark_id = stable_id("watermark", payload)
        with self.db.transaction() as conn:
            results = [self._insert_event(conn, event) for event in items]
            self._upsert_clob_book_states(conn, states)
            latest = conn.execute(
                """SELECT * FROM source_watermark_history
                   WHERE source=? AND stream=?
                   ORDER BY covered_until DESC, checked_at DESC LIMIT 1""",
                (source, stream),
            ).fetchone()
            if latest and parse_utc(latest["covered_until"]) > covered_until:
                raise WatermarkRegressionError(
                    f"{source}/{stream} coverage would move backwards"
                )
            conn.execute(
                """INSERT OR IGNORE INTO source_watermark_history(
                       watermark_id,source,stream,covered_from,covered_until,
                       observed_count,cursor,complete,checked_at,details_json
                   ) VALUES(?,?,?,?,?,?,?,?,?,?)""",
                (
                    watermark_id, source, stream, payload["covered_from"],
                    payload["covered_until"], observed_count, cursor, int(complete),
                    payload["checked_at"], stable_json(payload["details"]),
                ),
            )
            conn.execute(
                """INSERT INTO source_watermark(
                       source,stream,covered_from,covered_until,observed_count,
                       cursor,complete,checked_at,details_json
                   ) VALUES(?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(source,stream) DO UPDATE SET
                       covered_from=excluded.covered_from,
                       covered_until=excluded.covered_until,
                       observed_count=excluded.observed_count,
                       cursor=excluded.cursor,
                       complete=excluded.complete,
                       checked_at=excluded.checked_at,
                       details_json=excluded.details_json""",
                (
                    source, stream, payload["covered_from"], payload["covered_until"],
                    observed_count, cursor, int(complete), payload["checked_at"],
                    stable_json(payload["details"]),
                ),
            )
        return results, CoverageWatermark(watermark_id=watermark_id, **{
            "source": source,
            "stream": stream,
            "covered_from": covered_from,
            "covered_until": covered_until,
            "observed_count": observed_count,
            "cursor": cursor,
            "complete": complete,
            "checked_at": checked_at,
            "details": dict(details or {}),
        })

    def get(self, event_id: str) -> CanonicalEvent | None:
        conn = self.db.connect()
        try:
            row = conn.execute(
                "SELECT * FROM canonical_event WHERE event_id=?", (event_id,)
            ).fetchone()
            return _row_to_event(row) if row else None
        finally:
            conn.close()

    def events_as_of(
        self,
        as_of: datetime,
        *,
        source: str | None = None,
        event_type: str | None = None,
        market_id: str | None = None,
        token_id: str | None = None,
        limit: int = 10_000,
    ) -> list[CanonicalEvent]:
        if limit <= 0:
            raise ContractError("limit must be positive")
        cutoff = iso_utc(as_of)
        clauses = ["available_at <= ?", "ingested_at <= ?"]
        params: list[Any] = [cutoff, cutoff]
        for column, value in (
            ("source", source), ("event_type", event_type),
            ("market_id", market_id), ("token_id", token_id),
        ):
            if value is not None:
                clauses.append(f"{column}=?")
                params.append(value)
        params.append(limit)
        conn = self.db.connect()
        try:
            rows = conn.execute(
                "SELECT * FROM canonical_event WHERE " + " AND ".join(clauses)
                + " ORDER BY event_time,event_id LIMIT ?",
                params,
            ).fetchall()
            return [_row_to_event(row) for row in rows]
        finally:
            conn.close()

    def record_watermark(
        self,
        *,
        source: str,
        stream: str,
        covered_from: datetime,
        covered_until: datetime,
        observed_count: int,
        cursor: str = "",
        complete: bool = True,
        checked_at: datetime,
        details: Mapping[str, Any] | None = None,
    ) -> CoverageWatermark:
        if not source or not stream:
            raise ContractError("watermark source and stream are required")
        if covered_until < covered_from:
            raise ContractError("covered_until cannot precede covered_from")
        if observed_count < 0:
            raise ContractError("observed_count cannot be negative")
        payload = {
            "source": source,
            "stream": stream,
            "covered_from": iso_utc(covered_from),
            "covered_until": iso_utc(covered_until),
            "observed_count": observed_count,
            "cursor": cursor,
            "complete": bool(complete),
            "checked_at": iso_utc(checked_at),
            "details": dict(details or {}),
        }
        watermark_id = stable_id("watermark", payload)
        with self.db.transaction() as conn:
            latest = conn.execute(
                """SELECT * FROM source_watermark_history
                   WHERE source=? AND stream=?
                   ORDER BY covered_until DESC, checked_at DESC LIMIT 1""",
                (source, stream),
            ).fetchone()
            if latest and parse_utc(latest["covered_until"]) > covered_until:
                raise WatermarkRegressionError(
                    f"{source}/{stream} coverage would move backwards"
                )
            conn.execute(
                """INSERT OR IGNORE INTO source_watermark_history(
                       watermark_id,source,stream,covered_from,covered_until,
                       observed_count,cursor,complete,checked_at,details_json
                   ) VALUES(?,?,?,?,?,?,?,?,?,?)""",
                (
                    watermark_id, source, stream, payload["covered_from"],
                    payload["covered_until"], observed_count, cursor, int(complete),
                    payload["checked_at"], stable_json(payload["details"]),
                ),
            )
            conn.execute(
                """INSERT INTO source_watermark(
                       source,stream,covered_from,covered_until,observed_count,
                       cursor,complete,checked_at,details_json
                   ) VALUES(?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(source,stream) DO UPDATE SET
                       covered_from=excluded.covered_from,
                       covered_until=excluded.covered_until,
                       observed_count=excluded.observed_count,
                       cursor=excluded.cursor,
                       complete=excluded.complete,
                       checked_at=excluded.checked_at,
                       details_json=excluded.details_json""",
                (
                    source, stream, payload["covered_from"], payload["covered_until"],
                    observed_count, cursor, int(complete), payload["checked_at"],
                    stable_json(payload["details"]),
                ),
            )
        return CoverageWatermark(watermark_id=watermark_id, **{
            "source": source,
            "stream": stream,
            "covered_from": covered_from,
            "covered_until": covered_until,
            "observed_count": observed_count,
            "cursor": cursor,
            "complete": bool(complete),
            "checked_at": checked_at,
            "details": dict(details or {}),
        })

    def watermark_as_of(
        self, source: str, stream: str, as_of: datetime
    ) -> CoverageWatermark | None:
        conn = self.db.connect()
        try:
            row = conn.execute(
                """SELECT * FROM source_watermark_history
                   WHERE source=? AND stream=? AND checked_at<=?
                   ORDER BY checked_at DESC, covered_until DESC LIMIT 1""",
                (source, stream, iso_utc(as_of)),
            ).fetchone()
            if not row:
                return None
            return CoverageWatermark(
                watermark_id=row["watermark_id"],
                source=row["source"], stream=row["stream"],
                covered_from=parse_utc(row["covered_from"]),
                covered_until=parse_utc(row["covered_until"]),
                observed_count=int(row["observed_count"]), cursor=row["cursor"],
                complete=bool(row["complete"]), checked_at=parse_utc(row["checked_at"]),
                details=json.loads(row["details_json"]),
            )
        finally:
            conn.close()
