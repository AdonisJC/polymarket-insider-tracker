"""Durable, event-driven Polymarket market-maker worker."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor
import json
import logging
import math
import os
from pathlib import Path
import signal
import statistics
import time
from typing import Any, Mapping, Sequence

from .book_builder import BookHealth, LiveOrderBookManager, OrderBook
from .config import CoreConfig
from .contracts import CanonicalEvent, ExecutionMode, iso_utc, parse_utc, stable_id, utc_now
from .database import TradingCoreDB
from .event_store import _row_to_event
from .feed_health import CLOBFeedHealth
from .maker_gate import MakerLiveGate
from .maker_executability import (
    MakerInventoryAvailability,
    ShadowLiveExecutabilityPolicy,
)
from .maker_market_selection import MakerMarketEconomicsSelector, MakerMarketStatistics
from .maker_store import IncompleteMakerValuationError, MakerStore
from .market_lifecycle import MarketLifecycleStore, TerminalPayout
from .market_maker import MarketMakerStrategy, estimate_sigma
from .polymarket_api import PolymarketCLOBAPI, SourceCoverageError
from .venues import PyClobVenue, ShadowVenue


LOGGER = logging.getLogger(__name__)
_REST_RECONCILE_INTERVAL = 60.0
_REST_RECONCILE_MAX_TOKENS = 6
_REST_RECONCILE_TIMEOUT_SECONDS = 12.0
_HYDRATE_EVENT_LIMIT = 200000
_MIN_FORWARD_EVIDENCE_RATIO = 0.9
_OPTIONAL_FORWARD_FIELDS = frozenset({"maker_markout_1s"})
_MARKET_TRADE_WINDOW_SECONDS = 15 * 60
_MARKET_HISTORY_MARGIN_SECONDS = 90
_MAX_TOKEN_TRADE_HISTORY = 10_000


@dataclass(frozen=True, slots=True)
class TargetMarket:
    market_id: str
    token_ids: tuple[str, str]
    liquidity_usdc: float
    end_date: str
    reward_pool_usdc: float
    min_incentive_size: float
    max_incentive_spread: float


@dataclass(slots=True)
class MakerCycleResult:
    timestamp: str
    tokens_evaluated: int
    orders_submitted: int
    orders_canceled: int
    resting_count: int
    errors: int
    inventory_total_usdc: float
    details: list[dict[str, Any]]
    fills_recorded: int = 0
    gate_status: str = "shadow"
    metrics: dict[str, Any] | None = None
    lifetime_metrics: dict[str, Any] | None = None


class MarketMakerWorker:
    """One durable lifecycle for shadow and live maker orders."""

    def __init__(
        self,
        config: CoreConfig,
        venue: ShadowVenue | PyClobVenue,
        *,
        db: TradingCoreDB | None = None,
        book_manager: LiveOrderBookManager | None = None,
        token_file: str | Path | None = None,
        catalog_file: str | Path | None = None,
        rest_reconcile_interval: float = _REST_RECONCILE_INTERVAL,
        rest_reconcile_max_tokens: int = _REST_RECONCILE_MAX_TOKENS,
        rest_reconcile_timeout: float = _REST_RECONCILE_TIMEOUT_SECONDS,
        hydrate_event_limit: int = _HYDRATE_EVENT_LIMIT,
        state_file: str | Path | None = None,
    ):
        self.config = config
        self.venue = venue
        self.db = db or TradingCoreDB(config.core_db_path)
        self.db.migrate()
        self.store = MakerStore(self.db)
        self.lifecycle = MarketLifecycleStore(self.db)
        self.gate = MakerLiveGate(
            self.db, config.maker_strategy_version, config.maker_evidence_version,
            max_arm_ttl_seconds=config.live_arm_max_ttl_seconds,
        )
        self.book_manager = book_manager or LiveOrderBookManager()
        self.token_file = Path(token_file or os.getenv("POLYMARKET_CORE_TOKEN_FILE", "data/runtime/active-token-ids.txt"))
        self.feed_health = CLOBFeedHealth(
            self.db,
            self.token_file,
            shard_size=int(os.getenv("POLYMARKET_CORE_CLOB_SHARD_SIZE", "750")),
            stale_seconds=config.maker_book_stale_seconds,
        )
        self.catalog_file = Path(catalog_file or config.maker_market_catalog_path)
        self.strategy = MarketMakerStrategy(
            gamma=config.maker_gamma,
            min_spread=config.maker_min_spread,
            max_spread=config.maker_max_spread,
            order_size_usdc=config.maker_order_size_usdc,
            max_inventory_usdc=config.maker_max_inventory_usdc,
        )
        self.rest_reconcile_interval = max(5.0, rest_reconcile_interval)
        self.rest_reconcile_max_tokens = max(1, int(rest_reconcile_max_tokens))
        self.rest_reconcile_timeout = max(0.25, float(rest_reconcile_timeout))
        self.hydrate_event_limit = max(1, int(hydrate_event_limit))
        self._last_rest_reconcile = 0.0
        self._rest_reconcile_cursor = 0
        self._rest_executor = ThreadPoolExecutor(max_workers=self.rest_reconcile_max_tokens)
        self._rest_futures: dict[Any, tuple[str, str]] = {}
        self._rest_failure_until: dict[str, float] = {}
        self._rest_failure_reason: dict[str, str] = {}
        self._state_file = Path(state_file or os.getenv("POLYMARKET_CORE_MAKER_STATE", "data/runtime/maker-state.json"))
        self._running = False
        self._worker_name = (
            f"maker:{config.mode.value}:{config.maker_strategy_version}:"
            f"{config.maker_evidence_version}"
        )
        self._trade_history: dict[str, list[tuple[float, str, float, datetime]]] = {}
        self._mid_history: dict[str, list[tuple[datetime, float]]] = {}
        self._economics = MakerMarketEconomicsSelector()
        self._executability = ShadowLiveExecutabilityPolicy()
        self._hydrated_tokens: set[str] = set()
        self._hydrated_through_rowid = -1
        self._book_state_seen: dict[str, str] = {}
        self._terminal_payouts: dict[str, TerminalPayout] = {}

    def _project_market_lifecycle(self, now: datetime) -> tuple[list[dict[str, Any]], bool]:
        try:
            report = self.lifecycle.project_resolutions()
            inventory_tokens = self.store.open_inventory_tokens(self.config.mode)
            monitored_tokens = set(inventory_tokens)
            monitored_tokens.update(
                str(order["token_id"]) for order in self.store.active_orders()
            )
            blocking_issues = self.lifecycle.blocking_issue_count(sorted(monitored_tokens))
            self._terminal_payouts = self.lifecycle.terminal_payouts(inventory_tokens)
            settlements = (
                self.store.settle_shadow_inventory(self._terminal_payouts, now=now)
                if self.config.mode is ExecutionMode.SHADOW else []
            )
        except Exception as exc:
            LOGGER.exception("market lifecycle projection failed")
            return [{"reason": "market lifecycle projection failed", "error": str(exc)}], True
        details: list[dict[str, Any]] = []
        if report.scanned:
            details.append({
                "reason": "market lifecycle events projected",
                "scanned": report.scanned,
                "applied": report.applied,
                "duplicate": report.duplicate,
                "conflict": report.conflict,
                "rejected": report.rejected,
                "blocking_issues": blocking_issues,
            })
        for settlement in settlements:
            details.append({"reason": "maker inventory terminally settled", **settlement})
        return details, blocking_issues > 0

    def _load_targets(self) -> list[TargetMarket]:
        if not self.catalog_file.exists():
            return []
        try:
            payload = json.loads(self.catalog_file.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return []
        subscribed_tokens: set[str] | None = None
        if self.config.maker_require_ws:
            try:
                subscribed_tokens = {
                    line.strip()
                    for line in self.token_file.read_text(encoding="utf-8").splitlines()
                    if line.strip() and not line.lstrip().startswith("#")
                }
            except OSError:
                return []
            if not subscribed_tokens:
                return []
        now = utc_now()
        conn = self.db.connect()
        try:
            inventory_tokens = {
                str(row[0]) for row in conn.execute(
                    "SELECT token_id FROM maker_inventory WHERE mode=? AND ABS(shares)>1e-9",
                    (self.config.mode.value,),
                )
            }
        finally:
            conn.close()
        candidates: list[TargetMarket] = []
        for row in payload.get("markets", []):
            tokens = tuple(str(v) for v in row.get("token_ids", []) if v)
            if len(tokens) != 2:
                continue
            # The hot token file is the execution contract shared with CLOB.
            # Never issue REST reconciliation or quotes for a broad-discovery
            # catalog market that is absent from the current subscription.
            if subscribed_tokens is not None and not set(tokens).issubset(subscribed_tokens):
                continue
            liquidity = float(row.get("liquidity_usdc") or 0)
            if liquidity < self.config.maker_min_market_liquidity_usdc:
                continue
            end_date = str(row.get("end_date") or "")
            try:
                end = datetime.fromisoformat(end_date.replace("Z", "+00:00"))
                if end.tzinfo is None:
                    end = end.replace(tzinfo=timezone.utc)
                if (
                    (end - now).total_seconds() < self.config.maker_min_time_to_resolution_seconds
                    and not inventory_tokens.intersection(tokens)
                ):
                    continue
            except ValueError:
                continue
            candidates.append(TargetMarket(
                str(row.get("market_id") or ""), (tokens[0], tokens[1]), liquidity,
                end_date, float(row.get("reward_pool_usdc") or 0),
                float(row.get("min_incentive_size") or 0),
                float(row.get("max_incentive_spread") or 0),
            ))
        candidates.sort(key=lambda m: (
            0 if inventory_tokens.intersection(m.token_ids) else 1,
            -m.reward_pool_usdc, -m.liquidity_usdc, m.market_id,
        ))
        return candidates[: self.config.maker_candidate_markets]

    def _reconcile_books(self, tokens: Sequence[str]) -> None:
        failures: list[str] = []
        for future, (token_id, submitted_update) in list(self._rest_futures.items()):
            if not future.done():
                continue
            del self._rest_futures[future]
            try:
                data = future.result()
                book = self.book_manager.book(token_id)
                current_update = str(book.last_update_ts) if book is not None else ""
                if current_update != submitted_update:
                    # A WebSocket update won the race; a delayed REST response
                    # must never overwrite the newer in-memory book.
                    continue
                self.book_manager.reconcile_from_rest(
                    token_id, list(data["bids"]), list(data["asks"]),
                )
                raw = data.get("raw", {})
                book = self.book_manager.book(token_id)
                if book is not None:
                    try:
                        tick = float(raw.get("tick_size") or raw.get("minimum_tick_size") or book.tick_size)
                        if tick in {0.1, 0.01, 0.001, 0.0001}:
                            book.tick_size = tick
                    except (TypeError, ValueError):
                        pass
                self._rest_failure_until.pop(token_id, None)
                self._rest_failure_reason.pop(token_id, None)
            except Exception as exc:
                reason = " ".join(str(exc).split())[:160] or type(exc).__name__
                cooldown = 300.0 if isinstance(exc, SourceCoverageError) else 30.0
                self._rest_failure_until[token_id] = time.monotonic() + cooldown
                self._rest_failure_reason[token_id] = f"{type(exc).__name__}: {reason}"
                failures.append(f"{token_id[:16]}:{type(exc).__name__}:{reason}")
        if failures:
            LOGGER.warning(
                "REST book reconcile incomplete for %s completed token(s); samples=%s",
                len(failures), ",".join(failures[:3]),
            )

        now = time.monotonic()
        if now - self._last_rest_reconcile < self.rest_reconcile_interval:
            return
        pending_tokens = {token_id for token_id, _update in self._rest_futures.values()}
        needed = [
            token_id for token_id in tokens
            if token_id not in pending_tokens
            if now >= self._rest_failure_until.get(token_id, 0.0)
            if (
                (book := self.book_manager.book(token_id)) is None
                or not book.is_two_sided()
                or (
                    not self.config.maker_require_ws
                    and not self._is_fresh(book, self.config.maker_book_stale_seconds)
                )
            )
        ]
        if not needed:
            self._last_rest_reconcile = time.monotonic()
            return

        # REST is bounded, progressive repair. It must not turn a handful of
        # bad endpoints into a minute-long pause for otherwise healthy WS
        # markets. Rotate the bounded slice so every token gets a chance.
        start = self._rest_reconcile_cursor % len(needed)
        ordered = needed[start:] + needed[:start]
        selected = ordered[: self.rest_reconcile_max_tokens]
        self._rest_reconcile_cursor = (start + len(selected)) % len(needed)
        self._last_rest_reconcile = time.monotonic()

        for token_id in selected:
            book = self.book_manager.book(token_id)
            submitted_update = str(book.last_update_ts) if book is not None else ""
            future = self._rest_executor.submit(
                lambda selected_token=token_id: PolymarketCLOBAPI(
                    timeout=self.rest_reconcile_timeout,
                ).order_book(selected_token),
            )
            self._rest_futures[future] = (token_id, submitted_update)

    @staticmethod
    def _book_state_event(row: Mapping[str, Any]) -> CanonicalEvent:
        available_at = parse_utc(str(row["available_at"]))
        source_id = stable_id("clob_book_state", {
            "token_id": str(row["token_id"]),
            "available_at": str(row["available_at"]),
        })
        return CanonicalEvent(
            event_id=stable_id("event", {"source": "clob_book_state", "source_id": source_id}),
            source="clob_book_state",
            source_id=source_id,
            event_time=parse_utc(str(row["event_time"])),
            available_at=available_at,
            ingested_at=parse_utc(str(row["updated_at"])),
            event_type="BOOK_SNAPSHOT",
            market_id=str(row["market_id"]),
            token_id=str(row["token_id"]),
            normalizer_version="clob-book-state-v1",
            quality="complete",
            payload={
                "message": {
                    "bids": json.loads(str(row["bids_json"])),
                    "asks": json.loads(str(row["asks_json"])),
                    "tick_size": float(row["tick_size"]),
                },
                "snapshot_at": str(row["snapshot_at"]),
                "connection_epoch": str(row["connection_epoch"]),
            },
        )

    def _apply_book_state_row(self, row: Mapping[str, Any]) -> None:
        token_id = str(row["token_id"])
        updated_at = str(row["updated_at"])
        if self._book_state_seen.get(token_id) == updated_at:
            return
        event = self._book_state_event(row)
        self.book_manager.apply_event(event)
        book = self.book_manager.book(token_id)
        if book is not None:
            try:
                tick = float(row["tick_size"])
                if tick in {0.1, 0.01, 0.001, 0.0001}:
                    book.tick_size = tick
            except (TypeError, ValueError):
                pass
            self._remember_mid(token_id, event.available_at)
        self._book_state_seen[token_id] = updated_at

    def _refresh_book_states(self, allowed_tokens: set[str]) -> None:
        if not allowed_tokens:
            return
        placeholders = ",".join("?" for _ in allowed_tokens)
        conn = self.db.connect()
        try:
            rows = conn.execute(
                f"SELECT * FROM clob_book_state WHERE token_id IN ({placeholders})",
                tuple(sorted(allowed_tokens)),
            ).fetchall()
        finally:
            conn.close()
        for row in rows:
            self._apply_book_state_row(row)

    def _remember_trade(self, event: CanonicalEvent) -> None:
        if event.price is None:
            return
        history = self._trade_history.setdefault(event.token_id, [])
        history.append((
            float(event.price), event.economic_side,
            float(event.notional_usdc), event.available_at,
        ))
        cutoff = utc_now() - timedelta(
            seconds=_MARKET_TRADE_WINDOW_SECONDS + _MARKET_HISTORY_MARGIN_SECONDS,
        )
        history[:] = [row for row in history if row[3] >= cutoff]
        if len(history) > _MAX_TOKEN_TRADE_HISTORY:
            del history[:-_MAX_TOKEN_TRADE_HISTORY]

    def _hydrate_recent_events(self, allowed_tokens: set[str]) -> None:
        pending_tokens = allowed_tokens - self._hydrated_tokens
        if not pending_tokens:
            return
        placeholders = ",".join("?" for _ in pending_tokens)
        since = utc_now() - timedelta(
            seconds=_MARKET_TRADE_WINDOW_SECONDS + _MARKET_HISTORY_MARGIN_SECONDS,
        )
        conn = self.db.connect()
        try:
            state_rows = conn.execute(
                f"SELECT * FROM clob_book_state WHERE token_id IN ({placeholders})",
                tuple(sorted(pending_tokens)),
            ).fetchall()
            trade_rows = conn.execute(
                f"""SELECT rowid,* FROM canonical_event
                     WHERE source='clob_market_ws' AND event_type='CLOB_TRADE'
                       AND available_at>=? AND token_id IN ({placeholders})
                     ORDER BY rowid LIMIT ?""",
                (iso_utc(since), *sorted(pending_tokens), self.hydrate_event_limit),
            ).fetchall()
            mid_rows = conn.execute(
                f"""SELECT token_id,mid_price,available_at FROM clob_mid_sample
                     WHERE sample_second>=? AND token_id IN ({placeholders})
                     ORDER BY token_id,sample_second""",
                (int(since.timestamp()), *sorted(pending_tokens)),
            ).fetchall()
            high_water = int(conn.execute(
                "SELECT COALESCE(MAX(rowid),0) FROM canonical_event WHERE source='clob_market_ws'",
            ).fetchone()[0])
            state_tokens = {str(row["token_id"]) for row in state_rows}
            missing = pending_tokens - state_tokens
            legacy_rows = []
            if missing:
                legacy_marks = ",".join("?" for _ in missing)
                legacy_rows = conn.execute(
                    f"""SELECT rowid,* FROM canonical_event
                         WHERE source='clob_market_ws' AND available_at>=?
                           AND token_id IN ({legacy_marks})
                           AND (event_type='BOOK_SNAPSHOT' OR event_type LIKE 'BOOK_DELTA:%'
                                OR event_type IN ('BEST_BID_ASK','TICK_SIZE_CHANGE'))
                         ORDER BY rowid DESC LIMIT ?""",
                    (iso_utc(utc_now() - timedelta(minutes=90)), *sorted(missing), self.hydrate_event_limit),
                ).fetchall()
        finally:
            conn.close()
        # Mark tokens only after the query succeeds.  A failed read must be
        # retryable, while events committed just after this read are handled by
        # the durable cursor path.
        self._hydrated_tokens.update(pending_tokens)
        self._hydrated_through_rowid = max(self._hydrated_through_rowid, high_water)
        for row in mid_rows:
            token_id = str(row["token_id"])
            self._mid_history.setdefault(token_id, []).append(
                (parse_utc(str(row["available_at"])), float(row["mid_price"])),
            )
        for row in state_rows:
            self._apply_book_state_row(row)
        for row in trade_rows:
            self._remember_trade(_row_to_event(row))

        # Backward-compatible bootstrap for a release transition before the
        # new CLOB state projector has published every token.
        rows = list(reversed(legacy_rows))
        first_snapshot_rowid: dict[str, int] = {}
        for row in rows:
            if row["event_type"] == "BOOK_SNAPSHOT":
                first_snapshot_rowid.setdefault(str(row["token_id"]), int(row["rowid"]))
        for row in rows:
            token_id = str(row["token_id"])
            snapshot_rowid = first_snapshot_rowid.get(token_id)
            if snapshot_rowid is None or int(row["rowid"]) < snapshot_rowid:
                continue
            event = _row_to_event(row)
            self.book_manager.apply_event(event)
            self._remember_mid(event.token_id, event.available_at)

    def _token_feed_health(self, tokens: Sequence[str]) -> dict[str, BookHealth]:
        transports = (
            self.feed_health.snapshot(tokens)
            if self.config.maker_require_ws
            else {}
        )
        result: dict[str, BookHealth] = {}
        for token_id in tokens:
            transport = transports.get(token_id)
            result[token_id] = self.book_manager.health(
                token_id,
                max_age_seconds=self.config.maker_book_stale_seconds,
                require_ws=self.config.maker_require_ws,
                transport_healthy=bool(transport and transport.transport_healthy),
                connection_epoch=transport.connection_epoch if transport else "",
                gap_open=transport.gap_open if transport else True,
                transport_reason=transport.reason if transport else "CLOB token transport state is missing",
            )
        return result

    def _market_feed_healthy(self) -> bool:
        """Compatibility projection using token readiness, never aggregate freshness."""
        targets = self._load_targets()
        tokens = [token for market in targets for token in market.token_ids]
        return bool(tokens) and all(health.ready for health in self._token_feed_health(tokens).values())

    def _consume_market_events(self, allowed_tokens: set[str]) -> int:
        transports = (
            self.feed_health.snapshot(allowed_tokens)
            if self.config.maker_require_ws
            else {}
        )
        cursor = self.store.cursor(self._worker_name)
        conn = self.db.connect()
        try:
            if cursor < 0:
                # Start exactly at the bootstrap high-water mark so events
                # committed during hydration are consumed instead of lost.
                cursor = self._hydrated_through_rowid
                if cursor < 0:
                    cursor = int(conn.execute(
                        "SELECT COALESCE(MAX(rowid),0) FROM canonical_event WHERE source='clob_market_ws'",
                    ).fetchone()[0])
                self.store.set_cursor(self._worker_name, cursor)
            catchup_to = self._hydrated_through_rowid
            catchup_rows = []
            if cursor < catchup_to and self.config.mode is ExecutionMode.SHADOW:
                placeholders = ",".join("?" for _ in allowed_tokens)
                catchup_rows = conn.execute(
                    f"""SELECT rowid,* FROM canonical_event
                          WHERE rowid>? AND rowid<=? AND source='clob_market_ws'
                            AND event_type='CLOB_TRADE'
                            AND token_id IN ({placeholders})
                          ORDER BY rowid""",
                    (cursor, catchup_to, *sorted(allowed_tokens)),
                ).fetchall()
            effective_cursor = max(cursor, catchup_to)
            high_water = int(conn.execute(
                "SELECT COALESCE(MAX(rowid),0) FROM canonical_event WHERE source='clob_market_ws'",
            ).fetchone()[0])
            rows = conn.execute(
                """SELECT rowid,* FROM canonical_event
                     WHERE rowid>? AND rowid<=? AND source='clob_market_ws'
                       AND event_type='CLOB_TRADE'
                     ORDER BY rowid LIMIT 10000""",
                (effective_cursor, high_water),
            ).fetchall()
        finally:
            conn.close()
        fills = 0
        for row in catchup_rows:
            event = _row_to_event(row)
            fills += self._apply_shadow_trade(
                event,
                minimum_created_at=self._shadow_fill_minimum(event, transports),
            )
        if cursor < self._hydrated_through_rowid:
            cursor = self._hydrated_through_rowid
            self.store.set_cursor(self._worker_name, cursor)
        last = cursor
        for row in rows:
            last = int(row["rowid"])
            event = _row_to_event(row)
            if event.token_id not in allowed_tokens:
                continue
            if event.event_type == "CLOB_TRADE" and self.config.mode is ExecutionMode.SHADOW:
                fills += self._apply_shadow_trade(
                    event,
                    minimum_created_at=self._shadow_fill_minimum(event, transports),
                )
            if int(row["rowid"]) <= self._hydrated_through_rowid:
                # A durable cursor can lag across a restart.  Historical trades
                # must still drive deduplicated Shadow fills, but the same old
                # book events were already used to construct the newest state;
                # replaying them here would regress that state.
                continue
            if event.event_type == "CLOB_TRADE":
                self._remember_trade(event)
        if rows:
            if len(rows) < 10000:
                last = high_water
            self.store.set_cursor(self._worker_name, last)
        elif high_water > cursor:
            self.store.set_cursor(self._worker_name, high_water)
        return fills

    def _shadow_fill_minimum(self, event, transports) -> datetime | None:
        if not self.config.maker_require_ws:
            return None
        transport = transports.get(event.token_id)
        if transport is None or not transport.transport_healthy or not transport.connection_epoch:
            return event.available_at + timedelta(microseconds=1)
        return parse_utc(transport.connection_epoch)

    def _apply_shadow_trade(self, event, *, minimum_created_at: datetime | None = None) -> int:
        if event.price is None or event.shares <= 0:
            return 0
        recorded = 0
        for order in self.store.active_orders(event.token_id):
            if order["mode"] != "shadow" or parse_utc(str(order["created_at"])) >= event.available_at:
                continue
            if minimum_created_at is not None and parse_utc(str(order["created_at"])) < minimum_created_at:
                # The quote crossed a public-feed gap.  Missing trades make
                # its fill state unknowable, so it must be censored rather
                # than credited with a post-reconnect simulated fill.
                continue
            side = str(order["side"])
            price = float(order["price"])
            compatible = (
                side == "BUY" and event.economic_side in {"", "SELL"} and event.price <= price + 1e-12
            ) or (
                side == "SELL" and event.economic_side in {"", "BUY"} and event.price >= price - 1e-12
            )
            if not compatible:
                continue
            trade_size = float(event.shares)
            queue = float(order["queue_ahead"])
            strictly_through = (side == "BUY" and event.price < price) or (side == "SELL" and event.price > price)
            if not strictly_through and queue > 0:
                consumed = min(queue, trade_size)
                queue -= consumed
                trade_size -= consumed
                with self.db.transaction() as conn:
                    conn.execute("UPDATE maker_order SET queue_ahead=? WHERE order_id=?", (queue, order["order_id"]))
            if strictly_through:
                trade_size = max(trade_size, float(order["size"]) - float(order["filled_size"]))
            fill_id = self.store.record_fill(
                str(order["order_id"]), fill_size=trade_size, fill_price=price,
                occurred_at=event.available_at, source_event_id=event.event_id,
                metadata={
                    "model": "trade-through-queue-v1",
                    "market_trade_price": event.price,
                    "evidence_version": self.config.maker_evidence_version,
                },
            )
            recorded += int(fill_id is not None)
        return recorded

    @staticmethod
    def _is_fresh(book: OrderBook, max_age: int) -> bool:
        if not book.last_update_ts:
            return False
        try:
            return (utc_now() - parse_utc(book.last_update_ts)).total_seconds() <= max_age
        except ValueError:
            return False

    def _book_eligible(self, book: OrderBook | None) -> bool:
        if (
            book is None
            or not book.is_two_sided()
            or (
                not self.config.maker_require_ws
                and not self._is_fresh(book, self.config.maker_book_stale_seconds)
            )
        ):
            return False
        mid = book.mid_price()
        if not self.config.maker_min_probability <= mid <= 1.0 - self.config.maker_min_probability:
            return False
        return min(book.depth_usdc("BUY"), book.depth_usdc("SELL")) >= self.config.maker_min_book_depth_usdc

    def _market_state(self, token_id: str) -> tuple[list[float], float, float]:
        now = utc_now()
        cutoff = now - timedelta(seconds=_MARKET_TRADE_WINDOW_SECONDS)
        rows = [row for row in self._trade_history.get(token_id, []) if row[3] >= cutoff]
        prices = [row[0] for row in rows]
        buy = sum(row[2] for row in rows if row[1] == "BUY")
        sell = sum(row[2] for row in rows if row[1] == "SELL")
        toxicity = abs(buy - sell) / (buy + sell) if buy + sell > 0 else 0.0
        # Cold-start conservatism belongs in the explicit spread and toxicity
        # terms. A low k would mechanically produce unusably wide 10c quotes.
        arrival_sensitivity = max(80.0, min(300.0, 80.0 + 4.0 * len(rows)))
        return prices, toxicity, arrival_sensitivity

    def _market_statistics(
        self,
        market: TargetMarket,
        token_id: str,
        book: OrderBook,
        *,
        bid_price: float,
        bid_size: float,
        arrival_rate: float = 0.0,
    ) -> MakerMarketStatistics:
        mid = book.mid_price()
        if hasattr(self, "_trade_history") and hasattr(self, "_mid_history"):
            markouts, markout_count, markout_stderr = self._maker_markout_evidence(
                token_id,
                maker_side="BUY",
            )
            compatible_arrival = self._compatible_trade_arrival_rate(
                token_id,
                taker_side="SELL",
            )
        else:
            markouts = self._maker_markouts(token_id, maker_side="BUY")
            markout_count, markout_stderr = 0, None
            compatible_arrival = arrival_rate
        markout_1s, markout_10s, markout_60s = markouts
        return MakerMarketStatistics(
            trade_arrival_rate_per_minute=compatible_arrival,
            queue_ahead_shares=self._queue_at_price(book, "BUY", bid_price),
            quoted_size_shares=bid_size,
            order_notional_usdc=bid_price * bid_size,
            book_depth_usdc=min(book.depth_usdc("BUY"), book.depth_usdc("SELL")),
            # A long token exits by selling into resting bids (the BUY book).
            exit_depth_usdc=book.depth_usdc("BUY"),
            quote_distance_from_mid_cents=abs(mid - bid_price) * 100.0,
            maker_markout_1s=markout_1s,
            maker_markout_10s=markout_10s,
            maker_markout_60s=markout_60s,
            markout_sample_count=markout_count,
            maker_markout_stderr=markout_stderr,
            quote_horizon_seconds=float(self.config.maker_requote_interval_seconds),
            exit_half_spread_cents=max(0.0, mid - book.best_bid().price) * 100.0,
        )

    def _compatible_trade_arrival_rate(self, token_id: str, *, taker_side: str) -> float:
        now = utc_now()
        cutoff = now - timedelta(seconds=_MARKET_TRADE_WINDOW_SECONDS)
        rows = [
            row for row in self._trade_history.get(token_id, [])
            if row[1] == taker_side.upper() and row[3] >= cutoff
        ]
        if not rows:
            return 0.0
        observed_seconds = max(60.0, (now - min(row[3] for row in rows)).total_seconds())
        return len(rows) * 60.0 / observed_seconds

    def _remember_mid(self, token_id: str, observed_at: datetime) -> None:
        book = self.book_manager.book(token_id)
        if book is None or not book.is_two_sided():
            return
        rows = self._mid_history.setdefault(token_id, [])
        mid = book.mid_price()
        if rows and observed_at < rows[-1][0]:
            return
        # A markout is an observation at a horizon, not merely a price-change
        # event.  Dropping unchanged mids creates artificial gaps (for example
        # a 60s markout can exist while 10s is missing).  Mirror the persisted
        # state plane and retain one latest observation per token/second.
        if rows and int(rows[-1][0].timestamp()) == int(observed_at.timestamp()):
            rows[-1] = (observed_at, mid)
        else:
            rows.append((observed_at, mid))
        cutoff = utc_now() - timedelta(
            seconds=_MARKET_TRADE_WINDOW_SECONDS + _MARKET_HISTORY_MARGIN_SECONDS,
        )
        rows[:] = [row for row in rows if row[0] >= cutoff]

    def _maker_markouts(
        self,
        token_id: str,
        *,
        maker_side: str,
    ) -> tuple[float | None, float | None, float | None]:
        return self._maker_markout_evidence(token_id, maker_side=maker_side)[0]

    def _maker_markout_evidence(
        self,
        token_id: str,
        *,
        maker_side: str,
    ) -> tuple[tuple[float | None, float | None, float | None], int, float | None]:
        cutoff = utc_now() - timedelta(seconds=_MARKET_TRADE_WINDOW_SECONDS)
        trades = [row for row in self._trade_history.get(token_id, []) if row[3] >= cutoff]
        mids = self._mid_history.get(token_id, [])
        compatible_taker_side = "SELL" if maker_side.upper() == "BUY" else "BUY"
        values: list[float | None] = []
        samples_by_horizon: list[list[float]] = []
        for horizon in (1, 10, 60):
            samples = []
            for price, taker_side, _notional, occurred_at in trades:
                if taker_side != compatible_taker_side:
                    continue
                target = occurred_at + timedelta(seconds=horizon)
                deadline = target + timedelta(seconds=max(2.0, horizon * 0.25))
                future = next((mid for at, mid in mids if target <= at <= deadline), None)
                if future is None:
                    continue
                maker_sign = 1.0 if maker_side.upper() == "BUY" else -1.0
                samples.append(maker_sign * (future - price))
            samples_by_horizon.append(samples)
            values.append(sum(samples) / len(samples) if samples else None)
        terminal_samples = samples_by_horizon[-1]
        stderr = (
            statistics.stdev(terminal_samples) / math.sqrt(len(terminal_samples))
            if len(terminal_samples) >= 2 else None
        )
        return (values[0], values[1], values[2]), len(terminal_samples), stderr

    @staticmethod
    def _forward_evidence_complete(economics, statistics: MakerMarketStatistics) -> bool:
        missing = set(economics.missing_fields)
        return bool(
            statistics.trade_arrival_rate_per_minute is not None
            and statistics.trade_arrival_rate_per_minute > 0
            and economics.evidence_ratio >= _MIN_FORWARD_EVIDENCE_RATIO
            and missing.issubset(_OPTIONAL_FORWARD_FIELDS)
        )

    def _buy_score_allowed(self, economics, statistics: MakerMarketStatistics) -> bool:
        complete_forward_evidence = self._forward_evidence_complete(economics, statistics)
        if self.config.mode is ExecutionMode.LIVE:
            return bool(
                economics.economically_eligible
                and complete_forward_evidence
                and bool(getattr(economics, "expected_value_eligible", False))
            )
        return bool(
            economics.economically_eligible and complete_forward_evidence
            or (
                self.config.mode is ExecutionMode.SHADOW
                and complete_forward_evidence
                and economics.score >= self.config.maker_min_research_score
            )
        )

    def _queue_at_price(self, book: OrderBook, side: str, price: float) -> float:
        levels = book.bids if side == "BUY" else book.asks
        return sum(level.size for level in levels if abs(level.price - price) <= book.tick_size / 2) * self.config.maker_shadow_queue_fraction

    def _cancel_orders(self, token_id: str, *, reason: str = "requote requested") -> tuple[int, int]:
        canceled = errors = 0
        for order in self.store.active_orders(token_id):
            ok = self._cancel_one(order, reason=reason)
            canceled += int(ok)
            errors += int(not ok)
        return canceled, errors

    def _cancel_one(self, order: Mapping[str, Any], *, reason: str = "requote requested") -> bool:
        try:
            self.store.transition(str(order["order_id"]), "CANCEL_PENDING", reason)
            response = self.venue.cancel_order(str(order["exchange_order_id"] or order["client_order_id"]))
            self.store.transition(
                str(order["order_id"]), "CANCELED", reason, details=dict(response)
            )
            return True
        except Exception as exc:
            try:
                self.store.transition(str(order["order_id"]), "ACK_UNKNOWN", "cancel outcome unknown", error=str(exc))
            except Exception:
                pass
            return False

    def _reconcile_existing_quotes(
        self,
        token_id: str,
        desired: Sequence[tuple[str, float, float]],
        tick: float,
    ) -> tuple[set[str], int, int]:
        kept: set[str] = set()
        canceled = errors = 0
        by_side = {side: (price, size) for side, price, size in desired if size > 0}
        for order in self.store.active_orders(token_id):
            side = str(order["side"])
            target = by_side.get(side)
            unchanged = (
                target is not None
                and str(order["status"]) in {"RESTING", "PARTIAL"}
                and self._order_evidence_matches(order)
                and abs(float(order["price"]) - target[0]) <= tick / 2
                and abs(float(order["size"]) - target[1]) <= max(0.01, target[1] * 0.001)
            )
            if unchanged and side not in kept:
                kept.add(side)
                continue
            ok = self._cancel_one(order)
            canceled += int(ok)
            errors += int(not ok)
        return kept, canceled, errors

    def _order_evidence_matches(self, order: Mapping[str, Any]) -> bool:
        if str(order["strategy_version"]) != self.config.maker_strategy_version:
            return False
        if str(order.get("data_quality_version") or "") != self.config.maker_evidence_version:
            return False
        try:
            metadata = json.loads(str(order.get("metadata_json") or "{}"))
        except (TypeError, json.JSONDecodeError):
            return False
        return str(metadata.get("evidence_version") or "") == self.config.maker_evidence_version

    def _cancel_stale_strategy_orders(self) -> tuple[int, int]:
        canceled = errors = 0
        for order in self.store.active_orders():
            if self._order_evidence_matches(order):
                continue
            ok = self._cancel_one(order, reason="strategy or data-quality version changed")
            canceled += int(ok)
            errors += int(not ok)
        return canceled, errors

    def _cancel_orphan_orders(self, allowed_tokens: set[str]) -> tuple[int, int]:
        canceled = errors = 0
        for order in self.store.active_orders():
            if str(order["token_id"]) in allowed_tokens:
                continue
            one, failed = self._cancel_orders(str(order["token_id"]))
            canceled += one
            errors += failed
        return canceled, errors

    @staticmethod
    def _order_risk(order: Mapping[str, Any]) -> float:
        remaining = max(0.0, float(order["size"]) - float(order["filled_size"]))
        price = float(order["price"])
        # Worker SELL orders are inventory-covered.  They reduce exposure and
        # must never consume the risk budget that is needed to unwind.
        return price * remaining if str(order["side"]) == "BUY" else 0.0

    def _trim_order_exposure(
        self,
        token_priority: Sequence[str],
        *,
        max_order_risk: float | None = None,
    ) -> tuple[float, int, int]:
        priority = {token: index for index, token in enumerate(token_priority)}
        budget = (
            self.config.maker_max_total_exposure_usdc
            if max_order_risk is None
            else max(0.0, float(max_order_risk))
        )
        orders = sorted(
            self.store.active_orders(),
            key=lambda row: (priority.get(str(row["token_id"]), len(priority)), str(row["side"])),
        )
        kept_risk = 0.0
        canceled = errors = 0
        for order in orders:
            risk = self._order_risk(order)
            if kept_risk + risk <= budget + 1e-9:
                kept_risk += risk
                continue
            ok = self._cancel_one(order)
            canceled += int(ok)
            errors += int(not ok)
        return kept_risk, canceled, errors

    def _submit(
        self,
        market: TargetMarket,
        token_id: str,
        complement: str,
        side: str,
        price: float,
        size: float,
        book: OrderBook,
        *,
        diagnostics: Mapping[str, Any] | None = None,
    ) -> tuple[bool, str]:
        notional = price * size
        arm_id = ""
        if self.config.mode is ExecutionMode.LIVE:
            inventory = self.store.inventory(
                ExecutionMode.LIVE,
                token_id,
                strategy_version=self.config.maker_strategy_version,
                data_quality_version=self.config.maker_evidence_version,
            )
            if side == "SELL":
                size = min(size, max(0.0, inventory.shares))
                notional = price * size
                if size < 1.0 or notional < self.config.clob_min_order_usdc:
                    return False, "insufficient confirmed maker inventory"
            decision = self.gate.evaluate(notional)
            if not decision.allowed:
                return False, decision.reason
            arm_id = decision.arm_id
        client_order_id = stable_id(
            "maker_client", {"market": market.market_id, "token": token_id, "side": side, "price": price, "cycle": iso_utc(utc_now())}
        )
        order_id = self.store.create_order(
            client_order_id=client_order_id, mode=self.config.mode,
            strategy_version=self.config.maker_strategy_version,
            data_quality_version=self.config.maker_evidence_version,
            market_id=market.market_id,
            token_id=token_id, complement_token_id=complement, side=side, price=price,
            size=size, queue_ahead=self._queue_at_price(book, side, price),
            metadata={
                "post_only": True,
                "arm_id": arm_id,
                "evidence_version": self.config.maker_evidence_version,
                "quote_diagnostics": dict(diagnostics or {}),
            },
        )
        try:
            if arm_id:
                self.gate.consume(arm_id, notional)
            response = self.venue.submit_limit(
                token_id=token_id, side=side, price=price, size=size,
                post_only=True, attempt_id=client_order_id,
            )
            exchange_id = str(response.get("order_id") or response.get("orderID") or response.get("id") or "")
            raw = str(response.get("status") or "").upper()
            if raw in {"LIVE", "RESTING"} and exchange_id:
                self.store.transition(order_id, "RESTING", "venue accepted post-only order", exchange_order_id=exchange_id, details=dict(response))
                return True, "ok"
            self.store.transition(order_id, "REJECTED", "venue rejected order", error=str(response), details=dict(response))
            return False, str(response.get("errorMsg") or raw or "rejected")
        except Exception as exc:
            self.store.transition(order_id, "ACK_UNKNOWN", "submission outcome unknown", error=str(exc))
            try:
                self.venue.cancel_all(token_id)
            except Exception:
                pass
            return False, str(exc)

    def _kill_switch(self, reason: str) -> None:
        orders = self.store.active_orders()
        try:
            response = self.venue.cancel_all()
        except Exception as exc:
            for order in orders:
                try:
                    self.store.transition(
                        str(order["order_id"]), "ACK_UNKNOWN", reason,
                        error=f"cancel-all failed: {exc}",
                    )
                except Exception:
                    pass
            raise
        for order in orders:
            try:
                self.store.transition(
                    str(order["order_id"]), "CANCELED", reason, details=dict(response),
                )
            except Exception:
                pass

    def _record_evidence_state(
        self,
        state: str,
        *,
        complete: bool,
        details: Mapping[str, Any] | None = None,
        now: datetime | None = None,
    ) -> None:
        self.store.record_evidence_observation(
            self.config.mode,
            strategy_version=self.config.maker_strategy_version,
            data_quality_version=self.config.maker_evidence_version,
            state=state,
            complete=complete,
            payload=dict(details or {}),
            now=now,
        )

    def run_once(self) -> MakerCycleResult:
        now = utc_now()
        lifecycle_details, lifecycle_blocked = self._project_market_lifecycle(now)
        if lifecycle_blocked:
            try:
                self._kill_switch("market lifecycle evidence conflict")
            except Exception:
                pass
            self._record_evidence_state(
                "market_lifecycle_blocked",
                complete=False,
                details={"events": lifecycle_details},
                now=now,
            )
            return MakerCycleResult(
                iso_utc(now), 0, 0, 0, len(self.store.active_orders()),
                1, 0.0, lifecycle_details, gate_status="blocked",
            )
        version_canceled, version_errors = self._cancel_stale_strategy_orders()
        targets = self._load_targets()
        tokens = [token for market in targets for token in market.token_ids]
        if not targets:
            canceled, errors = version_canceled, version_errors
            for token in {str(row["token_id"]) for row in self.store.active_orders()}:
                one, failed = self._cancel_orders(token)
                canceled += one
                errors += failed
            self._record_evidence_state(
                "catalog_blocked", complete=False,
                details={"reason": "market catalog missing or no eligible markets"}, now=now,
            )
            return MakerCycleResult(
                iso_utc(now), 0, 0, canceled, len(self.store.active_orders()),
                errors + 1, 0.0,
                lifecycle_details + [{"reason": "market catalog missing or no eligible markets; all known orders canceled"}],
                gate_status="blocked",
            )
        if len(targets) < self.config.maker_min_markets:
            canceled, failed = self._cancel_orphan_orders(set())
            canceled += version_canceled
            failed += version_errors
            self._record_evidence_state(
                "catalog_under_minimum", complete=False,
                details={"catalog_markets": len(targets)}, now=now,
            )
            return MakerCycleResult(
                iso_utc(now), len(tokens), 0, canceled, len(self.store.active_orders()),
                failed + 1, 0.0,
                lifecycle_details + [{"reason": f"catalog markets {len(targets)} < required {self.config.maker_min_markets}; all orders canceled"}],
                gate_status="blocked",
            )
        selected_target_count = len(targets)
        self._hydrate_recent_events(set(tokens))
        self._refresh_book_states(set(tokens))
        self._reconcile_books(tokens)
        fills = self._consume_market_events(set(tokens))

        token_health = self._token_feed_health(tokens)
        ready_targets: list[TargetMarket] = []
        affected_tokens: set[str] = set()
        health_details: list[dict[str, Any]] = list(lifecycle_details)
        for market in targets:
            unhealthy = [token_health[token] for token in market.token_ids if not token_health[token].ready]
            if not unhealthy:
                ready_targets.append(market)
                continue
            # A binary market is one economic unit.  If either outcome token is
            # unsafe, stop and cancel both sides of that market, not unrelated
            # markets sharing neither token nor shard.
            affected_tokens.update(market.token_ids)
            health_details.append({
                "market_id": market.market_id,
                "reason": "market feed not ready",
                "tokens": [
                    {
                        "token_id": health.token_id,
                        "reason": health.reason,
                        "connection_epoch": health.connection_epoch,
                        "snapshot_at": health.snapshot_at,
                        "gap_open": health.gap_open,
                        "rest_reconcile": self._rest_failure_reason.get(health.token_id, ""),
                    }
                    for health in unhealthy
                ],
            })

        canceled, failed = version_canceled, version_errors
        for token_id in sorted(affected_tokens):
            one, errors = self._cancel_orders(token_id, reason="token market feed gap")
            canceled += one
            failed += errors
        if not ready_targets:
            orphan_canceled, orphan_failed = self._cancel_orphan_orders(set())
            canceled += orphan_canceled
            failed += orphan_failed
            self._record_evidence_state(
                "feed_blocked", complete=False,
                details={"affected_tokens": sorted(affected_tokens)}, now=now,
            )
            return MakerCycleResult(
                iso_utc(now), len(tokens), 0, canceled, len(self.store.active_orders()),
                failed + 1, 0.0,
                health_details or [{"reason": "no market has a current token snapshot and healthy feed"}],
                fills_recorded=fills, gate_status="blocked",
            )
        feed_ready_targets = [
            market for market in ready_targets
            if all(self._book_eligible(self.book_manager.book(token)) for token in market.token_ids)
        ]
        quote_plans: dict[tuple[str, str], dict[str, Any]] = {}
        ranked_targets: list[tuple[int, float, str, TargetMarket]] = []
        for market in feed_ready_targets:
            token_scores = []
            token_evidence: list[dict[str, Any]] = []
            has_inventory = False
            for token_id in market.token_ids:
                book = self.book_manager.book(token_id)
                if book is None:
                    continue
                inventory = self.store.inventory(
                    self.config.mode,
                    token_id,
                    strategy_version=self.config.maker_strategy_version,
                    data_quality_version=self.config.maker_evidence_version,
                )
                has_inventory = has_inventory or inventory.shares > 1e-9
                prices, toxicity, arrival_sensitivity = self._market_state(token_id)
                sigma = estimate_sigma(prices)
                quote = self.strategy.quote(
                    book, inventory_shares=inventory.shares,
                    inventory_cost_usdc=inventory.cost_basis_usdc, sigma=sigma,
                    horizon_seconds=self.config.maker_requote_interval_seconds,
                    k=arrival_sensitivity, toxicity=toxicity,
                )
                if quote is None:
                    continue
                statistics = self._market_statistics(
                    market, token_id, book, bid_price=quote.bid_price,
                    bid_size=quote.bid_size,
                )
                economics = self._economics.score(
                    market,
                    statistics,
                    observed_at=now,
                )
                quote_plans[(market.market_id, token_id)] = {
                    "book": book, "inventory": inventory, "quote": quote,
                    "sigma": sigma, "toxicity": toxicity, "economics": economics,
                    "statistics": statistics,
                }
                token_scores.append(economics.score)
                token_evidence.append({
                    "token_id": token_id,
                    "score": economics.score,
                    "economically_eligible": economics.economically_eligible,
                    "forward_evidence_complete": self._forward_evidence_complete(economics, statistics),
                    "buy_allowed": self._buy_score_allowed(economics, statistics),
                    "evidence_ratio": economics.evidence_ratio,
                    "fill_probability": economics.fill_probability,
                    "expected_net_ev_usdc": economics.expected_net_ev_usdc,
                    "expected_net_ev_lcb_usdc": economics.expected_net_ev_lcb_usdc,
                    "expected_value_eligible": economics.expected_value_eligible,
                    "missing_fields": list(economics.missing_fields),
                    "component_scores": dict(economics.component_scores),
                    "reasons": list(economics.reasons),
                })
            if token_scores and (
                has_inventory
                or any(
                    self._buy_score_allowed(
                        quote_plans[(market.market_id, token)]["economics"],
                        quote_plans[(market.market_id, token)]["statistics"],
                    )
                    for token in market.token_ids
                    if (market.market_id, token) in quote_plans
                )
            ):
                ranked_targets.append(
                    (0 if has_inventory else 1, -max(token_scores), market.market_id, market),
                )
            elif token_scores:
                health_details.append({
                    "market_id": market.market_id,
                    "reason": "market economics below forward-evidence threshold",
                    "scores": [round(value, 3) for value in token_scores],
                    "token_evidence": token_evidence,
                })
        ranked_targets.sort(key=lambda row: row[:3])
        targets = [row[3] for row in ranked_targets[: self.config.maker_max_markets]]
        eligible_tokens = {token for market in targets for token in market.token_ids}
        if not targets:
            orphan_canceled, orphan_failed = self._cancel_orphan_orders(set())
            canceled += orphan_canceled
            failed += orphan_failed
            mids = {
                token: book.mid_price()
                for token in tokens
                if token_health[token].ready
                and (book := self.book_manager.book(token)) is not None
            }
            terminal_prices = {
                token: payout.payout_rate for token, payout in self._terminal_payouts.items()
            }
            try:
                metrics = self.store.snapshot_metrics(
                    self.config.mode,
                    mids,
                    terminal_prices=terminal_prices,
                    strategy_version=self.config.maker_strategy_version,
                    data_quality_version=self.config.maker_evidence_version,
                )
                lifetime_metrics = self.store.lifetime_metrics(
                    self.config.mode,
                    mids,
                    terminal_prices=terminal_prices,
                )
            except IncompleteMakerValuationError as exc:
                self._record_evidence_state(
                    "economic_abstain_valuation_incomplete", complete=False,
                    details={"missing_tokens": list(exc.token_ids)}, now=now,
                )
                metrics = {}
                lifetime_metrics = {}
            return MakerCycleResult(
                iso_utc(now), len(tokens), 0, canceled, len(self.store.active_orders()),
                failed, 0.0,
                health_details + [{"reason": "no market currently has deployable positive-economics evidence"}],
                fills_recorded=fills,
                gate_status="economic_abstain" if metrics else "blocked",
                metrics=metrics,
                lifetime_metrics=lifetime_metrics,
            )
        submitted = 0
        errors = failed
        orphan_canceled, orphan_errors = self._cancel_orphan_orders(eligible_tokens)
        canceled += orphan_canceled
        errors += orphan_errors
        details: list[dict[str, Any]] = list(health_details)
        valuation_mids = {
            token: book.mid_price()
            for token in tokens
            if token_health[token].ready
            and (book := self.book_manager.book(token)) is not None
        }
        terminal_prices = {
            token: payout.payout_rate for token, payout in self._terminal_payouts.items()
        }
        valuation_prices = {**valuation_mids, **terminal_prices}
        strategy_inventories = self.store.inventories(
            self.config.mode,
            strategy_version=self.config.maker_strategy_version,
            data_quality_version=self.config.maker_evidence_version,
        )
        missing_inventory_prices = [
            inventory.token_id
            for inventory in strategy_inventories
            if inventory.token_id not in valuation_prices
            or (
                inventory.token_id not in terminal_prices
                and not 0 < float(valuation_prices[inventory.token_id]) < 1
            )
            or (
                inventory.token_id in terminal_prices
                and not 0 <= float(valuation_prices[inventory.token_id]) <= 1
            )
        ]
        if missing_inventory_prices:
            orphan_canceled, orphan_failed = self._cancel_orphan_orders(set())
            canceled += orphan_canceled
            errors += orphan_failed
            self._record_evidence_state(
                "inventory_valuation_incomplete", complete=False,
                details={"missing_tokens": sorted(missing_inventory_prices)}, now=now,
            )
            return MakerCycleResult(
                iso_utc(now), len(tokens), 0, canceled, len(self.store.active_orders()),
                errors + 1, 0.0,
                details + [{"reason": "strategy inventory lacks a current healthy valuation",
                            "tokens": sorted(missing_inventory_prices)}],
                fills_recorded=fills, gate_status="blocked",
            )
        inventory_total = sum(
            abs(inventory.shares * valuation_prices[inventory.token_id])
            for inventory in strategy_inventories
        )
        committed_notional, trimmed, trim_errors = self._trim_order_exposure(
            [token for market in targets for token in market.token_ids],
            max_order_risk=self.config.maker_max_total_exposure_usdc - inventory_total,
        )
        canceled += trimmed
        errors += trim_errors
        degraded = len(ready_targets) < selected_target_count or len(targets) < self.config.maker_min_markets
        if len(targets) < self.config.maker_min_markets:
            details.append({
                "reason": "healthy markets below configured diversification target; unaffected markets remain active",
                "healthy_markets": len(targets),
                "target_markets": self.config.maker_min_markets,
            })
        for market in targets:
            for index, token_id in enumerate(market.token_ids):
                complement = market.token_ids[1 - index]
                plan = quote_plans.get((market.market_id, token_id))
                if plan is None:
                    continue
                book = plan["book"]
                inventory = plan["inventory"]
                quote = plan["quote"]
                sigma = float(plan["sigma"])
                toxicity = float(plan["toxicity"])
                economics = plan["economics"]
                statistics = plan["statistics"]
                free_risk_budget = max(
                    0.0,
                    self.config.maker_max_total_exposure_usdc - inventory_total - committed_notional,
                )
                executable = self._executability.evaluate_two_sided(
                    token_id=token_id,
                    bid_price=quote.bid_price,
                    bid_size=quote.bid_size,
                    ask_price=quote.ask_price,
                    ask_size=quote.ask_size,
                    availability=MakerInventoryAvailability(
                        cash_usdc=free_risk_budget,
                        token_shares={token_id: max(0.0, inventory.shares)},
                    ),
                    minimum_order_shares=1.0,
                    minimum_order_notional_usdc=self.config.clob_min_order_usdc,
                )
                desired: list[tuple[str, float, float]] = []
                if executable.buy.allowed and self._buy_score_allowed(economics, statistics):
                    desired.append(("BUY", quote.bid_price, executable.buy.executable_size))
                if executable.sell.allowed:
                    # Inventory-reducing exits remain available even if the
                    # market is no longer attractive for adding risk.
                    desired.append(("SELL", quote.ask_price, executable.sell.executable_size))
                kept, old_canceled, old_errors = self._reconcile_existing_quotes(
                    token_id, desired, book.tick_size
                )
                canceled += old_canceled
                errors += old_errors
                for side, price, size in desired:
                    if size <= 0:
                        continue
                    if side in kept:
                        continue
                    incremental_risk = price * size if side == "BUY" else 0.0
                    if inventory_total + committed_notional + incremental_risk > self.config.maker_max_total_exposure_usdc:
                        continue
                    best_bid = book.best_bid()
                    best_ask = book.best_ask()
                    ok, reason = self._submit(
                        market, token_id, complement, side, price, size, book,
                        diagnostics={
                            "best_bid": best_bid.price if best_bid else None,
                            "best_ask": best_ask.price if best_ask else None,
                            "mid": book.mid_price(),
                            "quote_distance_ticks": round(
                                abs(book.mid_price() - price) / book.tick_size, 6,
                            ),
                            "queue_ahead_shares": self._queue_at_price(book, side, price),
                            "arrival_rate_per_minute": statistics.trade_arrival_rate_per_minute,
                            "maker_markout_1s": statistics.maker_markout_1s,
                            "maker_markout_10s": statistics.maker_markout_10s,
                            "maker_markout_60s": statistics.maker_markout_60s,
                            "markout_sample_count": statistics.markout_sample_count,
                            "maker_markout_stderr": statistics.maker_markout_stderr,
                            "economics_score": economics.score,
                            "fill_probability": economics.fill_probability,
                            "expected_net_ev_usdc": economics.expected_net_ev_usdc,
                            "expected_net_ev_lcb_usdc": economics.expected_net_ev_lcb_usdc,
                            "expected_value_eligible": economics.expected_value_eligible,
                        },
                    )
                    submitted += int(ok)
                    if ok:
                        committed_notional += incremental_risk
                    errors += int(not ok and reason not in {"insufficient confirmed maker inventory"})
                details.append({
                    "market_id": market.market_id, "token_id": token_id,
                    "bid": quote.bid_price, "ask": quote.ask_price,
                    "spread": quote.spread, "sigma": sigma,
                    "toxicity": toxicity,
                    "inventory_shares": inventory.shares,
                    "best_bid": book.best_bid().price if book.best_bid() else None,
                    "best_ask": book.best_ask().price if book.best_ask() else None,
                    "queue_ahead_buy_shares": self._queue_at_price(book, "BUY", quote.bid_price),
                    "quote_distance_from_mid_cents": statistics.quote_distance_from_mid_cents,
                    "trade_arrival_rate_per_minute": statistics.trade_arrival_rate_per_minute,
                    "maker_markout_1s": statistics.maker_markout_1s,
                    "maker_markout_10s": statistics.maker_markout_10s,
                    "maker_markout_60s": statistics.maker_markout_60s,
                    "markout_sample_count": statistics.markout_sample_count,
                    "maker_markout_stderr": statistics.maker_markout_stderr,
                    "economics_score": economics.score,
                    "economically_eligible": economics.economically_eligible,
                    "fill_probability": economics.fill_probability,
                    "expected_net_ev_usdc": economics.expected_net_ev_usdc,
                    "expected_net_ev_lcb_usdc": economics.expected_net_ev_lcb_usdc,
                    "expected_value_eligible": economics.expected_value_eligible,
                    "research_eligible": self._buy_score_allowed(economics, statistics),
                    "forward_evidence_complete": self._forward_evidence_complete(economics, statistics),
                    "evidence_ratio": economics.evidence_ratio,
                    "missing_fields": list(economics.missing_fields),
                    "economics_components": dict(economics.component_scores),
                    "economics_reasons": list(economics.reasons),
                    "buy_executability": executable.buy.reason,
                    "sell_executability": executable.sell.reason,
                })
        resting = len(self.store.active_orders())
        gate_status = "degraded" if degraded else "shadow"
        if self.config.mode is ExecutionMode.LIVE:
            live_reason = self.gate.evaluate(self.config.maker_order_size_usdc).reason
            gate_status = f"degraded: {live_reason}" if degraded else live_reason
        try:
            metrics = self.store.snapshot_metrics(
                self.config.mode,
                valuation_mids,
                terminal_prices=terminal_prices,
                strategy_version=self.config.maker_strategy_version,
                data_quality_version=self.config.maker_evidence_version,
            )
            lifetime_metrics = self.store.lifetime_metrics(
                self.config.mode,
                valuation_mids,
                terminal_prices=terminal_prices,
            )
        except IncompleteMakerValuationError as exc:
            self._record_evidence_state(
                "metric_valuation_incomplete", complete=False,
                details={"missing_tokens": list(exc.token_ids)}, now=now,
            )
            self._kill_switch("maker metric valuation incomplete")
            return MakerCycleResult(
                iso_utc(now), len(tokens), submitted, canceled + resting,
                len(self.store.active_orders()), errors + 1, inventory_total,
                details[:19] + [{"reason": str(exc)}], fills, "blocked", {},
            )
        return MakerCycleResult(
            iso_utc(now), len(tokens), submitted, canceled, resting, errors,
            inventory_total, details[:20], fills, gate_status, metrics, lifetime_metrics,
        )

    def _write_state(self, result: MakerCycleResult) -> None:
        payload = {
            "running": self._running, "last_cycle": result.timestamp,
            "strategy_version": self.config.maker_strategy_version,
            "data_quality_version": self.config.maker_data_quality_version,
            "evidence_version": self.config.maker_evidence_version,
            "evidence_profile": self.config.maker_evidence_profile,
            "mode": self.config.mode.value, "tokens_evaluated": result.tokens_evaluated,
            "orders_submitted": result.orders_submitted, "orders_canceled": result.orders_canceled,
            "resting_count": result.resting_count, "fills_recorded": result.fills_recorded,
            "errors": result.errors, "inventory_total_usdc": result.inventory_total_usdc,
            "gate_status": result.gate_status, "details": result.details,
            "metrics": result.metrics or {},
            "lifetime_metrics": result.lifetime_metrics or {},
        }
        self._state_file.parent.mkdir(parents=True, exist_ok=True)
        temporary = self._state_file.with_suffix(".tmp")
        temporary.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(temporary, self._state_file)

    def run_loop(self, *, interval_seconds: int | None = None) -> None:
        interval = interval_seconds or self.config.maker_requote_interval_seconds
        self._running = True
        stop_requested = False

        def request_stop(_signum, _frame):
            nonlocal stop_requested
            stop_requested = True

        previous_term = signal.signal(signal.SIGTERM, request_stop)
        previous_int = signal.signal(signal.SIGINT, request_stop)
        try:
            while not stop_requested:
                started = time.monotonic()
                try:
                    result = self.run_once()
                    self._write_state(result)
                except Exception:
                    LOGGER.exception("maker cycle failed")
                    try:
                        self._kill_switch("cycle failure kill switch")
                    except Exception:
                        LOGGER.exception("maker kill-switch cancellation failed")
                time.sleep(max(self.config.maker_event_poll_seconds, interval - (time.monotonic() - started)))
        finally:
            self._running = False
            signal.signal(signal.SIGTERM, previous_term)
            signal.signal(signal.SIGINT, previous_int)
            try:
                self._kill_switch("worker shutdown")
            except Exception:
                pass
            self._rest_executor.shutdown(wait=False, cancel_futures=True)


def build_venue(config: CoreConfig) -> ShadowVenue | PyClobVenue:
    if config.mode is ExecutionMode.LIVE and config.live_enabled:
        from .client_builder import build_clob_client
        return PyClobVenue(build_clob_client())
    return ShadowVenue()
