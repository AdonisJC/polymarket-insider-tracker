"""In-memory live order book maintained from CLOB WebSocket events.

The CLOB stream delivers BOOK_SNAPSHOT (full state), BOOK_DELTA (incremental
level changes), and BEST_BID_ASK (top-of-book updates).  This module applies
those events to maintain a per-token order book that the market maker reads
to compute quotes.

The book is a simple sorted structure: bids (buy orders) sorted descending by
price, asks (sell orders) sorted ascending by price.  Each level has a
cumulative size.  Snapshots replace the entire book; deltas update individual
levels (add/replace/remove).
"""

from __future__ import annotations

from dataclasses import dataclass, field
import logging
from typing import Iterable, Mapping

from .contracts import CanonicalEvent, iso_utc, parse_utc, utc_now

LOGGER = logging.getLogger(__name__)

_PRICE_TICK = 0.001


@dataclass(slots=True)
class BookLevel:
    price: float
    size: float


@dataclass(slots=True)
class OrderBook:
    token_id: str
    bids: list[BookLevel] = field(default_factory=list)
    asks: list[BookLevel] = field(default_factory=list)
    last_update_ts: str = ""
    last_ws_snapshot_ts: str = ""
    tick_size: float = 0.01

    def best_bid(self) -> BookLevel | None:
        return self.bids[0] if self.bids else None

    def best_ask(self) -> BookLevel | None:
        return self.asks[0] if self.asks else None

    def mid_price(self) -> float:
        bid = self.best_bid()
        ask = self.best_ask()
        if bid and ask:
            return (bid.price + ask.price) / 2.0
        if bid:
            return bid.price
        if ask:
            return ask.price
        return 0.0

    def spread(self) -> float:
        bid = self.best_bid()
        ask = self.best_ask()
        if bid and ask:
            return ask.price - bid.price
        return 1.0

    def depth_usdc(self, side: str, levels: int = 5) -> float:
        book = self.bids if side.upper() == "BUY" else self.asks
        total = 0.0
        for level in book[:levels]:
            total += level.price * level.size
        return total

    def is_two_sided(self) -> bool:
        return bool(self.bids) and bool(self.asks)


@dataclass(frozen=True, slots=True)
class BookHealth:
    token_id: str
    ready: bool
    transport_healthy: bool
    snapshot_current: bool
    fresh: bool
    two_sided: bool
    gap_open: bool
    connection_epoch: str = ""
    snapshot_at: str = ""
    last_update_at: str = ""
    reason: str = ""


class LiveOrderBookManager:
    """Maintains a collection of live order books indexed by token_id.

    Consume canonical events from the CLOB market stream to keep the books
    current.  The market maker reads from this manager to get real-time
    top-of-book, spread, and depth for quote computation.
    """

    def __init__(self) -> None:
        self._books: dict[str, OrderBook] = {}

    def book(self, token_id: str) -> OrderBook | None:
        return self._books.get(token_id)

    def all_tokens(self) -> Iterable[str]:
        return tuple(self._books.keys())

    def health(
        self,
        token_id: str,
        *,
        max_age_seconds: int,
        require_ws: bool,
        transport_healthy: bool = False,
        connection_epoch: str = "",
        gap_open: bool = True,
        transport_reason: str = "",
    ) -> BookHealth:
        """Return fail-closed readiness without mutating book timestamps.

        A transport heartbeat proves only that a shard is connected.  When WS
        is required, the token must also have received a BOOK_SNAPSHOT during
        the shard's current connection epoch.  REST reconciliation may refresh
        book levels, but it cannot close a WebSocket evidence gap.
        """
        book = self.book(token_id)
        two_sided = bool(book and book.is_two_sided())
        last_update = str(book.last_update_ts) if book else ""
        snapshot_at = str(book.last_ws_snapshot_ts) if book else ""
        event_fresh = False
        if last_update:
            try:
                event_fresh = (utc_now() - parse_utc(last_update)).total_seconds() <= max_age_seconds
            except ValueError:
                event_fresh = False

        snapshot_current = not require_ws
        if require_ws and snapshot_at and connection_epoch:
            try:
                snapshot_current = parse_utc(snapshot_at) >= parse_utc(connection_epoch)
            except ValueError:
                snapshot_current = False
        effective_transport = transport_healthy if require_ws else True
        effective_gap = (gap_open or not snapshot_current) if require_ws else False
        # On a continuous WebSocket epoch, silence for one token means its book
        # did not change.  The shard heartbeat plus a current-epoch snapshot is
        # the freshness proof; applying a wall-clock TTL to token deltas would
        # incorrectly block every quiet market.  REST-only books still require
        # a recent local refresh.
        fresh = (
            effective_transport and snapshot_current and not effective_gap
            if require_ws
            else event_fresh
        )
        ready = effective_transport and snapshot_current and fresh and two_sided and not effective_gap
        reasons = []
        if not effective_transport:
            reasons.append(transport_reason or "CLOB transport unavailable")
        if not snapshot_current:
            reasons.append("current connection epoch has no token snapshot")
        if not fresh:
            reasons.append("book is stale")
        if not two_sided:
            reasons.append("book is not two-sided")
        return BookHealth(
            token_id=token_id,
            ready=ready,
            transport_healthy=effective_transport,
            snapshot_current=snapshot_current,
            fresh=fresh,
            two_sided=two_sided,
            gap_open=effective_gap,
            connection_epoch=connection_epoch,
            snapshot_at=snapshot_at,
            last_update_at=last_update,
            reason="; ".join(reasons),
        )

    def apply_event(self, event: CanonicalEvent) -> None:
        if not event.token_id:
            return
        etype = event.event_type
        if etype == "BOOK_SNAPSHOT":
            self._apply_snapshot(event)
        elif etype.startswith("BOOK_DELTA:"):
            self._apply_delta(event)
        elif etype == "BEST_BID_ASK":
            self._apply_best_bid_ask(event)
        elif etype == "TICK_SIZE_CHANGE":
            self._apply_tick_size(event)

    def apply_events(self, events: Iterable[CanonicalEvent]) -> None:
        for event in events:
            self.apply_event(event)

    def _ensure_book(self, token_id: str) -> OrderBook:
        book = self._books.get(token_id)
        if book is None:
            book = OrderBook(token_id=token_id)
            self._books[token_id] = book
        return book

    def _parse_levels(self, payload: Mapping, key: str) -> list[BookLevel]:
        raw = payload.get(key) or payload.get(key.lower()) or []
        levels: list[BookLevel] = []
        if isinstance(raw, list):
            for entry in raw:
                if isinstance(entry, Mapping):
                    try:
                        price = float(entry.get("price", 0))
                        size = float(entry.get("size", 0))
                    except (TypeError, ValueError):
                        continue
                    if price > 0 and size > 0:
                        levels.append(BookLevel(price=price, size=size))
                elif isinstance(entry, (list, tuple)) and len(entry) >= 2:
                    try:
                        price = float(entry[0])
                        size = float(entry[1])
                    except (TypeError, ValueError, IndexError):
                        continue
                    if price > 0 and size > 0:
                        levels.append(BookLevel(price=price, size=size))
        return levels

    def _apply_snapshot(self, event: CanonicalEvent) -> None:
        book = self._ensure_book(event.token_id)
        payload = event.payload
        record = payload.get("record") or payload.get("message") or payload
        book.bids = sorted(self._parse_levels(record, "bids"), key=lambda x: x.price, reverse=True)
        book.asks = sorted(self._parse_levels(record, "asks"), key=lambda x: x.price)
        book.last_update_ts = event.available_at.isoformat()
        book.last_ws_snapshot_ts = str(
            event.payload.get("snapshot_at") or event.available_at.isoformat()
        )

    def _apply_delta(self, event: CanonicalEvent) -> None:
        book = self._ensure_book(event.token_id)
        payload = event.payload
        record = payload.get("record") or payload.get("message") or payload
        try:
            price = float(record.get("price", 0))
            size = float(record.get("size", 0))
        except (TypeError, ValueError):
            return
        if price <= 0:
            return
        side = str(record.get("side", "")).upper()
        levels = book.bids if side == "BUY" else book.asks
        if size <= 0:
            filtered = [lv for lv in levels if abs(lv.price - price) > _PRICE_TICK]
            if side == "BUY":
                book.bids = filtered
            else:
                book.asks = filtered
        else:
            updated = False
            for lv in levels:
                if abs(lv.price - price) <= _PRICE_TICK:
                    lv.size = size
                    updated = True
                    break
            if not updated:
                levels.append(BookLevel(price=price, size=size))
            if side == "BUY":
                book.bids = sorted(levels, key=lambda x: x.price, reverse=True)
            else:
                book.asks = sorted(levels, key=lambda x: x.price)
        book.last_update_ts = event.available_at.isoformat()

    def _apply_best_bid_ask(self, event: CanonicalEvent) -> None:
        book = self._ensure_book(event.token_id)
        payload = event.payload
        record = payload.get("record") or payload.get("message") or payload
        try:
            bid_price = float(record.get("bid", record.get("best_bid", 0)))
            bid_size = float(record.get("bid_size", record.get("best_bid_size", 0)))
            ask_price = float(record.get("ask", record.get("best_ask", 0)))
            ask_size = float(record.get("ask_size", record.get("best_ask_size", 0)))
        except (TypeError, ValueError):
            return
        if bid_price > 0:
            book.bids = [lv for lv in book.bids if abs(lv.price - bid_price) > _PRICE_TICK]
            if bid_size > 0:
                book.bids.append(BookLevel(price=bid_price, size=bid_size))
            book.bids.sort(key=lambda x: x.price, reverse=True)
        if ask_price > 0:
            book.asks = [lv for lv in book.asks if abs(lv.price - ask_price) > _PRICE_TICK]
            if ask_size > 0:
                book.asks.append(BookLevel(price=ask_price, size=ask_size))
            book.asks.sort(key=lambda x: x.price)
        book.last_update_ts = event.available_at.isoformat()

    def _apply_tick_size(self, event: CanonicalEvent) -> None:
        book = self._ensure_book(event.token_id)
        payload = event.payload
        record = payload.get("record") or payload.get("message") or payload
        try:
            tick = float(record.get("new_tick_size", record.get("tick_size", 0)))
        except (TypeError, ValueError):
            return
        if tick in {0.1, 0.01, 0.001, 0.0001}:
            book.tick_size = tick
            book.last_update_ts = event.available_at.isoformat()

    def reconcile_from_rest(self, token_id: str, bids: list[Mapping], asks: list[Mapping]) -> None:
        """Replace the book with a REST /book response (authoritative snapshot)."""
        book = self._ensure_book(token_id)
        parsed_bids: list[BookLevel] = []
        for entry in bids:
            try:
                price = float(entry.get("price", 0))
                size = float(entry.get("size", entry.get("shares", 0)))
            except (TypeError, ValueError):
                continue
            if price > 0 and size > 0:
                parsed_bids.append(BookLevel(price=price, size=size))
        parsed_asks: list[BookLevel] = []
        for entry in asks:
            try:
                price = float(entry.get("price", 0))
                size = float(entry.get("size", entry.get("shares", 0)))
            except (TypeError, ValueError):
                continue
            if price > 0 and size > 0:
                parsed_asks.append(BookLevel(price=price, size=size))
        book.bids = sorted(parsed_bids, key=lambda x: x.price, reverse=True)
        book.asks = sorted(parsed_asks, key=lambda x: x.price)
        raw = None
        if bids:
            raw = bids[0].get("tick_size") if isinstance(bids[0], Mapping) else None
        try:
            tick = float(raw) if raw is not None else book.tick_size
        except (TypeError, ValueError):
            tick = book.tick_size
        if tick in {0.1, 0.01, 0.001, 0.0001}:
            book.tick_size = tick
        book.last_update_ts = iso_utc(utc_now())
