"""Official public CLOB market-channel ingestion."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import random
import socket
import time
from typing import Any, Callable, Iterable, Mapping, Sequence

from .book_builder import LiveOrderBookManager
from .contracts import CanonicalEvent, parse_utc, stable_id, utc_now
from .event_store import EventStore


MARKET_CHANNEL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
LOGGER = logging.getLogger(__name__)
HEARTBEAT_INTERVAL_SECONDS = 10.0
HEARTBEAT_TIMEOUT_SECONDS = 60.0
DATA_STALENESS_TIMEOUT_SECONDS = 300.0
WATERMARK_INTERVAL_SECONDS = 10.0
STABLE_CONNECTION_SECONDS = 60.0
INITIAL_BACKOFF_SECONDS = 1.0
MAX_BACKOFF_SECONDS = 30.0
SEND_TIMEOUT_SECONDS = 10.0
PERSISTENCE_QUEUE_SIZE = 128
MICROBATCH_INTERVAL_SECONDS = 0.5
MICROBATCH_MAX_EVENTS = 1_000
MICROBATCH_MAX_FRAMES = 500
BOOK_STATE_LEVELS = 50
WATCHDOG_NOTIFY_SECONDS = 300.0
NOTIFY_SOCKET_ENV = "NOTIFY_SOCKET"


def _sd_notify(state: str) -> None:
    """Best-effort systemd readiness/watchdog notification via NOTIFY_SOCKET."""

    raw = os.environ.get(NOTIFY_SOCKET_ENV)
    if not raw or not hasattr(socket, "AF_UNIX"):
        return
    if raw[0] == "@":
        raw = "\0" + raw[1:]
    try:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        try:
            sock.connect(raw)
            sock.sendall(state.encode("utf-8"))
        finally:
            sock.close()
    except OSError:
        pass


class PersistenceBackpressureError(RuntimeError):
    """The bounded persistence queue cannot accept another market event."""


@dataclass(slots=True)
class _PersistenceCommand:
    action: Callable[[], None]
    error_signal: asyncio.Future[Exception] | None = None
    acknowledgment: asyncio.Future[None] | None = None


def token_shard_index(token_id: str, shard_count: int) -> int:
    """Stable token-to-connection assignment for a process generation."""

    count = max(1, int(shard_count))
    digest = stable_id("clob_token_shard", {"token_id": str(token_id)})
    return int(digest[-16:], 16) % count


def shard_membership_digest(tokens: Iterable[str]) -> str:
    return stable_id(
        "clob_shard_membership",
        {"tokens": sorted(str(token) for token in tokens if token)},
    )[-16:]


def token_membership_id(token_id: str) -> str:
    return stable_id("clob_token_membership", {"token_id": str(token_id)})[-16:]


def _iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _reconnect_schedule(backoff_cap: float, connected_for: float) -> tuple[float, float]:
    """Return a full-jitter delay and the next exponential cap.

    A TCP handshake alone isn't evidence of a recovered path.  Only an epoch
    that survives for a full minute earns a reset to the initial backoff.
    """

    cap = max(INITIAL_BACKOFF_SECONDS, float(backoff_cap))
    if connected_for >= STABLE_CONNECTION_SECONDS:
        cap = INITIAL_BACKOFF_SECONDS
    delay = random.uniform(0.0, cap)
    return delay, min(MAX_BACKOFF_SECONDS, cap * 2.0)


def _event_time(value: Any, fallback: datetime) -> datetime:
    try:
        raw = float(value)
    except (TypeError, ValueError):
        return fallback
    if raw > 10_000_000_000:
        raw /= 1000.0
    try:
        return datetime.fromtimestamp(raw, tz=timezone.utc)
    except (OSError, OverflowError, ValueError):
        return fallback


def normalize_market_message(payload: Mapping[str, Any], received_at: datetime | None = None) -> tuple[CanonicalEvent, ...]:
    received_at = received_at or utc_now()
    event_type = str(payload.get("event_type") or "").lower()
    market_id = str(payload.get("market") or payload.get("condition_id") or "")
    timestamp = _event_time(payload.get("timestamp"), received_at)
    # Source and host clocks can differ by milliseconds.  Availability is the
    # conservative later instant; no decision may use the event before then.
    available_at = max(received_at, timestamp)
    records: list[tuple[str, Mapping[str, Any]]] = []
    if event_type == "price_change":
        for index, row in enumerate(payload.get("price_changes") or []):
            if isinstance(row, Mapping):
                records.append((f"BOOK_DELTA:{index}", row))
    else:
        records.append((event_type.upper(), payload))

    events = []
    for subtype, row in records:
        token_id = str(row.get("asset_id") or payload.get("asset_id") or "")
        if event_type == "price_change":
            # A price-change frame commonly contains two outcome records.  Do
            # not duplicate the complete parent array into every normalized
            # row; the record plus stable parent metadata is the source fact.
            message = {key: value for key, value in payload.items() if key != "price_changes"}
            source_payload = {"message": message, "record": dict(row)}
        else:
            # For non-array messages row is payload.  Storing it twice made
            # every full book snapshot roughly twice as large.
            source_payload = {"message": dict(payload)}
        source_id = stable_id(
            "clob_message",
            {
                "event_type": event_type,
                "subtype": subtype,
                "market": market_id,
                "token": token_id,
                "timestamp": payload.get("timestamp"),
                "hash": row.get("hash") or payload.get("hash") or "",
                "record": dict(row),
            },
        )
        side = str(row.get("side") or "").upper()
        try:
            price = float(row["price"]) if row.get("price") is not None else None
            shares = float(row.get("size") or 0)
        except (TypeError, ValueError):
            price, shares = None, 0.0
        canonical_type = {
            "last_trade_price": "CLOB_TRADE",
            "book": "BOOK_SNAPSHOT",
            "price_change": subtype,
            "best_bid_ask": "BEST_BID_ASK",
            "tick_size_change": "TICK_SIZE_CHANGE",
            "new_market": "MARKET_CREATED",
            "market_resolved": "MARKET_RESOLVED",
        }.get(event_type, f"CLOB_{event_type.upper() or 'UNKNOWN'}")
        events.append(
            CanonicalEvent(
                event_id=stable_id("event", {"source": "clob_market_ws", "source_id": source_id}),
                source="clob_market_ws",
                source_id=source_id,
                event_time=timestamp,
                available_at=available_at,
                ingested_at=available_at,
                event_type=canonical_type,
                market_id=market_id,
                token_id=token_id,
                economic_side=side if side in {"BUY", "SELL"} else "",
                shares=max(0.0, shares),
                notional_usdc=max(0.0, shares * price) if price is not None else 0.0,
                price=price if price is not None and 0 <= price <= 1 else None,
                normalizer_version="clob-market-v1",
                quality="complete" if token_id and market_id else "partial_identity",
                payload=source_payload,
            )
        )
    return tuple(events)


class CLOBMarketStream:
    def __init__(
        self,
        event_store: EventStore,
        *,
        endpoint: str = MARKET_CHANNEL,
        shard_size: int = 750,
        heartbeat_interval_seconds: float = HEARTBEAT_INTERVAL_SECONDS,
        heartbeat_timeout_seconds: float = HEARTBEAT_TIMEOUT_SECONDS,
        data_staleness_timeout_seconds: float = DATA_STALENESS_TIMEOUT_SECONDS,
        watchdog_notify_seconds: float = WATCHDOG_NOTIFY_SECONDS,
        watermark_interval_seconds: float = WATERMARK_INTERVAL_SECONDS,
        send_timeout_seconds: float = SEND_TIMEOUT_SECONDS,
        persistence_queue_size: int = PERSISTENCE_QUEUE_SIZE,
        microbatch_interval_seconds: float = MICROBATCH_INTERVAL_SECONDS,
        microbatch_max_events: int = MICROBATCH_MAX_EVENTS,
        microbatch_max_frames: int = MICROBATCH_MAX_FRAMES,
    ):
        self.event_store = event_store
        self.endpoint = endpoint
        self.shard_size = max(1, int(shard_size))
        self.heartbeat_interval_seconds = max(0.001, float(heartbeat_interval_seconds))
        self.heartbeat_timeout_seconds = max(
            self.heartbeat_interval_seconds, float(heartbeat_timeout_seconds),
        )
        self.data_staleness_timeout_seconds = max(
            self.heartbeat_timeout_seconds, float(data_staleness_timeout_seconds),
        )
        self.watchdog_notify_seconds = max(1.0, float(watchdog_notify_seconds))
        self.watermark_interval_seconds = max(0.0, float(watermark_interval_seconds))
        self.send_timeout_seconds = max(0.1, float(send_timeout_seconds))
        self.persistence_queue_size = max(1, int(persistence_queue_size))
        self.microbatch_interval_seconds = max(0.001, float(microbatch_interval_seconds))
        self.microbatch_max_events = max(1, int(microbatch_max_events))
        self.microbatch_max_frames = max(1, int(microbatch_max_frames))
        self._last_watermark_write: dict[str, float] = {}

    async def _send_with_deadline(self, socket: Any, payload: str) -> None:
        # asyncio.wait_for uses the event loop's monotonic clock.
        await asyncio.wait_for(socket.send(payload), timeout=self.send_timeout_seconds)

    async def _send_heartbeats(self, socket: Any, connection: dict[str, Any]) -> None:
        """Send Polymarket's text heartbeat, check PONG, data staleness, and systemd watchdog."""

        last_notify = time.monotonic()
        while True:
            await asyncio.sleep(self.heartbeat_interval_seconds)
            now_monotonic = time.monotonic()
            last_ping = connection.get("last_ping_at")
            last_pong = connection.get("last_pong_at")
            if last_ping is not None and (last_pong is None or last_pong < last_ping):
                unanswered_since = connection.get("unanswered_since_monotonic")
                if (
                    unanswered_since is not None
                    and now_monotonic - float(unanswered_since) >= self.heartbeat_timeout_seconds
                ):
                    raise TimeoutError("CLOB text heartbeat PONG deadline exceeded")
            else:
                connection["unanswered_since_monotonic"] = None
            last_data_monotonic = connection.get("last_market_data_monotonic")
            if last_data_monotonic is not None:
                data_age = now_monotonic - float(last_data_monotonic)
                if data_age >= self.data_staleness_timeout_seconds:
                    raise TimeoutError(
                        "CLOB market data stale for %.0fs; reconnecting to refresh book snapshot"
                        % (data_age,)
                    )
            if now_monotonic - last_notify >= self.watchdog_notify_seconds:
                _sd_notify("WATCHDOG=1")
                last_notify = now_monotonic
            await self._send_with_deadline(socket, "PING")
            sent_at = utc_now()
            if connection.get("unanswered_since_monotonic") is None:
                connection["unanswered_since_monotonic"] = time.monotonic()
            connection["last_ping_at"] = sent_at

    async def _persistence_worker(
        self,
        queue: asyncio.Queue[_PersistenceCommand | None],
    ) -> None:
        """Run every SQLite mutation serially outside the network event loop."""

        while True:
            command = await queue.get()
            try:
                if command is None:
                    return
                try:
                    await asyncio.to_thread(command.action)
                except Exception as exc:
                    if command.error_signal is not None and not command.error_signal.done():
                        command.error_signal.set_result(exc)
                    if command.acknowledgment is not None and not command.acknowledgment.done():
                        command.acknowledgment.set_exception(exc)
                else:
                    if command.acknowledgment is not None and not command.acknowledgment.done():
                        command.acknowledgment.set_result(None)
            finally:
                queue.task_done()

    @staticmethod
    def _enqueue_persistence(
        queue: asyncio.Queue[_PersistenceCommand | None],
        action: Callable[[], None],
        error_signal: asyncio.Future[Exception],
    ) -> None:
        if error_signal.done():
            raise error_signal.result()
        try:
            queue.put_nowait(_PersistenceCommand(action, error_signal=error_signal))
        except asyncio.QueueFull as exc:
            raise PersistenceBackpressureError("CLOB persistence queue is full") from exc

    async def _persist_barrier(
        self,
        queue: asyncio.Queue[_PersistenceCommand | None],
        writer_task: asyncio.Task[None],
        action: Callable[[], None],
    ) -> None:
        acknowledgment = asyncio.get_running_loop().create_future()
        await queue.put(_PersistenceCommand(action, acknowledgment=acknowledgment))
        done, _ = await asyncio.wait(
            (acknowledgment, writer_task), return_when=asyncio.FIRST_COMPLETED,
        )
        if writer_task in done:
            await writer_task
            raise RuntimeError("CLOB persistence worker stopped unexpectedly")
        await acknowledgment

    async def _stop_persistence_worker(
        self,
        queue: asyncio.Queue[_PersistenceCommand | None],
        writer_task: asyncio.Task[None],
    ) -> None:
        if writer_task.done():
            await writer_task
            return
        await queue.put(None)
        await writer_task

    @staticmethod
    def _read_token_file(path: Path) -> tuple[str, ...]:
        values = (
            line.strip()
            for line in path.read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.lstrip().startswith("#")
        )
        return tuple(dict.fromkeys(values))

    async def _wait_for_token_change(
        self, path: Path, current: tuple[str, ...], poll_seconds: float,
    ) -> tuple[str, ...]:
        while True:
            await asyncio.sleep(max(1.0, poll_seconds))
            try:
                updated = self._read_token_file(path)
            except OSError:
                continue
            if updated != current:
                return updated

    async def run_following_file(self, path: str | Path, *, poll_seconds: float = 5.0) -> int:
        """Follow the atomic token file using in-place official subscriptions."""

        token_path = Path(path)
        tokens = self._read_token_file(token_path)
        if not tokens:
            raise ValueError("hot execution token file is empty")
        _sd_notify("READY=1")
        initialized_at = utc_now()
        shard_count = max(1, (len(tokens) + self.shard_size - 1) // self.shard_size)
        while shard_count > 1:
            initial_shards = [
                tuple(token for token in tokens if token_shard_index(token, shard_count) == index)
                for index in range(shard_count)
            ]
            if all(initial_shards):
                break
            shard_count -= 1
        initial_shards = [
            tuple(token for token in tokens if token_shard_index(token, shard_count) == index)
            for index in range(shard_count)
        ]
        generation = stable_id(
            "clob_subscription",
            {
                "ordered_tokens": list(tokens),
                "shards": [shard_membership_digest(shard) for shard in initial_shards],
                "shard_size": self.shard_size,
                "started_at": _iso(initialized_at),
            },
        )[-12:]
        update_queues: list[
            asyncio.Queue[tuple[tuple[str, ...], asyncio.Future[None]]]
        ] = [asyncio.Queue() for _ in range(shard_count)]
        stream_task = asyncio.create_task(
            self._run_generation(
                initial_shards,
                generation=generation,
                initialized_at=initialized_at,
                stop_after_messages=None,
                update_queues=update_queues,
            ),
            name="clob-hot-universe",
        )
        watch_task: asyncio.Task[tuple[str, ...]] | None = None
        current = tokens
        try:
            while True:
                watch_task = asyncio.create_task(
                    self._wait_for_token_change(token_path, current, poll_seconds),
                    name="clob-hot-universe-watch",
                )
                done, _ = await asyncio.wait(
                    (stream_task, watch_task), return_when=asyncio.FIRST_COMPLETED,
                )
                if stream_task in done:
                    return stream_task.result()
                updated = watch_task.result()
                LOGGER.info(
                    "CLOB hot universe changed (%s -> %s tokens); updating subscriptions in place",
                    len(current), len(updated),
                )
                acknowledgments = []
                for index, update_queue in enumerate(update_queues):
                    desired = tuple(
                        token for token in updated
                        if token_shard_index(token, shard_count) == index
                    )
                    acknowledgment = asyncio.get_running_loop().create_future()
                    acknowledgments.append(acknowledgment)
                    await update_queue.put((desired, acknowledgment))
                outcomes = await asyncio.gather(*acknowledgments, return_exceptions=True)
                for index, outcome in enumerate(outcomes):
                    if isinstance(outcome, BaseException):
                        LOGGER.warning(
                            "CLOB shard %s dynamic subscription failed; shard is reconnecting: %s",
                            index, outcome,
                        )
                current = updated
                watch_task = None
        finally:
            tasks: list[asyncio.Task[Any]] = [stream_task]
            if watch_task is not None:
                tasks.append(watch_task)
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    def _record_watermark(self, *, stream: str, force: bool = False, **kwargs: Any) -> bool:
        now = time.monotonic()
        last = self._last_watermark_write.get(stream)
        if (
            not force
            and last is not None
            and now - last < self.watermark_interval_seconds
        ):
            return False
        self.event_store.record_watermark(stream=stream, **kwargs)
        self._last_watermark_write[stream] = now
        return True

    @staticmethod
    def _connection_details(connection: Mapping[str, Any]) -> dict[str, str | None]:
        return {
            "connected_at": _iso(connection.get("connected_at")),
            "last_rx_at": _iso(connection.get("last_rx_at")),
            "last_ping_at": _iso(connection.get("last_ping_at")),
            "last_pong_at": _iso(connection.get("last_pong_at")),
        }

    async def run(self, asset_ids: Sequence[str], *, stop_after_messages: int | None = None) -> int:
        tokens = tuple(dict.fromkeys(str(value) for value in asset_ids if value))
        if not tokens:
            raise ValueError("at least one asset id is required")
        initialized_at = utc_now()
        shard_count = max(1, (len(tokens) + self.shard_size - 1) // self.shard_size)
        while shard_count > 1:
            shards = [
                tuple(token for token in tokens if token_shard_index(token, shard_count) == index)
                for index in range(shard_count)
            ]
            if all(shards):
                break
            shard_count -= 1
        shards = [
            tuple(token for token in tokens if token_shard_index(token, shard_count) == index)
            for index in range(shard_count)
        ]
        generation = stable_id(
            "clob_subscription",
            {
                "ordered_tokens": list(tokens),
                "shards": [shard_membership_digest(shard) for shard in shards],
                "shard_size": self.shard_size,
                "started_at": _iso(initialized_at),
            },
        )[-12:]
        return await self._run_generation(
            shards,
            generation=generation,
            initialized_at=initialized_at,
            stop_after_messages=stop_after_messages,
        )

    async def _run_generation(
        self,
        shards: Sequence[Sequence[str]],
        *,
        generation: str,
        initialized_at: datetime,
        stop_after_messages: int | None,
        update_queues: Sequence[asyncio.Queue[tuple[tuple[str, ...], asyncio.Future[None]]]] | None = None,
    ) -> int:
        queue: asyncio.Queue[_PersistenceCommand | None] = asyncio.Queue(
            maxsize=self.persistence_queue_size,
        )
        writer_task = asyncio.create_task(
            self._persistence_worker(queue), name=f"clob-persistence-{generation}",
        )

        def initialize() -> None:
            for index, shard in enumerate(shards):
                self._record_watermark(
                    source="clob_market_ws",
                    stream=f"market:{generation}:{index}",
                    covered_from=initialized_at,
                    covered_until=initialized_at,
                    observed_count=0,
                    cursor="0",
                    complete=False,
                    checked_at=initialized_at,
                    details={
                        "asset_count": len(shard), "generation": generation, "shard": index,
                        "membership_digest": shard_membership_digest(shard),
                        "membership_token_ids": [token_membership_id(token) for token in shard],
                        "token_epoch_overrides": {},
                    },
                    force=True,
                )
            self._refresh_aggregate(generation, len(shards), force=True)

        try:
            await self._persist_barrier(queue, writer_task, initialize)
            results = await asyncio.gather(
                *(
                    self._run_shard(
                        shard,
                        stream=f"market:{generation}:{index}",
                        generation=generation,
                        shard_index=index,
                        shard_count=len(shards),
                        stop_after_messages=stop_after_messages,
                        persistence_queue=queue,
                        writer_task=writer_task,
                        update_queue=(update_queues[index] if update_queues else None),
                    )
                    for index, shard in enumerate(shards)
                )
            )
            return sum(results)
        finally:
            cleanup = asyncio.create_task(
                self._stop_persistence_worker(queue, writer_task),
            )
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                await cleanup
                raise

    async def _run_shard(
        self,
        tokens: Sequence[str],
        *,
        stream: str,
        generation: str,
        shard_index: int,
        shard_count: int,
        stop_after_messages: int | None,
        persistence_queue: asyncio.Queue[_PersistenceCommand | None],
        writer_task: asyncio.Task[None],
        update_queue: asyncio.Queue[tuple[tuple[str, ...], asyncio.Future[None]]] | None,
    ) -> int:
        try:
            import websockets
        except ImportError as exc:  # pragma: no cover - deployment dependency
            raise RuntimeError("websockets dependency is required") from exc
        received = 0
        backoff = INITIAL_BACKOFF_SECONDS
        continuous_from = utc_now()
        active_tokens = set(str(token) for token in tokens if token)
        token_epoch_overrides: dict[str, datetime] = {}
        # Avoid a cold-start handshake burst against the public endpoint.
        await asyncio.sleep(min(8.0, shard_index * 0.75))
        while stop_after_messages is None or received < stop_after_messages:
            connected_monotonic: float | None = None
            connection: dict[str, Any] | None = None
            current_update_ack: asyncio.Future[None] | None = None
            pending_events: list[CanonicalEvent] = []
            pending_received_at: datetime | None = None
            pending_frames = 0
            pending_heartbeat = False
            try:
                async with websockets.connect(
                    self.endpoint,
                    # Polymarket specifies text PING/PONG heartbeats.  Control
                    # frame keepalive can falsely time out behind the host's
                    # HTTP proxy; a dedicated task below owns the heartbeat.
                    ping_interval=None,
                    open_timeout=30,
                    max_size=8 * 1024 * 1024,
                ) as socket:
                    # Reconnect starts a fresh continuous window: the server
                    # will send a BOOK_SNAPSHOT that re-syncs the book state.
                    continuous_from = utc_now()
                    connected_monotonic = time.monotonic()
                    connection = {
                        "connected_at": continuous_from,
                        "last_rx_at": None,
                        "last_ping_at": None,
                        "last_pong_at": None,
                        "last_market_data_monotonic": connected_monotonic,
                        "unanswered_since_monotonic": None,
                    }
                    token_epoch_overrides = {}
                    await self._send_with_deadline(socket, json.dumps({
                        "assets_ids": sorted(active_tokens),
                        "type": "market",
                        "custom_feature_enabled": True,
                    }))
                    heartbeat_task = asyncio.create_task(
                        self._send_heartbeats(socket, connection),
                        name=f"clob-heartbeat-{shard_index}",
                    )
                    persistence_error: asyncio.Future[Exception] = (
                        asyncio.get_running_loop().create_future()
                    )
                    receive_task = asyncio.create_task(socket.recv())
                    update_task = (
                        asyncio.create_task(update_queue.get())
                        if update_queue is not None
                        else None
                    )
                    flush_timer = asyncio.create_task(
                        asyncio.sleep(self.microbatch_interval_seconds),
                    )
                    epoch_complete = False
                    book_manager = LiveOrderBookManager()
                    snapshot_tokens: set[str] = set()
                    book_market_ids: dict[str, str] = {}
                    pending_book_tokens: set[str] = set()

                    def materialize_book_states(
                        token_ids: Iterable[str], captured_at: datetime,
                    ) -> tuple[dict[str, Any], ...]:
                        states: list[dict[str, Any]] = []
                        for token_id in sorted(token_ids):
                            book = book_manager.book(token_id)
                            if (
                                book is None
                                or not book.last_update_ts
                                or not book.last_ws_snapshot_ts
                                or token_id not in active_tokens
                            ):
                                continue
                            try:
                                if parse_utc(book.last_ws_snapshot_ts) < continuous_from:
                                    continue
                            except ValueError:
                                continue
                            states.append({
                                "token_id": token_id,
                                "market_id": book_market_ids.get(token_id, ""),
                                "event_time": book.last_update_ts,
                                "available_at": book.last_update_ts,
                                "snapshot_at": book.last_ws_snapshot_ts,
                                "connection_epoch": _iso(continuous_from),
                                "tick_size": book.tick_size,
                                "bids": [
                                    {"price": level.price, "size": level.size}
                                    for level in book.bids[:BOOK_STATE_LEVELS]
                                ],
                                "asks": [
                                    {"price": level.price, "size": level.size}
                                    for level in book.asks[:BOOK_STATE_LEVELS]
                                ],
                                "updated_at": _iso(max(
                                    captured_at, parse_utc(book.last_update_ts),
                                )),
                            })
                        return tuple(states)

                    def details(*, heartbeat: bool = False) -> dict[str, Any]:
                        value: dict[str, Any] = {
                            "asset_count": len(active_tokens),
                            "generation": generation,
                            "shard": shard_index,
                            "membership_digest": shard_membership_digest(active_tokens),
                            "membership_token_ids": [
                                token_membership_id(token) for token in sorted(active_tokens)
                            ],
                            "token_epoch_overrides": {
                                token: _iso(epoch)
                                for token, epoch in token_epoch_overrides.items()
                                if token in active_tokens
                            },
                            **self._connection_details(connection),
                        }
                        if heartbeat:
                            value["heartbeat"] = True
                        return value

                    def mark_pending(
                        *,
                        received_at: datetime,
                        event_batch: tuple[CanonicalEvent, ...] = (),
                        heartbeat: bool = False,
                    ) -> None:
                        nonlocal pending_received_at, pending_frames, pending_heartbeat
                        for event in event_batch:
                            if event.token_id and event.market_id:
                                book_market_ids[event.token_id] = event.market_id
                            if (
                                event.event_type == "BOOK_SNAPSHOT"
                                or event.event_type.startswith("BOOK_DELTA:")
                                or event.event_type in {"BEST_BID_ASK", "TICK_SIZE_CHANGE"}
                            ):
                                book_manager.apply_event(event)
                                if event.event_type == "BOOK_SNAPSHOT":
                                    snapshot_tokens.add(event.token_id)
                                if event.token_id in snapshot_tokens:
                                    pending_book_tokens.add(event.token_id)
                            # Book transport is materialized into bounded state
                            # below.  Only economic/market facts stay forever in
                            # canonical_event.
                            if not (
                                event.event_type == "BOOK_SNAPSHOT"
                                or event.event_type.startswith("BOOK_DELTA:")
                                or event.event_type == "BEST_BID_ASK"
                            ):
                                pending_events.append(event)
                        pending_received_at = received_at
                        if event_batch:
                            pending_frames += 1
                        pending_heartbeat = pending_heartbeat or heartbeat

                    def flush_pending(*, force: bool = False) -> bool:
                        nonlocal pending_events, pending_received_at, pending_frames, pending_heartbeat
                        nonlocal pending_book_tokens
                        if pending_received_at is None:
                            return False
                        event_batch = tuple(pending_events)
                        captured_received_at = pending_received_at
                        book_state_batch = materialize_book_states(
                            pending_book_tokens, captured_received_at,
                        )
                        captured_details = details(heartbeat=pending_heartbeat and not event_batch)
                        captured_count = received
                        captured_complete = epoch_complete

                        def persist() -> None:
                            now = time.monotonic()
                            last = self._last_watermark_write.get(stream)
                            watermark_due = (
                                force
                                or last is None
                                or now - last >= self.watermark_interval_seconds
                            )
                            persisted = False
                            if (event_batch or book_state_batch) and watermark_due:
                                self.event_store.append_many_and_watermark(
                                    event_batch,
                                    source="clob_market_ws",
                                    stream=stream,
                                    covered_from=continuous_from,
                                    covered_until=captured_received_at,
                                    observed_count=captured_count,
                                    cursor=str(captured_count),
                                    complete=captured_complete,
                                    checked_at=captured_received_at,
                                    details=captured_details,
                                    book_states=book_state_batch,
                                )
                                self._last_watermark_write[stream] = now
                                persisted = True
                            elif event_batch or book_state_batch:
                                self.event_store.append_many_with_book_state(
                                    event_batch, book_state_batch,
                                )
                            elif watermark_due:
                                persisted = self._record_watermark(
                                    source="clob_market_ws",
                                    stream=stream,
                                    covered_from=continuous_from,
                                    covered_until=captured_received_at,
                                    observed_count=captured_count,
                                    cursor=str(captured_count),
                                    complete=captured_complete,
                                    checked_at=captured_received_at,
                                    details=captured_details,
                                    force=force,
                                )
                            if persisted:
                                self._refresh_aggregate(
                                    generation, shard_count, force=False,
                                )

                        self._enqueue_persistence(
                            persistence_queue, persist, persistence_error,
                        )
                        pending_events = []
                        pending_book_tokens = set()
                        pending_received_at = None
                        pending_frames = 0
                        pending_heartbeat = False
                        return True

                    try:
                        while stop_after_messages is None or received < stop_after_messages:
                            waiters: list[asyncio.Future[Any] | asyncio.Task[Any]] = [
                                receive_task, heartbeat_task, persistence_error, writer_task,
                            ]
                            if update_task is not None:
                                waiters.append(update_task)
                            waiters.append(flush_timer)
                            done, _ = await asyncio.wait(
                                waiters,
                                return_when=asyncio.FIRST_COMPLETED,
                            )
                            if writer_task in done:
                                await writer_task
                                raise RuntimeError("CLOB persistence worker stopped unexpectedly")
                            if persistence_error in done:
                                raise persistence_error.result()
                            if heartbeat_task in done:
                                receive_task.cancel()
                                with suppress(asyncio.CancelledError):
                                    await receive_task
                                await heartbeat_task
                                raise RuntimeError("CLOB heartbeat task stopped unexpectedly")
                            if update_task is not None and update_task in done:
                                flush_pending()
                                desired, current_update_ack = update_task.result()
                                desired_tokens = set(desired)
                                added = desired_tokens - active_tokens
                                removed = active_tokens - desired_tokens
                                # Desired membership is committed in memory first;
                                # a send failure reconnects with this exact set.
                                active_tokens.clear()
                                active_tokens.update(desired_tokens)
                                changed_at = utc_now()
                                for token in removed:
                                    token_epoch_overrides.pop(token, None)
                                    snapshot_tokens.discard(token)
                                for token in added:
                                    token_epoch_overrides[token] = changed_at
                                if removed:
                                    await self._send_with_deadline(socket, json.dumps({
                                        "assets_ids": sorted(removed),
                                        "operation": "unsubscribe",
                                    }))
                                if added:
                                    await self._send_with_deadline(socket, json.dumps({
                                        "assets_ids": sorted(added),
                                        "operation": "subscribe",
                                        "custom_feature_enabled": True,
                                    }))
                                mark_pending(received_at=changed_at)
                                flush_pending(force=True)
                                if not current_update_ack.done():
                                    current_update_ack.set_result(None)
                                current_update_ack = None
                                update_task = asyncio.create_task(update_queue.get())
                            if receive_task in done:
                                raw = receive_task.result()
                                receive_task = asyncio.create_task(socket.recv())
                                received_at = utc_now()
                                connection["last_rx_at"] = received_at
                                if isinstance(raw, bytes):
                                    raw = raw.decode("utf-8", errors="replace")
                                if str(raw).strip().upper() == "PONG":
                                    connection["last_pong_at"] = received_at
                                    connection["unanswered_since_monotonic"] = None
                                    epoch_complete = True
                                    mark_pending(received_at=received_at, heartbeat=True)
                                else:
                                    decoded = json.loads(raw)
                                    messages: Iterable[Any] = decoded if isinstance(decoded, list) else (decoded,)
                                    events: list[CanonicalEvent] = []
                                    for message in messages:
                                        if isinstance(message, Mapping):
                                            events.extend(normalize_market_message(message, received_at))
                                    received += 1
                                    epoch_complete = True
                                    connection["last_market_data_monotonic"] = time.monotonic()
                                    mark_pending(
                                        received_at=received_at,
                                        event_batch=tuple(events),
                                    )
                            if (
                                len(pending_events) >= self.microbatch_max_events
                                or pending_frames >= self.microbatch_max_frames
                                or flush_timer in done
                            ):
                                flush_pending()
                            if flush_timer in done:
                                flush_timer = asyncio.create_task(
                                    asyncio.sleep(self.microbatch_interval_seconds),
                                )
                        flush_pending(force=True)
                        await self._persist_barrier(
                            persistence_queue, writer_task, lambda: None,
                        )
                        if persistence_error.done():
                            raise persistence_error.result()
                    finally:
                        tasks = [receive_task, heartbeat_task, flush_timer]
                        if update_task is not None:
                            tasks.append(update_task)
                        for task in tasks:
                            task.cancel()
                        await asyncio.gather(*tasks, return_exceptions=True)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if current_update_ack is not None and not current_update_ack.done():
                    current_update_ack.set_exception(exc)
                if stop_after_messages is not None:
                    raise
                failed_at = utc_now()
                error_text = str(exc).strip() or repr(exc)
                LOGGER.warning(
                    "CLOB shard %s disconnected (%s): %s",
                    shard_index,
                    type(exc).__name__,
                    error_text,
                )
                details = {
                    "asset_count": len(active_tokens),
                    "generation": generation,
                    "shard": shard_index,
                    "membership_digest": shard_membership_digest(active_tokens),
                    "membership_token_ids": [
                        token_membership_id(token) for token in sorted(active_tokens)
                    ],
                    "token_epoch_overrides": {
                        token: _iso(epoch)
                        for token, epoch in token_epoch_overrides.items()
                        if token in active_tokens
                    },
                    "gap_reason": type(exc).__name__,
                    "gap_detail": error_text[:500],
                }
                if connection is not None:
                    details.update(self._connection_details(connection))
                pending_failure_events = tuple(pending_events)
                pending_failure_states = materialize_book_states(
                    pending_book_tokens, failed_at,
                )
                def persist_failure() -> None:
                    if pending_failure_events or pending_failure_states:
                        self.event_store.append_many_and_watermark(
                            pending_failure_events,
                            source="clob_market_ws",
                            stream=stream,
                            covered_from=continuous_from,
                            covered_until=failed_at,
                            observed_count=received,
                            cursor=str(received),
                            complete=False,
                            checked_at=failed_at,
                            details=details,
                            book_states=pending_failure_states,
                        )
                        self._last_watermark_write[stream] = time.monotonic()
                    else:
                        self._record_watermark(
                            source="clob_market_ws",
                            stream=stream,
                            covered_from=continuous_from,
                            covered_until=failed_at,
                            observed_count=received,
                            cursor=str(received),
                            complete=False,
                            checked_at=failed_at,
                            details=details,
                            force=True,
                        )
                    self._refresh_aggregate(generation, shard_count, force=True)

                await self._persist_barrier(
                    persistence_queue, writer_task, persist_failure,
                )
                connected_for = (
                    max(0.0, time.monotonic() - connected_monotonic)
                    if connected_monotonic is not None
                    else 0.0
                )
                delay, backoff = _reconnect_schedule(backoff, connected_for)
                LOGGER.info(
                    "CLOB shard %s reconnecting in %.3fs (next cap %.1fs, epoch %.1fs)",
                    shard_index,
                    delay,
                    backoff,
                    connected_for,
                )
                await asyncio.sleep(delay)
        return received

    def _refresh_aggregate(
        self, generation: str, shard_count: int, *, force: bool = True,
    ) -> None:
        prefix = f"market:{generation}:"
        conn = self.event_store.db.connect()
        try:
            rows = conn.execute(
                """
                SELECT * FROM source_watermark
                 WHERE source='clob_market_ws' AND stream LIKE ?
                 ORDER BY stream
                """,
                (prefix + "%",),
            ).fetchall()
        finally:
            conn.close()
        if len(rows) != shard_count:
            return
        covered_from = max(parse_utc(str(row["covered_from"])) for row in rows)
        covered_until = min(parse_utc(str(row["covered_until"])) for row in rows)
        checked_at = utc_now()
        complete = all(bool(row["complete"]) for row in rows)
        if covered_until < covered_from:
            # Shards do not yet share a common continuous interval.  Publish
            # an explicitly incomplete zero-length watermark at the weakest
            # shard's covered edge.  Using checked_at here would falsely move
            # coverage into the future and then make the first real overlap
            # look like a watermark regression.
            covered_from = covered_until
            complete = False
        self._record_watermark(
            source="clob_market_ws",
            stream="market",
            covered_from=covered_from,
            covered_until=covered_until,
            observed_count=sum(int(row["observed_count"]) for row in rows),
            cursor=generation,
            complete=complete,
            checked_at=checked_at,
            details={"generation": generation, "shard_count": shard_count},
            force=force,
        )
