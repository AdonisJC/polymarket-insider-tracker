"""Official public CLOB market-channel ingestion."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
import logging
from typing import Any, Iterable, Mapping, Sequence

from .contracts import CanonicalEvent, parse_utc, stable_id, utc_now
from .event_store import EventStore


MARKET_CHANNEL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
LOGGER = logging.getLogger(__name__)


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
        source_payload = {"message": dict(payload), "record": dict(row)}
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
    def __init__(self, event_store: EventStore, *, endpoint: str = MARKET_CHANNEL, shard_size: int = 750):
        self.event_store = event_store
        self.endpoint = endpoint
        self.shard_size = max(1, int(shard_size))

    async def run(self, asset_ids: Sequence[str], *, stop_after_messages: int | None = None) -> int:
        tokens = tuple(dict.fromkeys(str(value) for value in asset_ids if value))
        if not tokens:
            raise ValueError("at least one asset id is required")
        generation = stable_id(
            "clob_subscription",
            {"tokens": sorted(tokens), "shard_size": self.shard_size},
        )[-12:]
        shards = [tokens[index:index + self.shard_size] for index in range(0, len(tokens), self.shard_size)]
        initialized_at = utc_now()
        for index, shard in enumerate(shards):
            self.event_store.record_watermark(
                source="clob_market_ws",
                stream=f"market:{generation}:{index}",
                covered_from=initialized_at,
                covered_until=initialized_at,
                observed_count=0,
                cursor="0",
                complete=False,
                checked_at=initialized_at,
                details={"asset_count": len(shard), "generation": generation, "shard": index},
            )
        self._refresh_aggregate(generation, len(shards))
        results = await asyncio.gather(
            *(
                self._run_shard(
                    shard,
                    stream=f"market:{generation}:{index}",
                    generation=generation,
                    shard_index=index,
                    shard_count=len(shards),
                    stop_after_messages=stop_after_messages,
                )
                for index, shard in enumerate(shards)
            )
        )
        return sum(results)

    async def _run_shard(
        self,
        tokens: Sequence[str],
        *,
        stream: str,
        generation: str,
        shard_index: int,
        shard_count: int,
        stop_after_messages: int | None,
    ) -> int:
        try:
            import websockets
        except ImportError as exc:  # pragma: no cover - deployment dependency
            raise RuntimeError("websockets dependency is required") from exc
        received = 0
        backoff = 1.0
        continuous_from = utc_now()
        # Avoid a cold-start handshake burst against the public endpoint.
        await asyncio.sleep(min(8.0, shard_index * 0.75))
        while stop_after_messages is None or received < stop_after_messages:
            try:
                async with websockets.connect(
                    self.endpoint,
                    # Polymarket specifies text PING/PONG heartbeats.  Control
                    # frame keepalive can falsely time out behind the host's
                    # HTTP proxy; the receive loop below owns the heartbeat.
                    ping_interval=None,
                    open_timeout=30,
                    max_size=8 * 1024 * 1024,
                ) as socket:
                    # Reconnect starts a fresh continuous window: the server
                    # will send a BOOK_SNAPSHOT that re-syncs the book state.
                    continuous_from = utc_now()
                    await socket.send(json.dumps({
                        "assets_ids": list(tokens),
                        "type": "market",
                        "custom_feature_enabled": True,
                    }))
                    backoff = 1.0
                    while stop_after_messages is None or received < stop_after_messages:
                        try:
                            raw = await asyncio.wait_for(socket.recv(), timeout=10)
                        except asyncio.TimeoutError:
                            await socket.send("PING")
                            continue
                        received_at = utc_now()
                        if isinstance(raw, bytes):
                            raw = raw.decode("utf-8", errors="replace")
                        if str(raw).strip().upper() == "PONG":
                            self.event_store.record_watermark(
                                source="clob_market_ws",
                                stream=stream,
                                covered_from=continuous_from,
                                covered_until=received_at,
                                observed_count=received,
                                cursor=str(received),
                                complete=True,
                                checked_at=received_at,
                                details={
                                    "asset_count": len(tokens),
                                    "generation": generation,
                                    "shard": shard_index,
                                    "heartbeat": True,
                                },
                            )
                            self._refresh_aggregate(generation, shard_count)
                            continue
                        decoded = json.loads(raw)
                        messages: Iterable[Any] = decoded if isinstance(decoded, list) else (decoded,)
                        for message in messages:
                            if not isinstance(message, Mapping):
                                continue
                            self.event_store.append_many(normalize_market_message(message, received_at))
                        received += 1
                        self.event_store.record_watermark(
                            source="clob_market_ws",
                            stream=stream,
                            covered_from=continuous_from,
                            covered_until=received_at,
                            observed_count=received,
                            cursor=str(received),
                            complete=True,
                            checked_at=received_at,
                            details={"asset_count": len(tokens), "generation": generation, "shard": shard_index},
                        )
                        self._refresh_aggregate(generation, shard_count)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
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
                self.event_store.record_watermark(
                    source="clob_market_ws",
                    stream=stream,
                    covered_from=continuous_from,
                    covered_until=failed_at,
                    observed_count=received,
                    cursor=str(received),
                    complete=False,
                    checked_at=failed_at,
                    details={
                        "asset_count": len(tokens),
                        "generation": generation,
                        "shard": shard_index,
                        "gap_reason": type(exc).__name__,
                        "gap_detail": error_text[:500],
                    },
                )
                self._refresh_aggregate(generation, shard_count)
                await asyncio.sleep(backoff + min(2.0, shard_index * 0.25))
                backoff = min(10.0, backoff * 2)
        return received

    def _refresh_aggregate(self, generation: str, shard_count: int) -> None:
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
        self.event_store.record_watermark(
            source="clob_market_ws",
            stream="market",
            covered_from=covered_from,
            covered_until=covered_until,
            observed_count=sum(int(row["observed_count"]) for row in rows),
            cursor=generation,
            complete=complete,
            checked_at=checked_at,
            details={"generation": generation, "shard_count": shard_count},
        )
