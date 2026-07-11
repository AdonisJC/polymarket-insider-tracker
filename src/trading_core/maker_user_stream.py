"""Authenticated Polymarket user-channel ingestion for confirmed maker fills."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
import os
from pathlib import Path
from typing import Any, Mapping

from .contracts import utc_now
from .database import TradingCoreDB
from .maker_store import MakerStore
from .event_store import EventStore


USER_CHANNEL = "wss://ws-subscriptions-clob.polymarket.com/ws/user"


def _timestamp(value: Any) -> datetime:
    try:
        raw = float(value)
        if raw > 10_000_000_000:
            raw /= 1000.0
        return datetime.fromtimestamp(raw, tz=timezone.utc)
    except (TypeError, ValueError, OSError, OverflowError):
        return utc_now()


class MakerUserStream:
    def __init__(self, db: TradingCoreDB, catalog_path: str | Path, endpoint: str = USER_CHANNEL):
        self.db = db
        self.store = MakerStore(db)
        self.events = EventStore(db, migrate=False)
        self.catalog_path = Path(catalog_path)
        self.endpoint = endpoint

    def credentials(self) -> dict[str, str]:
        values = {
            "apiKey": os.getenv("POLYMARKET_API_KEY", ""),
            "secret": os.getenv("POLYMARKET_API_SECRET", ""),
            "passphrase": os.getenv("POLYMARKET_API_PASSPHRASE", ""),
        }
        if not all(values.values()):
            raise RuntimeError("explicit CLOB API credentials are required for the maker user stream")
        return values

    def markets(self) -> list[str]:
        payload = json.loads(self.catalog_path.read_text(encoding="utf-8"))
        return [str(row["market_id"]) for row in payload.get("markets", []) if row.get("market_id")]

    def apply_message(self, payload: Mapping[str, Any]) -> int:
        now = utc_now()
        self._watermark(now, str(payload.get("id") or ""))
        event_type = str(payload.get("event_type") or payload.get("type") or "").lower()
        if event_type != "trade" or str(payload.get("status") or "").upper() != "CONFIRMED":
            return 0
        trade_id = str(payload.get("id") or payload.get("trade_id") or "")
        occurred = _timestamp(payload.get("matchtime") or payload.get("last_update") or payload.get("timestamp"))
        recorded = 0
        for maker in payload.get("maker_orders") or []:
            if not isinstance(maker, Mapping):
                continue
            exchange_order_id = str(maker.get("order_id") or "")
            conn = self.db.connect()
            try:
                order = conn.execute(
                    "SELECT order_id,price FROM maker_order WHERE exchange_order_id=? AND mode='live'",
                    (exchange_order_id,),
                ).fetchone()
            finally:
                conn.close()
            if order is None:
                continue
            try:
                size = float(maker.get("matched_amount") or maker.get("size") or 0)
                price = float(maker.get("price") or order["price"])
            except (TypeError, ValueError):
                continue
            fill_id = self.store.record_fill(
                str(order["order_id"]), fill_size=size, fill_price=price,
                occurred_at=occurred, source_event_id=f"user:{trade_id}:{exchange_order_id}",
                exchange_trade_id=trade_id, metadata={"user_channel_status": "CONFIRMED"},
            )
            recorded += int(fill_id is not None)
        return recorded

    def _watermark(self, now: datetime, cursor: str) -> None:
        self.events.record_watermark(
            source="clob_user_ws", stream="maker", covered_from=now,
            covered_until=now, observed_count=1, cursor=cursor,
            complete=True, checked_at=now, details={"authenticated": True},
        )

    async def run(self) -> None:
        try:
            import websockets
        except ImportError as exc:
            raise RuntimeError("websockets is required") from exc
        backoff = 1.0
        while True:
            try:
                async with websockets.connect(self.endpoint, ping_interval=None, open_timeout=30) as socket:
                    await socket.send(json.dumps({
                        "auth": self.credentials(), "markets": self.markets(), "type": "user",
                    }))
                    self._watermark(utc_now(), "connected")
                    backoff = 1.0
                    while True:
                        try:
                            raw = await asyncio.wait_for(socket.recv(), timeout=10)
                        except asyncio.TimeoutError:
                            await socket.send("PING")
                            continue
                        if isinstance(raw, bytes):
                            raw = raw.decode("utf-8", "replace")
                        if str(raw).strip().upper() == "PONG":
                            self._watermark(utc_now(), "pong")
                            continue
                        decoded = json.loads(raw)
                        messages = decoded if isinstance(decoded, list) else [decoded]
                        for message in messages:
                            if isinstance(message, Mapping):
                                self.apply_message(message)
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(backoff)
                backoff = min(30.0, backoff * 2.0)
