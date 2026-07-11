"""Complete active-market discovery through the official Gamma events endpoint."""

from __future__ import annotations

from datetime import timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import tempfile
from typing import Any, Mapping

import requests

from .contracts import CanonicalEvent, stable_id, utc_now
from .event_store import EventStore
from .polymarket_api import SourceCoverageError


GAMMA_API = "https://gamma-api.polymarket.com"


def _tokens(value: Any) -> tuple[str, ...]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            value = [value]
    if not isinstance(value, (list, tuple)):
        return ()
    return tuple(str(token) for token in value if str(token))


class ActiveMarketUniverse:
    def __init__(self, events: EventStore, session: requests.Session | None = None, timeout: float = 20):
        self.events = events
        self.session = session or requests.Session()
        self.timeout = timeout

    def refresh(
        self,
        output_path: str | Path,
        *,
        page_size: int = 500,
        event_liquidity_min: float = 100_000.0,
        market_liquidity_min: float = 10_000.0,
        horizon_days: int = 7,
    ) -> Mapping[str, Any]:
        observed_at = utc_now()
        horizon_end = observed_at + timedelta(days=max(1, int(horizon_days)))
        cursor = ""
        page_count = 0
        seen = set()
        all_events = []
        while True:
            params = {
                "closed": "false",
                "liquidity_min": event_liquidity_min,
                "end_date_min": observed_at.isoformat(),
                "end_date_max": horizon_end.isoformat(),
                "limit": page_size,
            }
            if cursor:
                params["after_cursor"] = cursor
            response = self.session.get(
                f"{GAMMA_API}/events/keyset",
                params=params,
                timeout=self.timeout,
            )
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, Mapping) or not isinstance(payload.get("events"), list):
                raise SourceCoverageError("Gamma keyset events returned a malformed payload")
            page = payload["events"]
            page_count += 1
            fingerprint = sha256(json.dumps(payload, sort_keys=True).encode("utf-8")).hexdigest()
            if fingerprint in seen:
                raise SourceCoverageError(f"Gamma repeated keyset page after cursor {cursor}")
            seen.add(fingerprint)
            all_events.extend(page)
            next_cursor = str(payload.get("next_cursor") or "")
            if not next_cursor:
                break
            if next_cursor == cursor:
                raise SourceCoverageError("Gamma returned the same next_cursor")
            cursor = next_cursor

        token_ids = set()
        canonical = []
        for event in all_events:
            if not isinstance(event, Mapping) or event.get("active") is False:
                continue
            event_metadata = {
                key: event.get(key)
                for key in ("id", "slug", "title", "category", "tags", "endDate", "seriesSlug")
                if event.get(key) is not None
            }
            for market in event.get("markets") or ():
                if not isinstance(market, Mapping):
                    continue
                try:
                    liquidity = float(
                        market.get("liquidityNum")
                        or market.get("liquidityClob")
                        or market.get("liquidity")
                        or 0
                    )
                except (TypeError, ValueError):
                    liquidity = 0.0
                if (
                    market.get("active") is not True
                    or market.get("closed") is not False
                    or market.get("acceptingOrders") is not True
                    or market.get("enableOrderBook") is not True
                    or liquidity < market_liquidity_min
                ):
                    continue
                market_tokens = _tokens(market.get("clobTokenIds") or market.get("clob_token_ids"))
                if len(market_tokens) != 2:
                    continue
                token_ids.update(market_tokens)
                market_metadata = {
                    key: market.get(key)
                    for key in (
                        "id", "conditionId", "slug", "question", "active", "closed",
                        "acceptingOrders", "enableOrderBook", "liquidityNum", "liquidityClob",
                        "clobTokenIds", "sportsMarketType", "endDate", "gameStartTime",
                        "takerBaseFee", "feesEnabled", "feeSchedule", "negRisk",
                    )
                    if market.get(key) is not None
                }
                source_id = stable_id(
                    "gamma_market",
                    {"event_id": event.get("id"), "market": market_metadata},
                )
                canonical.append(
                    CanonicalEvent(
                        event_id=stable_id("event", {"source": "gamma_active_market", "source_id": source_id}),
                        source="gamma_active_market",
                        source_id=source_id,
                        event_time=observed_at,
                        available_at=observed_at,
                        ingested_at=observed_at,
                        event_type="MARKET_METADATA_SNAPSHOT",
                        market_id=str(market.get("conditionId") or market.get("condition_id") or market.get("id") or ""),
                        token_id=market_tokens[0] if len(market_tokens) == 1 else "",
                        normalizer_version="gamma-active-v1",
                        quality="complete",
                        payload={"event": event_metadata, "market": market_metadata},
                    )
                )
        inserted = sum(result.inserted for result in self.events.append_many(canonical))
        self.events.record_watermark(
            source="gamma",
            stream="active_events",
            covered_from=observed_at,
            covered_until=observed_at,
            observed_count=len(all_events),
            cursor=cursor,
            complete=True,
            checked_at=observed_at,
            details={
                "page_count": page_count,
                "token_count": len(token_ids),
                "event_liquidity_min": event_liquidity_min,
                "market_liquidity_min": market_liquidity_min,
                "horizon_days": horizon_days,
            },
        )
        self._write_tokens(Path(output_path), sorted(token_ids))
        return {
            "event_count": len(all_events),
            "token_count": len(token_ids),
            "events_inserted": inserted,
            "page_count": page_count,
            "event_liquidity_min": event_liquidity_min,
            "market_liquidity_min": market_liquidity_min,
            "horizon_days": horizon_days,
            "output_path": str(output_path),
        }

    @staticmethod
    def _write_tokens(path: Path, tokens: list[str]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, temporary = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
                for token in tokens:
                    handle.write(token + "\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, path)
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)
