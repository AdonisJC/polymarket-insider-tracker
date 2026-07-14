"""Fail-closed Polymarket trading-egress eligibility monitor."""

from __future__ import annotations

from dataclasses import dataclass
import time
from typing import Any, Callable

import requests

from .contracts import utc_now
from .event_store import EventStore


GEOBLOCK_ENDPOINT = "https://polymarket.com/api/geoblock"


@dataclass(frozen=True, slots=True)
class GeoblockStatus:
    blocked: bool
    country: str
    region: str
    checked_at: str


class PolymarketGeoblockMonitor:
    def __init__(
        self,
        events: EventStore,
        *,
        session: requests.Session | None = None,
        timeout: float = 6.0,
        max_attempts: int = 3,
        retry_base_seconds: float = 1.0,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        self.events = events
        self.session = session or requests.Session()
        self.timeout = max(1.0, float(timeout))
        self.max_attempts = max(1, int(max_attempts))
        self.retry_base_seconds = max(0.0, float(retry_base_seconds))
        self.sleeper = sleeper

    def _fetch_payload(self) -> Any:
        last_error: requests.RequestException | None = None
        for attempt in range(self.max_attempts):
            try:
                response = self.session.get(GEOBLOCK_ENDPOINT, timeout=self.timeout)
                response.raise_for_status()
                return response.json()
            except requests.RequestException as exc:
                last_error = exc
                if attempt + 1 >= self.max_attempts:
                    raise
                self.sleeper(self.retry_base_seconds * (2**attempt))
        raise last_error or RuntimeError("Polymarket geoblock request exhausted retries")

    def run(self) -> GeoblockStatus:
        try:
            payload = self._fetch_payload()
            if not isinstance(payload, dict) or not isinstance(payload.get("blocked"), bool):
                raise RuntimeError("Polymarket geoblock response is malformed")
        except Exception as exc:
            failed_at = utc_now()
            self.events.record_watermark(
                source="polymarket_geoblock",
                stream="trading_egress",
                covered_from=failed_at,
                covered_until=failed_at,
                observed_count=0,
                cursor="ERROR",
                complete=False,
                checked_at=failed_at,
                details={
                    "blocked": True,
                    "error_type": type(exc).__name__,
                    "reason": "trading-egress eligibility could not be established",
                },
            )
            raise
        checked_at = utc_now()
        blocked = bool(payload["blocked"])
        country = str(payload.get("country") or "").upper()
        region = str(payload.get("region") or "").upper()
        # The response IP is deliberately not persisted: the eligibility
        # decision is auditable without retaining another sensitive identifier.
        self.events.record_watermark(
            source="polymarket_geoblock",
            stream="trading_egress",
            covered_from=checked_at,
            covered_until=checked_at,
            observed_count=1,
            cursor=f"{country}:{region}",
            complete=not blocked,
            checked_at=checked_at,
            details={"blocked": blocked, "country": country, "region": region},
        )
        return GeoblockStatus(
            blocked=blocked,
            country=country,
            region=region,
            checked_at=checked_at.isoformat().replace("+00:00", "Z"),
        )
