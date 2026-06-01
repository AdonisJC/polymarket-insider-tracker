from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass
from typing import Any, Dict, Optional

import requests

from data_cache import PolymarketDataCache


CLOB_HOST = "https://clob.polymarket.com"
GAMMA_API = "https://gamma-api.polymarket.com"


def safe_int(value: Any) -> int:
    try:
        return int(float(value or 0))
    except (TypeError, ValueError):
        return 0


@dataclass
class PriceSnapshot:
    price: float
    source: str
    quality: str
    age_seconds: Optional[int] = None
    fallback: bool = False
    error: str = ""
    token_id: str = ""
    market_slug: str = ""
    outcome: str = ""
    market_payload: Optional[Dict[str, Any]] = None

    def as_dict(self) -> Dict[str, Any]:
        return {
            "price": self.price,
            "source": self.source,
            "quality": self.quality,
            "age_seconds": self.age_seconds,
            "fallback": self.fallback,
            "error": self.error,
            "token_id": self.token_id,
            "market_slug": self.market_slug,
            "outcome": self.outcome,
            "market_payload": self.market_payload or {},
        }


class PriceResolver:
    """Resolve Polymarket position marks from one canonical price path."""

    def __init__(
        self,
        cache: Optional[PolymarketDataCache] = None,
        session: Optional[requests.Session] = None,
        request_timeout: int = 20,
        clob_host: str = CLOB_HOST,
        gamma_api: str = GAMMA_API,
    ):
        self.cache = cache or PolymarketDataCache.default()
        self.session = session or requests.Session()
        self.request_timeout = request_timeout
        self.clob_host = clob_host.rstrip("/")
        self.gamma_api = gamma_api.rstrip("/")

    @staticmethod
    def max_cache_age_seconds() -> int:
        try:
            return int(float(os.getenv("POLYMARKET_PRICE_MAX_AGE_SECONDS", "1800")))
        except (TypeError, ValueError):
            return 1800

    @staticmethod
    def _price(value: Any) -> Optional[float]:
        try:
            price = float(value)
        except (TypeError, ValueError):
            return None
        if price < 0 or price > 1:
            return None
        return price

    @staticmethod
    def _parse_json_list(value: Any) -> list:
        if value is None:
            return []
        if isinstance(value, list):
            return value
        if isinstance(value, str):
            try:
                parsed = json.loads(value)
                return parsed if isinstance(parsed, list) else []
            except json.JSONDecodeError:
                return []
        return []

    def _clob_price(self, token_id: str) -> PriceSnapshot:
        token = str(token_id or "").strip()
        if not token:
            raise RuntimeError("missing token_id")

        errors = []
        for endpoint, field, source in (
            ("midpoint", "mid", "live_clob_midpoint"),
            ("price?side=SELL", "price", "live_clob_sell"),
            ("last-trade-price", "price", "live_clob_last_trade"),
        ):
            try:
                if endpoint == "price?side=SELL":
                    url = f"{self.clob_host}/price"
                    params = {"token_id": token, "side": "SELL"}
                else:
                    url = f"{self.clob_host}/{endpoint}"
                    params = {"token_id": token}
                response = self.session.get(url, params=params, timeout=self.request_timeout)
                response.raise_for_status()
                payload = response.json()
                price = self._price(payload.get(field) if isinstance(payload, dict) else None)
                if price is not None:
                    return PriceSnapshot(
                        price=price,
                        source=source,
                        quality="live_clob",
                        age_seconds=0,
                        fallback=False,
                        token_id=token,
                    )
            except Exception as exc:
                errors.append(f"{source}: {exc}")
        raise RuntimeError("; ".join(errors) or f"clob price unavailable for {token}")

    def _gamma_price(self, market_slug: str, outcome: str, token_id: str = "") -> PriceSnapshot:
        slug = str(market_slug or "").strip()
        if not slug:
            raise RuntimeError("missing market_slug")
        response = self.session.get(
            f"{self.gamma_api}/markets/slug/{slug}",
            timeout=self.request_timeout,
        )
        response.raise_for_status()
        market = response.json()
        if not isinstance(market, dict):
            raise RuntimeError(f"Unexpected market payload for slug {slug}")

        outcomes = [str(item) for item in self._parse_json_list(market.get("outcomes"))]
        token_ids = [str(item) for item in self._parse_json_list(market.get("clobTokenIds"))]
        prices = [self._price(item) for item in self._parse_json_list(market.get("outcomePrices"))]
        idx = -1
        if token_id and token_id in token_ids:
            idx = token_ids.index(token_id)
        elif outcome:
            lowered = [item.lower() for item in outcomes]
            try:
                idx = lowered.index(str(outcome).lower())
            except ValueError:
                idx = -1
        if idx < 0 or idx >= len(prices) or prices[idx] is None:
            raise RuntimeError(f"gamma price unavailable for {slug}/{outcome or token_id}")
        return PriceSnapshot(
            price=float(prices[idx]),
            source="gamma",
            quality="gamma",
            age_seconds=0,
            fallback=False,
            token_id=token_ids[idx] if idx < len(token_ids) else token_id,
            market_slug=slug,
            outcome=outcomes[idx] if idx < len(outcomes) else outcome,
            market_payload=market,
        )

    def _cache_price(self, token_id: str, market_slug: str, outcome: str, error: str = "") -> PriceSnapshot:
        max_age = self.max_cache_age_seconds()
        cached = self.cache.get_latest_asset_price(token_id, max_age_seconds=max_age) if token_id else {}
        if not cached and market_slug and outcome:
            cached = self.cache.get_latest_market_price(market_slug, outcome, max_age_seconds=max_age)
        if not cached:
            detail = f"fallback price unavailable for {market_slug or token_id}/{outcome}".strip("/")
            raise RuntimeError(f"{error}; {detail}" if error else detail)

        price = self._price(cached.get("price"))
        if price is None:
            raise RuntimeError(f"cached price invalid for {market_slug or token_id}/{outcome}")
        timestamp = safe_int(cached.get("timestamp"))
        age_seconds = max(0, int(time.time()) - timestamp) if timestamp else None
        return PriceSnapshot(
            price=price,
            source=cached.get("source") or "recent_trade_cache",
            quality="recent_trade_cache",
            age_seconds=age_seconds,
            fallback=True,
            error=error,
            token_id=token_id or str(cached.get("asset_id") or ""),
            market_slug=market_slug or str(cached.get("market_slug") or ""),
            outcome=outcome or str(cached.get("outcome") or ""),
        )

    def resolve_position(
        self,
        position: Dict[str, Any],
        allow_clob: bool = True,
        allow_gamma: bool = True,
        allow_cache: bool = True,
    ) -> PriceSnapshot:
        token_id = str(position.get("token_id") or "").strip()
        market_slug = str(position.get("market_slug") or "").strip()
        outcome = str(position.get("outcome") or "").strip()
        errors = []

        if allow_clob and token_id:
            try:
                snapshot = self._clob_price(token_id)
                snapshot.market_slug = market_slug
                snapshot.outcome = outcome
                return snapshot
            except Exception as exc:
                errors.append(str(exc))

        if allow_gamma and market_slug:
            try:
                return self._gamma_price(market_slug, outcome, token_id=token_id)
            except Exception as exc:
                errors.append(str(exc))

        if allow_cache:
            return self._cache_price(token_id, market_slug, outcome, error="; ".join(errors))

        raise RuntimeError("; ".join(errors) or f"price unavailable for {market_slug or token_id}/{outcome}")
