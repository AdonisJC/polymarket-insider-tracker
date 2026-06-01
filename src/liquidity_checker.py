"""
Liquidity / orderbook depth checker for Polymarket CLOB markets.

Used before finalizing Follow decisions: if the estimated slippage for the
recommended position size eats more than half of the calculated edge, the
decision is downgraded (Follow → Observe or Observe → Skip).

CLOB API docs: https://docs.polymarket.com/developers/clob-api
"""
from __future__ import annotations

import json
import time
from decimal import Decimal
from typing import Any, Dict, List, Optional

import requests

# Polymarket CLOB API base URL
CLOB_BASE = "https://clob.polymarket.com"

# Gamma API (market metadata)
GAMMA_BASE = "https://gamma-api.polymarket.com"


def _clamp(value: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, value))


class LiquidityChecker:
    """Fetch CLOB orderbook and compute slippage for a given notional size."""

    def __init__(self, timeout: float = 8.0):
        self._session = requests.Session()
        self._session.headers.update({"User-Agent": "Mozilla/5.0"})
        self._timeout = timeout
        # Cache: slug -> (timestamp, orderbook_data)
        self._cache: Dict[str, tuple] = {}
        self._ttl = 120  # 2 minutes
        # Failure tracking
        self._failures = 0

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def check(
        self,
        market_slug: str,
        outcome: str,
        usdc_size: float,
    ) -> Dict[str, Any]:
        """
        Return a liquidity report for buying `usdc_size` of `outcome`
        (e.g. 'Yes' / 'No') in the market identified by `market_slug`.
        """
        # Cache lookup
        cached = self._get_cached(market_slug)
        if cached is None:
            return self._no_data("orderbook data unavailable")

        token_id = self._find_token_id(cached, outcome)
        if not token_id:
            return self._no_data(f"token for outcome '{outcome}' not found in CLOB")

        book = self._fetch_book(token_id)
        if book is None:
            self._failures += 1
            return self._no_data("CLOB orderbook fetch failed")
        self._failures = 0

        return self._compute(book, usdc_size, market_slug)

    def check_exitability(
        self,
        market_slug: str,
        outcome: str,
        usdc_size: float,
        *,
        entry_price: float = 0.0,
        stop_price: float = 0.0,
    ) -> Dict[str, Any]:
        """Estimate whether a newly opened position can be sold near its stop.

        This does not block a signal. It gives the execution layer a clean
        capacity number so strong signals can keep a core position while only
        the elastic part is reduced when the bid side cannot absorb an exit.
        """
        cached = self._get_cached(market_slug)
        if cached is None:
            return self._no_exitability("orderbook data unavailable")

        token_id = self._find_token_id(cached, outcome)
        if not token_id:
            return self._no_exitability(f"token for outcome '{outcome}' not found in CLOB")

        book = self._fetch_book(token_id)
        if book is None:
            self._failures += 1
            return self._no_exitability("CLOB orderbook fetch failed")
        self._failures = 0

        return self._compute_exitability(book, usdc_size, entry_price=entry_price, stop_price=stop_price)

    def invalidate_cache(self, market_slug: Optional[str] = None) -> None:
        if market_slug:
            self._cache.pop(market_slug, None)
        else:
            self._cache.clear()

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _get_cached(self, slug: str) -> Optional[dict]:
        """Fetch gamma API data and cache it. Returns dict with conditionId."""
        entry = self._cache.get(slug)
        if entry and (time.time() - entry[0]) < self._ttl:
            return entry[1]  # type: ignore[return-value]
        # Fetch from gamma
        market = self._fetch_gamma(slug)
        if market:
            self._cache[slug] = (time.time(), market)
        return market

    def _fetch_gamma(self, slug: str) -> Optional[dict]:
        """Query gamma API for market metadata. Returns single market dict."""
        try:
            resp = self._session.get(
                f"{GAMMA_BASE}/markets",
                params={"slug": slug},
                timeout=self._timeout,
            )
            if resp.status_code == 200:
                data = resp.json()
                if isinstance(data, list) and data:
                    return data[0]
                if isinstance(data, dict) and data.get("data"):
                    d = data["data"]
                    return d[0] if isinstance(d, list) and d else d
        except Exception:
            pass
        return None

    @staticmethod
    def _parse_json_list(value: Any) -> List[Any]:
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

    @staticmethod
    def _normalize_outcome(value: Any) -> str:
        return " ".join(str(value or "").lower().replace("_", " ").split())

    @staticmethod
    def _token_id_from(value: Any) -> str:
        if isinstance(value, dict):
            return str(
                value.get("token_id")
                or value.get("tokenId")
                or value.get("clobTokenId")
                or value.get("id")
                or ""
            )
        return str(value or "")

    def _find_token_id(self, market: dict, outcome: str) -> Optional[str]:
        """Get token ID for an outcome from Gamma first, then CLOB metadata."""
        target = self._normalize_outcome(outcome)
        if not target:
            return None

        gamma_outcomes = self._parse_json_list(market.get("outcomes"))
        gamma_tokens = self._parse_json_list(market.get("clobTokenIds") or market.get("clobTokenIDs"))
        if len(gamma_outcomes) == len(gamma_tokens):
            for label, token in zip(gamma_outcomes, gamma_tokens):
                if self._normalize_outcome(label) == target:
                    token_id = self._token_id_from(token)
                    return token_id or None

        condition_id = market.get("conditionId", "")
        clob_tokens: List[Any] = []
        if condition_id:
            try:
                resp = self._session.get(
                    f"{CLOB_BASE}/markets/{condition_id}",
                    timeout=self._timeout,
                )
                if resp.status_code == 200:
                    clob_market = resp.json()
                    clob_tokens = (
                        clob_market.get("tokens")
                        or clob_market.get("clobTokens")
                        or clob_market.get("outcomes")
                        or []
                    )
            except Exception:
                clob_tokens = []

        for tok in clob_tokens:
            if isinstance(tok, dict):
                label = tok.get("outcome") or tok.get("label") or tok.get("name")
                if self._normalize_outcome(label) == target:
                    token_id = self._token_id_from(tok)
                    return token_id or None
            elif isinstance(tok, str) and len(clob_tokens) == 1:
                return tok

        combined_tokens = gamma_tokens or clob_tokens
        if target == "yes" and len(combined_tokens) >= 1:
            token_id = self._token_id_from(combined_tokens[0])
            return token_id or None
        if target == "no" and len(combined_tokens) >= 2:
            token_id = self._token_id_from(combined_tokens[1])
            return token_id or None

        return None

    def _fetch_book(self, token_id: str) -> Optional[Dict]:
        """Fetch the CLOB orderbook for a token."""
        try:
            resp = self._session.get(
                f"{CLOB_BASE}/book",
                params={"token_id": token_id},
                timeout=self._timeout,
            )
            if resp.status_code == 200:
                return resp.json()
        except Exception:
            pass
        return None

    def _compute(self, book: Dict, usdc_size: float, slug: str) -> Dict[str, Any]:
        """Calculate slippage from the orderbook."""
        bids_raw = book.get("bids", [])
        asks_raw = book.get("asks", [])

        bids = self._parse_levels(bids_raw)
        asks = self._parse_levels(asks_raw)

        if not bids or not asks:
            return self._no_data("orderbook empty on one or both sides")

        # CLOB returns bids in ascending order (lowest to highest), so highest bid is last
        # asks in descending order (highest to lowest), so lowest ask is last
        best_bid_price = bids[-1][0]  # highest bid
        best_ask_price = asks[-1][0]  # lowest ask
        mid = (best_bid_price + best_ask_price) / 2.0
        spread = (best_ask_price - best_bid_price) / mid if mid > 0 else 0.0

        # Calculate slippage for a BUY order (taking asks)
        # Ensure asks are in ascending order (cheapest first) for proper walk
        asks = sorted(asks, key=lambda x: x[0])
        effective, depth_5pct, depth_3pct = self._walk_book(asks, usdc_size, mid)

        slippage = abs(effective - mid) / mid if mid > 0 else 0.0
        sufficient = depth_5pct >= usdc_size

        # Determine if slippage is problematic
        note = self._note(slippage, spread, sufficient, usdc_size, depth_5pct)

        return {
            "mid_price": round(mid, 4),
            "best_bid": round(best_bid_price, 4),
            "best_ask": round(best_ask_price, 4),
            "spread_pct": round(spread, 4),
            "effective_price": round(effective, 4),
            "slippage_pct": round(slippage, 4),
            "depth_usdc": round(depth_5pct, 2),
            "usable_depth": round(depth_3pct, 2),
            "sufficient": sufficient,
            "note": note,
        }

    def _compute_exitability(
        self,
        book: Dict,
        usdc_size: float,
        *,
        entry_price: float = 0.0,
        stop_price: float = 0.0,
    ) -> Dict[str, Any]:
        bids = self._parse_levels(book.get("bids", []))
        asks = self._parse_levels(book.get("asks", []))
        if not bids or not asks:
            return self._no_exitability("orderbook empty on one or both sides")

        bids = sorted(bids, key=lambda x: x[0], reverse=True)
        asks = sorted(asks, key=lambda x: x[0])
        best_bid = bids[0][0]
        best_ask = asks[0][0]
        mid = (best_bid + best_ask) / 2.0 if best_bid > 0 and best_ask > 0 else 0.0
        reference_entry = entry_price if entry_price > 0 else best_ask
        if reference_entry <= 0 or usdc_size <= 0:
            return self._no_exitability("entry price or size unavailable")

        target_shares = usdc_size / reference_entry
        stop_floor = stop_price if stop_price > 0 else reference_entry * 0.85
        stop_floor = _clamp(stop_floor, 0.01, 0.99)
        effective_sell, proceeds = self._walk_sell_book(bids, target_shares)
        depth_to_stop = sum(price * size for price, size in bids if price >= stop_floor)
        required_at_stop = target_shares * stop_floor
        depth_ratio = depth_to_stop / required_at_stop if required_at_stop > 0 else 0.0
        price_ratio = effective_sell / stop_floor if stop_floor > 0 else 0.0
        exitability_score = _clamp(min(depth_ratio, price_ratio), 0.0, 1.25)
        sufficient = exitability_score >= 1.0

        return {
            "mid_price": round(mid, 4),
            "best_bid": round(best_bid, 4),
            "best_ask": round(best_ask, 4),
            "entry_price": round(reference_entry, 4),
            "stop_floor": round(stop_floor, 4),
            "target_shares": round(target_shares, 6),
            "effective_sell_price": round(effective_sell, 4),
            "sell_proceeds_usdc": round(proceeds, 2),
            "depth_to_stop_usdc": round(depth_to_stop, 2),
            "required_exit_value_usdc": round(required_at_stop, 2),
            "depth_ratio": round(depth_ratio, 4),
            "price_ratio": round(price_ratio, 4),
            "exitability_score": round(exitability_score, 4),
            "sufficient": sufficient,
            "note": self._exitability_note(exitability_score, depth_ratio, effective_sell, stop_floor),
        }

    def _parse_levels(self, raw: List) -> List[tuple]:
        """Parse CLOB orderbook levels into [(price, size), ...].

        CLOB returns bids in ascending price order and asks in descending.
        We normalize: bids descending (best first), asks ascending (best first).
        """
        levels = []
        for level in raw:
            try:
                price = float(level.get("price", 0))
                size = float(level.get("size", 0))
                if price > 0 and size > 0:
                    levels.append((price, size))
            except (ValueError, TypeError, AttributeError):
                continue
        return levels

    def _walk_book(
        self, asks: List[tuple], target_usdc: float, mid: float
    ) -> tuple:
        """
        Walk the ask side accumulating shares up to `target_usdc`.
        Returns (effective_price, depth_5pct, depth_3pct).

        CLOB prices are in USDC per share. To buy `target_usdc` worth,
        we need `target_usdc / price` shares at each level.
        """
        remaining = target_usdc
        total_cost = 0.0
        total_shares = 0.0
        depth_5pct = 0.0
        depth_3pct = 0.0
        max_5pct = mid * 1.05 if mid > 0 else 999
        max_3pct = mid * 1.03 if mid > 0 else 999

        for price, size in asks:
            # Cost to buy all shares at this level
            level_cost = price * size
            if price <= max_5pct:
                depth_5pct += level_cost
            if price <= max_3pct:
                depth_3pct += level_cost

            if remaining <= 0:
                break

            if level_cost <= remaining:
                total_cost += level_cost
                total_shares += size
                remaining -= level_cost
            else:
                # Partial fill
                shares_needed = remaining / price
                total_cost += price * shares_needed
                total_shares += shares_needed
                remaining = 0

        if remaining > 0:
            # Not enough liquidity — return the best available price
            effective = asks[0][0] if asks else mid
            return effective, depth_5pct, depth_3pct

        effective = total_cost / total_shares if total_shares > 0 else mid
        return effective, depth_5pct, depth_3pct

    @staticmethod
    def _walk_sell_book(bids: List[tuple], target_shares: float) -> tuple:
        remaining = target_shares
        proceeds = 0.0
        sold = 0.0
        for price, size in bids:
            if remaining <= 0:
                break
            take = min(size, remaining)
            proceeds += price * take
            sold += take
            remaining -= take
        if target_shares <= 0:
            return 0.0, 0.0
        # Unfilled shares are valued at zero for a conservative FOK/slippage stress.
        effective = proceeds / target_shares
        return effective, proceeds

    @staticmethod
    def _note(
        slippage: float,
        spread: float,
        sufficient: bool,
        requested: float,
        available: float,
    ) -> str:
        parts = []
        if slippage >= 0.05:
            parts.append(f"high slippage {slippage:.1%}")
        elif slippage >= 0.02:
            parts.append(f"moderate slippage {slippage:.1%}")
        else:
            parts.append(f"low slippage {slippage:.1%}")
        if not sufficient:
            parts.append(
                f"thin book: ${available:,.0f} depth within 5% vs ${requested:,.0f} needed"
            )
        if spread >= 0.05:
            parts.append(f"wide spread {spread:.1%}")
        return "; ".join(parts)

    @staticmethod
    def _exitability_note(score: float, depth_ratio: float, effective_sell: float, stop_floor: float) -> str:
        if score >= 1.0:
            return "exit depth supports the planned stop"
        if depth_ratio < 0.5:
            return "thin bid depth near stop; elastic size should be reduced"
        if effective_sell < stop_floor:
            return "estimated exit price is below stop floor; elastic size should be reduced"
        return "partial exitability stress; elastic size should be reduced"

    @staticmethod
    def _no_data(reason: str) -> Dict[str, Any]:
        return {
            "mid_price": 0.0,
            "best_bid": 0.0,
            "best_ask": 0.0,
            "spread_pct": 0.0,
            "effective_price": 0.0,
            "slippage_pct": 0.0,
            "depth_usdc": 0.0,
            "usable_depth": 0.0,
            "sufficient": False,
            "note": reason,
        }

    @staticmethod
    def _no_exitability(reason: str) -> Dict[str, Any]:
        return {
            "mid_price": 0.0,
            "best_bid": 0.0,
            "best_ask": 0.0,
            "entry_price": 0.0,
            "stop_floor": 0.0,
            "target_shares": 0.0,
            "effective_sell_price": 0.0,
            "sell_proceeds_usdc": 0.0,
            "depth_to_stop_usdc": 0.0,
            "required_exit_value_usdc": 0.0,
            "depth_ratio": 0.0,
            "price_ratio": 0.0,
            "exitability_score": 0.0,
            "sufficient": False,
            "note": reason,
        }
