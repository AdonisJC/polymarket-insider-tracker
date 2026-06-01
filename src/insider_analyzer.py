from __future__ import annotations

import json
import math
import os
import re
import sqlite3
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Tuple

try:
    import requests
except Exception:  # pragma: no cover - optional in local test envs
    requests = None

from data_cache import PolymarketDataCache
try:
    from followability_scorer import FollowabilityConfig, FollowabilityScorer
except ImportError:
    class FollowabilityConfig:
        @classmethod
        def from_env(cls, data_dir=None): return cls()
    class FollowabilityScorer:
        def __init__(self, *a, **kw): pass
        def score(self, *a, **kw): return {"score": 0, "decision": "skip", "multiplier": 1.0}


MONTHS = {
    "january": 1,
    "february": 2,
    "march": 3,
    "april": 4,
    "may": 5,
    "june": 6,
    "july": 7,
    "august": 8,
    "september": 9,
    "october": 10,
    "november": 11,
    "december": 12,
}


def safe_float(value: Any, default: float = 0.0) -> float:
    try:
        if value is None or value == "":
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def safe_int(value: Any, default: int = 0) -> int:
    try:
        if value is None or value == "":
            return default
        return int(float(value))
    except (TypeError, ValueError):
        return default


def utc_iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).isoformat()


def parse_datetime(value: Any) -> Optional[float]:
    if not value:
        return None
    if isinstance(value, (int, float)):
        return float(value) / 1000 if value > 10_000_000_000 else float(value)
    text = str(value).strip()
    if not text:
        return None
    if text.isdigit():
        return parse_datetime(int(text))
    text = text.replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(text).timestamp()
    except ValueError:
        return None


def percentile(values: List[float], pct: float, default: float = 0.0) -> float:
    nums = sorted(v for v in values if v and v > 0)
    if not nums:
        return default
    idx = min(len(nums) - 1, max(0, int(math.ceil((pct / 100.0) * len(nums))) - 1))
    return nums[idx]


class InsiderMoneyAnalyzer:
    """Detect suspicious event-specific flow from cached Polymarket trades."""

    def __init__(self, project_root: Optional[str] = None):
        self.project_root = project_root or os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        self.data_dir = os.path.join(self.project_root, "data")
        self.cache_db = os.path.join(self.data_dir, "cache", "polymarket_cache.sqlite")
        self.lookback_hours = safe_int(os.getenv("POLYMARKET_INSIDER_LOOKBACK_HOURS"), 48)
        self.max_trades = safe_int(os.getenv("POLYMARKET_INSIDER_MAX_TRADES"), 50000)
        self.use_onchain = os.getenv("POLYMARKET_USE_ONCHAIN_IN_FILTERS", "1").lower() not in {"0", "false", "no"}
        self.onchain_max_trades = safe_int(os.getenv("POLYMARKET_INSIDER_ONCHAIN_MAX_TRADES"), self.max_trades)
        self.onchain_history_per_address = safe_int(os.getenv("POLYMARKET_INSIDER_ONCHAIN_HISTORY_PER_ADDRESS"), 5000)
        self.min_group_usdc = safe_float(os.getenv("POLYMARKET_INSIDER_MIN_GROUP_USDC"), 100.0)
        self.top_groups = safe_int(os.getenv("POLYMARKET_INSIDER_TOP_GROUPS"), 120)
        self.output_limit = safe_int(os.getenv("POLYMARKET_INSIDER_OUTPUT_LIMIT"), 50)
        self.include_expired = os.getenv("POLYMARKET_INSIDER_INCLUDE_EXPIRED", "0") == "1"
        self.min_remaining_minutes = safe_int(os.getenv("POLYMARKET_INSIDER_MIN_REMAINING_MINUTES"), 5)
        self.event_window_hours = safe_float(os.getenv("POLYMARKET_INSIDER_EVENT_WINDOW_HOURS"), 24.0)
        self.fast_event_window_minutes = safe_float(os.getenv("POLYMARKET_INSIDER_FAST_EVENT_WINDOW_MINUTES"), 15.0)
        self.directional_concentration_min = safe_float(os.getenv("POLYMARKET_INSIDER_DIRECTIONAL_CONCENTRATION_MIN"), 0.65)
        self.low_history_max_trades = safe_int(os.getenv("POLYMARKET_INSIDER_LOW_HISTORY_MAX_TRADES"), 4)
        self.low_history_max_markets = safe_int(os.getenv("POLYMARKET_INSIDER_LOW_HISTORY_MAX_MARKETS"), 2)
        self.abnormal_min_usdc = safe_float(os.getenv("POLYMARKET_INSIDER_ABNORMAL_MIN_USDC"), 1000.0)
        self.abnormal_median_multiplier = safe_float(os.getenv("POLYMARKET_INSIDER_ABNORMAL_MEDIAN_MULTIPLIER"), 8.0)
        self.coordination_min_addresses = safe_int(os.getenv("POLYMARKET_INSIDER_COORDINATION_MIN_ADDRESSES"), 3)
        self.coordination_window_minutes = safe_float(os.getenv("POLYMARKET_INSIDER_COORDINATION_WINDOW_MINUTES"), 30.0)
        self.price_range_min = safe_float(os.getenv("POLYMARKET_INSIDER_PRICE_RANGE_MIN"), 0.08)
        self.price_push_min = safe_float(os.getenv("POLYMARKET_INSIDER_PRICE_PUSH_MIN"), 0.05)
        self.cold_prior_max_usdc = safe_float(os.getenv("POLYMARKET_INSIDER_COLD_PRIOR_MAX_USDC"), 500.0)
        self.cold_recent_min_usdc = safe_float(os.getenv("POLYMARKET_INSIDER_COLD_RECENT_MIN_USDC"), 500.0)
        # V16 entries are owned by SchemeD -> trade_intent -> TradeExecutor.
        # The legacy detector remains a reporting source unless explicitly enabled.
        self.auto_trade = os.getenv("POLYMARKET_INSIDER_AUTO_TRADE", "0").lower() not in {"0", "false", "no"}
        self.auto_trade_min_score = safe_int(os.getenv("POLYMARKET_INSIDER_AUTO_TRADE_MIN_SCORE"), 80)
        self.auto_trade_min_usdc = safe_float(os.getenv("POLYMARKET_INSIDER_AUTO_TRADE_MIN_USDC"), 1000.0)
        self.auto_trade_max_latest_hours = safe_float(os.getenv("POLYMARKET_INSIDER_AUTO_TRADE_MAX_LATEST_HOURS"), 2.0)
        self.auto_trade_position_multiplier = safe_float(os.getenv("POLYMARKET_INSIDER_POSITION_MULTIPLIER"), 0.25)
        self.auto_trade_watch_enabled = os.getenv("POLYMARKET_INSIDER_AUTO_TRADE_WATCH", "0").lower() in {"1", "true", "yes"}
        self.auto_trade_max_slippage = safe_float(os.getenv("POLYMARKET_INSIDER_MAX_SLIPPAGE"), 0.03)
        self.auto_trade_max_chase = safe_float(os.getenv("POLYMARKET_INSIDER_MAX_CHASE"), 0.03)
        self.auto_trade_max_entry_price = safe_float(os.getenv("POLYMARKET_INSIDER_MAX_ENTRY_PRICE"), 0.85)
        self.auto_trade_require_liquidity = os.getenv("POLYMARKET_INSIDER_REQUIRE_LIQUIDITY", "1").lower() not in {"0", "false", "no"}
        self.auto_trade_allow_sell = os.getenv("POLYMARKET_INSIDER_ALLOW_SELL_SIGNALS", "0").lower() in {"1", "true", "yes"}
        self.auto_trade_min_remaining_minutes = safe_int(
            os.getenv("POLYMARKET_INSIDER_AUTO_TRADE_MIN_REMAINING_MINUTES"),
            max(self.min_remaining_minutes, 30),
        )
        self.auto_trade_stop_loss_pct = safe_float(os.getenv("POLYMARKET_INSIDER_STOP_LOSS_PCT"), 0.12)
        self.auto_trade_take_profit_pct = safe_float(os.getenv("POLYMARKET_INSIDER_TAKE_PROFIT_PCT"), 0.20)
        self.auto_trade_limit = safe_int(os.getenv("POLYMARKET_INSIDER_MAX_AUTO_TRADES_PER_RUN"), 2)
        self.reentry_memory_active = os.getenv("POLYMARKET_INSIDER_REENTRY_MEMORY_ACTIVE", "1").lower() not in {
            "0",
            "false",
            "no",
        }
        self.reentry_memory_lookback_hours = safe_float(os.getenv("POLYMARKET_INSIDER_REENTRY_MEMORY_LOOKBACK_HOURS"), 6.0)
        self.reentry_memory_min_new_usdc = safe_float(os.getenv("POLYMARKET_INSIDER_REENTRY_MIN_NEW_USDC"), 10000.0)
        self.reentry_memory_min_new_addresses = safe_int(os.getenv("POLYMARKET_INSIDER_REENTRY_MIN_NEW_ADDRESSES"), 3)
        self.reentry_memory_hard_loss_pct = safe_float(os.getenv("POLYMARKET_INSIDER_REENTRY_HARD_LOSS_PCT"), 0.08)
        self.reentry_memory_price_recovery_pct = safe_float(os.getenv("POLYMARKET_INSIDER_REENTRY_PRICE_RECOVERY_PCT"), 0.04)
        self.market_multipliers = {
            "esports": safe_float(os.getenv("POLYMARKET_INSIDER_ESPORTS_MULTIPLIER"), 1.0),
            "mlb": safe_float(os.getenv("POLYMARKET_INSIDER_MLB_MULTIPLIER"), 1.0),
            "soccer": safe_float(os.getenv("POLYMARKET_INSIDER_SOCCER_MULTIPLIER"), 1.0),
            "nhl": safe_float(os.getenv("POLYMARKET_INSIDER_NHL_MULTIPLIER"), 1.0),
            "politics_geo": safe_float(os.getenv("POLYMARKET_INSIDER_POLITICS_MULTIPLIER"), 1.0),
            "nba": safe_float(os.getenv("POLYMARKET_INSIDER_NBA_MULTIPLIER"), 0.35),
            "tennis": safe_float(os.getenv("POLYMARKET_INSIDER_TENNIS_MULTIPLIER"), 0.35),
            "other": safe_float(os.getenv("POLYMARKET_INSIDER_OTHER_MULTIPLIER"), 1.0),
        }
        self.risk_market_types = {
            item.strip().lower()
            for item in os.getenv("POLYMARKET_INSIDER_RISK_MARKET_TYPES", "nba,tennis").split(",")
            if item.strip()
        }
        self.risk_market_min_score = safe_int(os.getenv("POLYMARKET_INSIDER_RISK_MARKET_MIN_SCORE"), 100)
        self.risk_market_min_usdc = safe_float(os.getenv("POLYMARKET_INSIDER_RISK_MARKET_MIN_USDC"), 50000.0)
        self.risk_market_min_entry_price = safe_float(os.getenv("POLYMARKET_INSIDER_RISK_MARKET_MIN_ENTRY_PRICE"), 0.55)
        self.low_entry_price_threshold = safe_float(os.getenv("POLYMARKET_INSIDER_LOW_ENTRY_PRICE_THRESHOLD"), 0.45)
        self.low_entry_size_multiplier = safe_float(os.getenv("POLYMARKET_INSIDER_LOW_ENTRY_SIZE_MULTIPLIER"), 0.35)
        self.low_entry_require_group_usdc = safe_float(os.getenv("POLYMARKET_INSIDER_LOW_ENTRY_REQUIRE_GROUP_USDC"), 50000.0)
        self.market_conflict_score_gap = safe_float(os.getenv("POLYMARKET_INSIDER_MARKET_CONFLICT_SCORE_GAP"), 8.0)
        self.market_conflict_size_ratio = safe_float(os.getenv("POLYMARKET_INSIDER_MARKET_CONFLICT_SIZE_RATIO"), 1.25)
        self.tradable_score_active = os.getenv("POLYMARKET_INSIDER_TRADABLE_SCORE_ACTIVE", "1").lower() not in {
            "0",
            "false",
            "no",
        }
        self.tradable_min_score = safe_float(os.getenv("POLYMARKET_INSIDER_TRADABLE_MIN_SCORE"), 50.0)
        self._event_cache: Dict[str, Optional[float]] = {}
        self._closed_position_memory_cache: Optional[List[Dict[str, Any]]] = None
        self.cache = PolymarketDataCache(self.cache_db)
        self.followability_scorer = FollowabilityScorer(FollowabilityConfig.from_env(data_dir=self.data_dir))
        try:
            from edge_allocation_kernel import EdgeAllocationKernel
            self.edge_allocation_kernel = EdgeAllocationKernel(data_dir=os.getenv("POLYMARKET_DATA_DIR", "data"))
        except ImportError:
            class _StubEAK:
                def allocate(self, *a, **kw):
                    return {"active": False, "position_multiplier": 1.0, "position_cap_multiplier": 1.0, "block_entry": False, "block_reason": "", "tier": "leanB", "adaptive_trade": {}}
            self.edge_allocation_kernel = _StubEAK()

    def _connect(self) -> sqlite3.Connection:
        if not os.path.exists(self.cache_db):
            raise FileNotFoundError(f"cache database not found: {self.cache_db}")
        return sqlite3.connect(self.cache_db)

    def _load_recent_trades(self) -> List[Dict[str, Any]]:
        cutoff = int(time.time() - self.lookback_hours * 3600)
        rows: List[Dict[str, Any]] = []
        with self._connect() as conn:
            cur = conn.execute(
                """
                SELECT payload_json, timestamp
                FROM global_trades
                WHERE timestamp >= ? AND payload_json IS NOT NULL
                ORDER BY timestamp DESC
                LIMIT ?
                """,
                (cutoff, self.max_trades),
            )
            for payload_json, row_ts in cur:
                try:
                    payload = json.loads(payload_json)
                except Exception:
                    continue
                row = self._normalize_trade(payload, row_ts)
                if row:
                    rows.append(row)
        if self.use_onchain:
            for payload in self.cache.get_onchain_actions(
                cutoff,
                limit=self.onchain_max_trades,
                include_taker=os.getenv("POLYMARKET_ONCHAIN_INCLUDE_TAKER", "1").lower() not in {"0", "false", "no"},
            ):
                row = self._normalize_trade(payload, payload.get("timestamp"))
                if row:
                    rows.append(row)
        rows = self._dedupe_trades(rows)
        rows.sort(key=lambda item: item["timestamp"], reverse=True)
        return rows

    def _normalize_trade(self, payload: Dict[str, Any], row_ts: Any) -> Optional[Dict[str, Any]]:
        ts = parse_datetime(payload.get("timestamp")) or parse_datetime(row_ts)
        if not ts:
            return None
        address = (payload.get("proxyWallet") or payload.get("address") or payload.get("user") or "").lower()
        market_slug = payload.get("slug") or payload.get("market_slug") or payload.get("eventSlug") or payload.get("conditionId") or ""
        outcome = payload.get("outcome") or payload.get("title") or payload.get("asset") or "unknown"
        side = str(payload.get("side") or payload.get("type") or "").upper() or "UNKNOWN"
        price = safe_float(payload.get("price") or payload.get("avgPrice") or payload.get("fillPrice"))
        size = safe_float(payload.get("size") or payload.get("amount") or payload.get("shares"))
        usdc = safe_float(payload.get("usdcSize") or payload.get("usdcAmount") or payload.get("value"))
        if usdc <= 0 and price > 0 and size > 0:
            usdc = price * size
        if not address or not market_slug or usdc <= 0:
            return None
        return {
            "address": address,
            "timestamp": float(ts),
            "timestamp_iso": utc_iso(float(ts)),
            "market_slug": str(market_slug),
            "event_slug": str(payload.get("eventSlug") or ""),
            "market": payload.get("title") or payload.get("eventTitle") or str(market_slug).replace("-", " ").title(),
            "outcome": str(outcome),
            "side": side,
            "price": price,
            "size": size,
            "usdc_size": usdc,
            "tx_hash": payload.get("transactionHash") or payload.get("txHash") or "",
            "source": payload.get("source") or "global_trades",
            "onchain_role": payload.get("onchainRole") or "",
            "raw": payload,
        }

    @staticmethod
    def _dedupe_trades(trades: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        deduped: Dict[str, Dict[str, Any]] = {}
        for trade in trades:
            tx_hash = str(trade.get("tx_hash") or "")
            key = "|".join(
                [
                    str(trade.get("address") or ""),
                    tx_hash,
                    str(int(trade.get("timestamp") or 0)),
                    str(trade.get("market_slug") or ""),
                    str(trade.get("outcome") or ""),
                    str(trade.get("side") or ""),
                    f"{safe_float(trade.get('price')):.6f}",
                    f"{safe_float(trade.get('usdc_size')):.4f}",
                ]
            )
            existing = deduped.get(key)
            if not existing or existing.get("source") == "onchain_order_fills":
                deduped[key] = trade
        return list(deduped.values())

    def _address_history(self, addresses: set[str]) -> Dict[str, Dict[str, Any]]:
        base = {
            addr: {"trade_count": 0, "markets": set(), "first_ts": None, "total_usdc": 0.0}
            for addr in addresses
        }
        if not addresses:
            return base
        cutoff = int(time.time() - 90 * 86400)
        with self._connect() as conn:
            cur = conn.execute(
                """
                SELECT payload_json, timestamp
                FROM global_trades
                WHERE timestamp >= ? AND payload_json IS NOT NULL
                ORDER BY timestamp DESC
                LIMIT 250000
                """,
                (cutoff,),
            )
            for payload_json, row_ts in cur:
                try:
                    payload = json.loads(payload_json)
                except Exception:
                    continue
                addr = (payload.get("proxyWallet") or payload.get("address") or payload.get("user") or "").lower()
                if addr not in base:
                    continue
                ts = parse_datetime(payload.get("timestamp")) or parse_datetime(row_ts) or 0
                market = payload.get("slug") or payload.get("market_slug") or payload.get("eventSlug") or payload.get("conditionId") or ""
                price = safe_float(payload.get("price") or payload.get("avgPrice") or payload.get("fillPrice"))
                size = safe_float(payload.get("size") or payload.get("amount") or payload.get("shares"))
                usdc = safe_float(payload.get("usdcSize") or payload.get("usdcAmount") or payload.get("value"))
                if usdc <= 0 and price > 0 and size > 0:
                    usdc = price * size
                item = base[addr]
                item["trade_count"] += 1
                if market:
                    item["markets"].add(str(market))
                item["total_usdc"] += max(0.0, usdc)
                if ts and (item["first_ts"] is None or ts < item["first_ts"]):
                    item["first_ts"] = ts
        if self.use_onchain:
            cutoff_end = int(time.time())
            for addr in addresses:
                for payload in self.cache.get_onchain_actions(
                    cutoff,
                    end_ts=cutoff_end,
                    address=addr,
                    limit=self.onchain_history_per_address,
                    include_taker=os.getenv("POLYMARKET_ONCHAIN_INCLUDE_TAKER", "1").lower() not in {"0", "false", "no"},
                ):
                    item = base.get(addr)
                    if not item:
                        continue
                    ts = parse_datetime(payload.get("timestamp")) or 0
                    market = payload.get("slug") or payload.get("market_slug") or payload.get("eventSlug") or payload.get("conditionId") or ""
                    price = safe_float(payload.get("price"))
                    size = safe_float(payload.get("size"))
                    usdc = safe_float(payload.get("usdcSize"))
                    if usdc <= 0 and price > 0 and size > 0:
                        usdc = price * size
                    item["trade_count"] += 1
                    if market:
                        item["markets"].add(str(market))
                    item["total_usdc"] += max(0.0, usdc)
                    if ts and (item["first_ts"] is None or ts < item["first_ts"]):
                        item["first_ts"] = ts
        for item in base.values():
            item["distinct_markets"] = len(item.pop("markets"))
        return base

    def _group_trades(self, trades: List[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], Dict[str, Dict[str, Any]]]:
        market_totals: Dict[str, Dict[str, Any]] = defaultdict(lambda: {"total_usdc": 0.0, "actions": [], "sizes": []})
        grouped: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
        for trade in trades:
            slug = trade["market_slug"]
            market_totals[slug]["total_usdc"] += trade["usdc_size"]
            market_totals[slug]["actions"].append(trade)
            market_totals[slug]["sizes"].append(trade["usdc_size"])
            key = (slug, trade["outcome"], trade["side"])
            if key not in grouped:
                grouped[key] = {
                    "market_slug": slug,
                    "market": trade["market"],
                    "outcome": trade["outcome"],
                    "side": trade["side"],
                    "actions": [],
                    "total_usdc": 0.0,
                    "addresses": set(),
                    "latest_ts": 0.0,
                    "earliest_ts": 0.0,
                }
            item = grouped[key]
            item["actions"].append(trade)
            item["total_usdc"] += trade["usdc_size"]
            item["addresses"].add(trade["address"])
            item["latest_ts"] = max(item["latest_ts"], trade["timestamp"])
            item["earliest_ts"] = trade["timestamp"] if not item["earliest_ts"] else min(item["earliest_ts"], trade["timestamp"])
        rows = [row for row in grouped.values() if row["total_usdc"] >= self.min_group_usdc]
        rows.sort(key=lambda r: (r["total_usdc"], r["latest_ts"]), reverse=True)
        return rows[: self.top_groups], market_totals

    def _metadata_event_ts(self, slug: str) -> Optional[float]:
        if slug in self._event_cache:
            return self._event_cache[slug]
        value = self._slug_event_ts(slug)
        if value or os.getenv("POLYMARKET_INSIDER_GAMMA_LOOKUP", "0") != "1":
            self._event_cache[slug] = value
            return value
        if requests:
            try:
                resp = requests.get(
                    "https://gamma-api.polymarket.com/events",
                    params={"slug": slug},
                    headers={"User-Agent": "polymarket-smart-money/insider-scan"},
                    timeout=2,
                )
                if resp.ok:
                    payload = resp.json()
                    event = payload[0] if isinstance(payload, list) and payload else payload if isinstance(payload, dict) else {}
                    candidates = [
                        event.get("endDate"),
                        event.get("end_date"),
                        event.get("closedTime"),
                        event.get("endDateIso"),
                    ]
                    for market in event.get("markets") or []:
                        candidates.extend([market.get("endDate"), market.get("end_date"), market.get("closedTime")])
                    for candidate in candidates:
                        value = parse_datetime(candidate)
                        if value:
                            break
            except Exception:
                value = None
        self._event_cache[slug] = value
        return value

    def _slug_event_ts(self, slug: str) -> Optional[float]:
        text = re.sub(r"[^a-z0-9]+", "-", slug.lower())
        iso = re.search(r"(20\d{2})-(\d{1,2})-(\d{1,2})", text)
        if iso:
            year = safe_int(iso.group(1), datetime.now(timezone.utc).year)
            month = safe_int(iso.group(2), 1)
            day = safe_int(iso.group(3), 1)
        else:
            m = re.search(r"(january|february|march|april|may|june|july|august|september|october|november|december)-(\d{1,2})(?:-(\d{4}))?", text)
            if not m:
                return None
            year = safe_int(m.group(3), datetime.now(timezone.utc).year)
            month = MONTHS[m.group(1)]
            day = safe_int(m.group(2), 1)
        hour = 23
        minute = 59
        tm = re.search(r"-(\d{1,2})(?:-\d{2})?(am|pm)-?et", text)
        if tm:
            hour = safe_int(tm.group(1), 0)
            if tm.group(2) == "pm" and hour != 12:
                hour += 12
            if tm.group(2) == "am" and hour == 12:
                hour = 0
        try:
            return datetime(year, month, day, hour, minute, tzinfo=timezone.utc).timestamp()
        except ValueError:
            return None

    def _event_window_hours(self, slug: str) -> float:
        text = slug.lower()
        if any(token in text for token in ["15m", "15-min", "15-minute", "up-or-down", "updown"]):
            return max(1.0, self.fast_event_window_minutes) / 60.0
        if any(token in text for token in ["1h", "hourly", "one-hour"]):
            return min(max(1.0, self.event_window_hours), 1.0)
        return max(0.1, self.event_window_hours)

    @staticmethod
    def _market_type(market_slug: str, market_title: str = "") -> str:
        text = f"{market_slug or ''} {market_title or ''}".lower()
        if any(token in text for token in ["dota", "lol-", "valorant", "val-", "cs2", "counter-strike", "league of legends"]):
            return "esports"
        if any(token in text for token in ["wta", "atp", "madrid open", "tennis", "fonseca", "gauff", "rybakin", "sierra", "sonmez", "mertens", "pliskov", "siniako", "mcnally"]):
            return "tennis"
        if "nba-" in text or any(token in text for token in ["celtics", "76ers", "thunder", "suns", "nuggets", "timberwolves", "lakers", "rockets", "spurs", "trail blazers", "cavaliers", "raptors"]):
            return "nba"
        if "mlb-" in text or any(token in text for token in ["yankees", "dodgers", "braves", "phillies", "angels", "royals", "brewers", "pirates", "padres", "diamondbacks", "cubs", "astros", "mariners", "cardinals", "guardians", "blue jays"]):
            return "mlb"
        if any(token in text for token in ["epl-", "fl1-", "bun-", "sea-", "bra-", "mls-", "fc ", "arsenal", "lyonnais", "paris saint-germain", "fiorentina", "como", "lorient", "stuttgart", "fluminense", "fulham", "aston villa", "real sociedad"]):
            return "soccer"
        if any(token in text for token in ["iran", "israel", "hezbollah", "diplomatic", "peace deal", "ceasefire", "trump", "election"]):
            return "politics_geo"
        if "nhl-" in text or any(token in text for token in ["hurricanes", "stars", "wild", "sabres", "bruins", "oilers", "ducks"]):
            return "nhl"
        return "other"

    def _market_type_multiplier(self, market_type: str) -> float:
        return max(0.0, min(safe_float(self.market_multipliers.get(market_type), self.market_multipliers.get("other", 0.6)), 1.0))

    def _shared_counterparty(self, actions: List[Dict[str, Any]]) -> Tuple[bool, str]:
        fields = ["funder", "fundingSource", "from", "to", "maker", "taker", "spender", "owner"]
        owners: Dict[Tuple[str, str], set[str]] = defaultdict(set)
        for action in actions:
            addr = action["address"]
            raw = action.get("raw") or {}
            for field in fields:
                val = raw.get(field)
                if isinstance(val, str) and val.lower().startswith("0x") and val.lower() != addr:
                    owners[(field, val.lower())].add(addr)
        matches = [(field, val, addrs) for (field, val), addrs in owners.items() if len(addrs) >= 2]
        if matches:
            field, val, addrs = max(matches, key=lambda item: len(item[2]))
            return True, f"{len(addrs)} addresses share {field} {val[:10]}...{val[-6:]}"
        return False, "funding-source data unavailable or no shared endpoint found"

    def _criteria(self, group: Dict[str, Any], market: Dict[str, Any], history: Dict[str, Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
        actions = sorted(group["actions"], key=lambda row: row["timestamp"])
        latest_ts = group["latest_ts"]
        now = time.time()
        market_total = max(1.0, market["total_usdc"])
        concentration = group["total_usdc"] / market_total
        event_ts = self._metadata_event_ts(group["market_slug"]) or self._slug_event_ts(group.get("market", ""))
        window_hours = self._event_window_hours(group["market_slug"])
        event_gap_hours = None
        event_hit = False
        if event_ts:
            event_gap_hours = (event_ts - latest_ts) / 3600.0
            event_hit = 0 <= event_gap_hours <= window_hours

        addresses = sorted(group["addresses"])
        low_history = []
        for addr in addresses:
            h = history.get(addr, {})
            outside_usdc = max(0.0, safe_float(h.get("total_usdc")) - sum(a["usdc_size"] for a in actions if a["address"] == addr))
            if safe_int(h.get("trade_count")) <= self.low_history_max_trades or safe_int(h.get("distinct_markets")) <= self.low_history_max_markets or outside_usdc < group["total_usdc"] * 0.25:
                low_history.append(addr)
        low_history_ratio = len(low_history) / max(1, len(addresses))

        sizes = [a["usdc_size"] for a in actions]
        market_median = percentile(market.get("sizes", []), 50, default=1.0)
        largest = max(sizes or [0.0])
        abnormal_ratio = largest / max(1.0, market_median)
        abnormal_hit = group["total_usdc"] >= self.abnormal_min_usdc or abnormal_ratio >= self.abnormal_median_multiplier

        span_minutes = (actions[-1]["timestamp"] - actions[0]["timestamp"]) / 60.0 if len(actions) >= 2 else 0.0
        multi_hit = len(addresses) >= self.coordination_min_addresses and span_minutes <= self.coordination_window_minutes

        prices = [a["price"] for a in actions if a["price"] > 0]
        price_range = (max(prices) - min(prices)) if prices else 0.0
        price_push = (prices[-1] - prices[0]) if len(prices) >= 2 and group["side"] == "BUY" else 0.0
        price_hit = price_range >= self.price_range_min or price_push >= self.price_push_min

        recent_cutoff = latest_ts - 3600
        prior_cutoff = latest_ts - 25 * 3600
        recent_usdc = sum(a["usdc_size"] for a in market["actions"] if a["timestamp"] >= recent_cutoff)
        prior_usdc = sum(a["usdc_size"] for a in market["actions"] if prior_cutoff <= a["timestamp"] < recent_cutoff)
        cold_hit = prior_usdc < self.cold_prior_max_usdc and recent_usdc >= self.cold_recent_min_usdc

        shared_hit, shared_note = self._shared_counterparty(actions)
        return {
            "event_short_window": {
                "hit": event_hit,
                "core": True,
                "value": round(event_gap_hours, 2) if event_gap_hours is not None else None,
                "detail": f"latest trade is {event_gap_hours:.2f}h before event; window {window_hours:.2f}h" if event_gap_hours is not None else "event end time unavailable",
            },
            "directional_concentration": {
                "hit": concentration >= self.directional_concentration_min or len(actions) >= 3,
                "core": True,
                "value": round(concentration, 3),
                "detail": f"same outcome/side flow is {concentration:.1%} of recent market flow; threshold {self.directional_concentration_min:.0%}",
            },
            "new_or_low_history_wallet": {
                "hit": low_history_ratio >= 0.5,
                "core": False,
                "value": round(low_history_ratio, 3),
                "detail": f"{len(low_history)}/{len(addresses)} addresses have low cached history",
            },
            "abnormal_position_size": {
                "hit": abnormal_hit,
                "core": False,
                "value": round(group["total_usdc"], 2),
                "detail": f"group ${group['total_usdc']:.0f}; largest trade is {abnormal_ratio:.1f}x market median",
            },
            "multi_address_coordination": {
                "hit": multi_hit,
                "core": False,
                "value": len(addresses),
                "detail": f"{len(addresses)} addresses acted within {span_minutes:.1f} minutes",
            },
            "shared_funding_or_exit": {
                "hit": shared_hit,
                "core": False,
                "value": 1 if shared_hit else 0,
                "detail": shared_note,
            },
            "price_insensitive_flow": {
                "hit": price_hit,
                "core": False,
                "value": round(price_range, 4),
                "detail": f"price range {price_range:.3f}; buy push {price_push:.3f}",
            },
            "cold_market_burst": {
                "hit": cold_hit,
                "core": False,
                "value": round(recent_usdc, 2),
                "detail": f"prior 24h ${prior_usdc:.0f}; latest hour ${recent_usdc:.0f}",
            },
        }

    def _score_and_tier(self, criteria: Dict[str, Dict[str, Any]]) -> Tuple[int, str, int, int]:
        weights = {
            "event_short_window": 25,
            "directional_concentration": 15,
            "new_or_low_history_wallet": 15,
            "abnormal_position_size": 15,
            "multi_address_coordination": 15,
            "shared_funding_or_exit": 20,
            "price_insensitive_flow": 10,
            "cold_market_burst": 10,
        }
        score = sum(weights[key] for key, item in criteria.items() if item["hit"])
        score = min(100, score)
        core_hits = sum(1 for item in criteria.values() if item["core"] and item["hit"])
        aux_hits = sum(1 for item in criteria.values() if not item["core"] and item["hit"])
        if not criteria["event_short_window"]["hit"]:
            score = min(score, 60)
        if not criteria["directional_concentration"]["hit"]:
            score = min(score, 60)
        if not (criteria["multi_address_coordination"]["hit"] or criteria["abnormal_position_size"]["hit"]):
            score = min(score, 70)
        if core_hits == 2 and aux_hits >= 2:
            tier = "highly_suspicious"
        elif core_hits == 2 and aux_hits >= 1:
            tier = "watch"
        elif score >= 50:
            tier = "abnormal_flow"
        else:
            tier = "low_signal"
        return int(score), tier, core_hits, aux_hits

    @staticmethod
    def _criteria_hit_names(signal: Dict[str, Any]) -> set[str]:
        criteria = signal.get("criteria") or {}
        return {key for key, item in criteria.items() if isinstance(item, dict) and item.get("hit")}

    def _tradable_insider_score(self, signal: Dict[str, Any]) -> Dict[str, Any]:
        """Rank insider signals by followable trading quality, without deciding position size."""
        followability = signal.get("followability") or {}
        score = safe_float(followability.get("score"), 50.0)
        reasons: List[str] = []
        components: Dict[str, float] = {"followability": round(score, 2)}
        hits = self._criteria_hit_names(signal)
        actions = signal.get("actions") or []
        latest_price = safe_float(actions[0].get("price") if actions else signal.get("latest_price"))
        latest_hours = safe_float(signal.get("latest_hours_ago"), 999.0)
        aux_hits = safe_int(signal.get("aux_hits"))
        distinct_addresses = safe_int(signal.get("distinct_addresses"))

        def add(name: str, points: float, reason: str) -> None:
            nonlocal score
            score += points
            components[name] = round(points, 2)
            reasons.append(reason)

        if "shared_funding_or_exit" in hits:
            add("shared_funding_or_exit", 8.0, "shared funding/exit endpoint")
        if "price_insensitive_flow" in hits:
            add("price_insensitive_flow", 8.0, "price-insensitive flow")
        if "new_or_low_history_wallet" in hits:
            add("new_or_low_history_wallet", 4.0, "new/low-history wallet")

        if aux_hits >= 5:
            add("auxiliary_density", 3.0, "dense auxiliary hits")
        elif aux_hits >= 4:
            add("auxiliary_density", 1.5, "solid auxiliary hits")
        elif aux_hits <= 2:
            add("auxiliary_density", -5.0, "thin auxiliary evidence")

        if 0.35 <= latest_price <= 0.65:
            add("entry_price", 4.0, "entry price in durable follow zone")
        elif 0.20 <= latest_price < 0.35:
            add("entry_price", 1.5, "low but followable entry price")
        elif 0.75 <= latest_price <= self.auto_trade_max_entry_price:
            add("entry_price", -1.5, "near upper entry range")
        elif latest_price > 0 and latest_price < 0.20:
            add("entry_price", -8.0, "lottery-like low price")
        elif latest_price > self.auto_trade_max_entry_price:
            add("entry_price", -8.0, "above max entry price")

        if latest_hours <= 0.10:
            add("freshness", 3.0, "very fresh flow")
        elif latest_hours > 0.75:
            add("freshness", -6.0, "stale flow")
        elif latest_hours > 0.40:
            add("freshness", -3.0, "aging flow")

        if distinct_addresses >= 8:
            add("address_breadth", 3.0, "broad address participation")
        elif 0 < distinct_addresses < 3:
            add("address_breadth", -4.0, "narrow address participation")

        if "cold_market_burst" in hits and not ({"shared_funding_or_exit", "price_insensitive_flow"} & hits):
            add("cold_market_burst_quality", -6.0, "cold burst without stronger confirmation")

        score = max(0.0, min(100.0, score))
        if score >= 80:
            decision = "priority"
        elif score >= 65:
            decision = "tradable"
        elif score >= self.tradable_min_score:
            decision = "small"
        else:
            decision = "observe_only"
        return {
            "active": self.tradable_score_active,
            "score": round(score, 2),
            "decision": decision,
            "minimum": round(self.tradable_min_score, 2),
            "reasons": reasons[:8],
            "components": components,
        }

    def _signal_sort_key(self, row: Dict[str, Any]) -> Tuple[bool, float, float, float, float, float]:
        followability = row.get("followability") or {}
        tradable = row.get("tradable_insider") or {}
        return (
            row.get("tier") == "highly_suspicious",
            safe_float(tradable.get("score"), 0.0),
            safe_float(followability.get("score"), 0.0),
            safe_float(row.get("score"), 0.0),
            safe_float(row.get("total_usdc"), 0.0),
            -safe_float(row.get("latest_hours_ago"), 999.0),
        )

    def _signal_row(
        self,
        group: Dict[str, Any],
        market: Dict[str, Any],
        history: Dict[str, Dict[str, Any]],
    ) -> Dict[str, Any]:
        criteria = self._criteria(group, market, history)
        score, tier, core_hits, aux_hits = self._score_and_tier(criteria)
        actions = sorted(group["actions"], key=lambda row: row["timestamp"], reverse=True)
        addresses = sorted(group["addresses"])
        source_counts = Counter(a.get("source") or "unknown" for a in actions)
        now = time.time()
        event_ts = self._metadata_event_ts(group["market_slug"]) or self._slug_event_ts(group.get("market", ""))
        event_hours_remaining = (event_ts - now) / 3600.0 if event_ts else None
        latest_hours_ago = max(0.0, (now - group["latest_ts"]) / 3600.0)
        signal_id = f"{group['market_slug']}::{group['outcome']}::{group['side']}"
        row = {
            "id": signal_id,
            "market": group["market"],
            "market_slug": group["market_slug"],
            "market_type": self._market_type(group["market_slug"], group["market"]),
            "market_url": f"https://polymarket.com/event/{group['market_slug']}",
            "outcome": group["outcome"],
            "side": group["side"],
            "tier": tier,
            "score": score,
            "core_hits": core_hits,
            "aux_hits": aux_hits,
            "total_usdc": round(group["total_usdc"], 2),
            "market_recent_usdc": round(market["total_usdc"], 2),
            "latest_hours_ago": round(latest_hours_ago, 2),
            "event_ends_at": utc_iso(event_ts) if event_ts else None,
            "event_hours_remaining": round(event_hours_remaining, 2) if event_hours_remaining is not None else None,
            "is_expired": bool(event_ts and event_hours_remaining <= 0),
            "action_count": len(actions),
            "distinct_addresses": len(addresses),
            "source_counts": dict(source_counts),
            "criteria": criteria,
            "addresses": [
                {
                    "address": addr,
                    "address_short": f"{addr[:10]}...{addr[-6:]}",
                    "cached_trade_count_90d": safe_int(history.get(addr, {}).get("trade_count")),
                    "cached_market_count_90d": safe_int(history.get(addr, {}).get("distinct_markets")),
                }
                for addr in addresses[:12]
            ],
            "actions": [
                {
                    "address": a["address"],
                    "address_short": f"{a['address'][:10]}...{a['address'][-6:]}",
                    "timestamp": a["timestamp_iso"],
                    "side": a["side"],
                    "outcome": a["outcome"],
                    "price": round(a["price"], 4),
                    "usdc_size": round(a["usdc_size"], 2),
                    "tx_hash": a["tx_hash"],
                    "source": a.get("source") or "",
                    "onchain_role": a.get("onchain_role") or "",
                }
                for a in actions[:20]
            ],
        }
        latest_price = safe_float(actions[0].get("price") if actions else 0.0)
        row["followability"] = self.followability_scorer.score(row, latest_price=latest_price)
        row["tradable_insider"] = self._tradable_insider_score(row)
        return row

    def _write_outputs(self, signals: List[Dict[str, Any]], started_at: float, scanned_trades: int) -> Dict[str, str]:
        os.makedirs(self.data_dir, exist_ok=True)
        run_time = datetime.now(timezone.utc)
        stamp = run_time.strftime("%Y%m%d-%H%M%S")
        json_path = os.path.join(self.data_dir, f"insider-signals-{stamp}.json")
        md_path = os.path.join(self.data_dir, f"insider-signals-{stamp}.md")
        high_count = sum(1 for row in signals if row["tier"] == "highly_suspicious")
        watch_count = sum(1 for row in signals if row["tier"] == "watch")
        payload = {
            "success": True,
            "generated_at": run_time.isoformat(),
            "lookback_hours": self.lookback_hours,
            "scanned_trades": scanned_trades,
            "definition": {
                "core_required": ["event_short_window", "directional_concentration"],
                "auxiliary_min_for_high": 2,
                "watch_rule": "both core criteria and at least one auxiliary criterion",
                "high_rule": "both core criteria and at least two auxiliary criteria",
                "note": "This is a detection filter, not proof of insider trading.",
            },
            "summary": {
                "total_signals": len(signals),
                "highly_suspicious": high_count,
                "watch": watch_count,
                "abnormal_flow": sum(1 for row in signals if row["tier"] == "abnormal_flow"),
                "low_signal": sum(1 for row in signals if row["tier"] == "low_signal"),
                "runtime_seconds": round(time.time() - started_at, 2),
            },
            "signals": signals[: self.output_limit],
        }
        with open(json_path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2)
        with open(md_path, "w", encoding="utf-8") as handle:
            handle.write("# Insider Money Signals\n\n")
            handle.write(f"Generated: {payload['generated_at']}\n\n")
            handle.write(f"Scanned trades: {scanned_trades}\n\n")
            handle.write(f"High: {high_count} | Watch: {watch_count} | Total: {len(signals)}\n\n")
            executed = sum(1 for row in signals if row.get("auto_trade", {}).get("success"))
            attempted = sum(1 for row in signals if row.get("auto_trade", {}).get("attempted"))
            if self.auto_trade:
                handle.write(f"Auto trades: attempted {attempted} | executed {executed}\n\n")
            for row in signals[:20]:
                handle.write(f"## {row['tier']} | score {row['score']} | ${row['total_usdc']:,.0f}\n")
                handle.write(f"{row['market']} | {row['side']} {row['outcome']} | {row['distinct_addresses']} addresses\n\n")
                if row.get("auto_trade"):
                    auto = row["auto_trade"]
                    handle.write(
                        f"Auto trade: {auto.get('status')} | {auto.get('reason') or auto.get('error') or ''}\n\n"
                    )
                hits = [key for key, item in row["criteria"].items() if item["hit"]]
                handle.write("Hits: " + ", ".join(hits) + "\n\n")
        return {"json": json_path, "markdown": md_path}

    @staticmethod
    def _weighted_avg_price(actions: List[Dict[str, Any]]) -> float:
        numerator = sum(safe_float(a.get("price")) * safe_float(a.get("usdc_size")) for a in actions)
        denominator = sum(safe_float(a.get("usdc_size")) for a in actions)
        return numerator / denominator if denominator > 0 else 0.0

    def _auto_trade_block_reason(self, signal: Dict[str, Any]) -> str:
        if not self.auto_trade:
            return "insider auto trade is disabled"
        if signal.get("tier") != "highly_suspicious" and not (self.auto_trade_watch_enabled and signal.get("tier") == "watch"):
            return f"tier {signal.get('tier')} is not auto-tradable"
        if safe_int(signal.get("score")) < self.auto_trade_min_score:
            return f"score {signal.get('score')} below insider auto-trade minimum {self.auto_trade_min_score}"
        tradable = signal.get("tradable_insider") or {}
        if self.tradable_score_active and safe_float(tradable.get("score"), 100.0) < self.tradable_min_score:
            return (
                f"tradable insider score {safe_float(tradable.get('score')):.1f} "
                f"below minimum {self.tradable_min_score:.1f}"
            )
        if safe_float(signal.get("total_usdc")) < self.auto_trade_min_usdc:
            return f"total size ${safe_float(signal.get('total_usdc')):,.0f} below insider auto-trade minimum"
        if safe_float(signal.get("latest_hours_ago"), 999.0) > self.auto_trade_max_latest_hours:
            return f"latest insider flow is {safe_float(signal.get('latest_hours_ago')):.1f}h old"
        remaining = signal.get("event_hours_remaining")
        if remaining is not None and safe_float(remaining) * 60.0 < self.auto_trade_min_remaining_minutes:
            return "event is too close or already expired for auto trade"
        if str(signal.get("side") or "").upper() == "SELL" and not self.auto_trade_allow_sell:
            return "SELL insider signals are disabled for auto trade"
        actions = signal.get("actions") or []
        latest_price = safe_float(actions[0].get("price") if actions else 0.0)
        if latest_price > 0 and latest_price > self.auto_trade_max_entry_price:
            return f"latest price {latest_price:.2f} exceeds insider max entry {self.auto_trade_max_entry_price:.2f}"
        return ""

    def _existing_open_position_reason(self, signal: Dict[str, Any], executor) -> str:
        slug = str(signal.get("market_slug") or "")
        outcome = str(signal.get("outcome") or "").lower()
        direction = str(signal.get("side") or signal.get("direction") or "").upper()
        for position in executor.get_open_positions():
            if str(position.get("market_slug") or "") != slug:
                continue
            position_outcome = str(position.get("outcome") or "").lower()
            position_direction = str(position.get("direction") or "").upper()
            if position_outcome == outcome and position_direction == direction:
                return "existing open position already tracks this insider market/outcome"
        return ""

    def _closed_position_memory(self, executor) -> List[Dict[str, Any]]:
        cached = getattr(self, "_closed_position_memory_cache", None)
        if cached is not None:
            return cached
        positions: Dict[str, Dict[str, Any]] = {}
        for position in (getattr(executor, "trade_state", {}) or {}).get("closed_positions", []) or []:
            if isinstance(position, dict):
                key = str(position.get("position_id") or id(position))
                positions[key] = dict(position)
        iter_files = getattr(executor, "_iter_closed_position_ledger_files", None)
        if callable(iter_files):
            for path in iter_files():
                try:
                    with open(path, "r", encoding="utf-8") as handle:
                        for line in handle:
                            line = line.strip()
                            if not line:
                                continue
                            try:
                                position = json.loads(line)
                            except json.JSONDecodeError:
                                continue
                            if not isinstance(position, dict):
                                continue
                            key = str(position.get("position_id") or f"{path}:{len(positions)}")
                            positions[key] = position
                except FileNotFoundError:
                    continue
        cached = list(positions.values())
        self._closed_position_memory_cache = cached
        return cached

    def _fresh_confirmation_after(self, signal: Dict[str, Any], closed_ts: float) -> Dict[str, Any]:
        actions = []
        for action in signal.get("actions") or []:
            ts = parse_datetime(action.get("timestamp"))
            if ts and ts > closed_ts:
                actions.append((ts, action))
        total_usdc = sum(safe_float(action.get("usdc_size")) for _, action in actions)
        addresses = {
            str(action.get("address") or "").lower()
            for _, action in actions
            if str(action.get("address") or "").strip()
        }
        latest_ts = max([ts for ts, _ in actions] or [0.0])
        latest_price = safe_float((signal.get("actions") or [{}])[0].get("price"))
        return {
            "new_usdc": round(total_usdc, 2),
            "new_addresses": len(addresses),
            "latest_ts": latest_ts,
            "latest_price": latest_price,
            "material": (
                total_usdc >= self.reentry_memory_min_new_usdc
                and len(addresses) >= self.reentry_memory_min_new_addresses
            ),
        }

    def _recent_failed_reentry_reason(self, signal: Dict[str, Any], executor) -> str:
        if not self.reentry_memory_active:
            return ""
        slug = str(signal.get("market_slug") or "")
        outcome = str(signal.get("outcome") or "").lower()
        direction = str(signal.get("side") or signal.get("direction") or "BUY").upper()
        if not slug or not outcome or not direction:
            return ""
        cutoff = time.time() - max(0.1, self.reentry_memory_lookback_hours) * 3600.0
        matching: List[Dict[str, Any]] = []
        for position in self._closed_position_memory(executor):
            if bool(position.get("account_position_only")):
                continue
            if str(position.get("status") or "").lower() != "closed":
                continue
            if str(position.get("market_slug") or "") != slug:
                continue
            if str(position.get("outcome") or "").lower() != outcome:
                continue
            if str(position.get("direction") or "").upper() != direction:
                continue
            closed_ts = parse_datetime(position.get("closed_at")) or 0.0
            if closed_ts < cutoff:
                continue
            pnl_pct = safe_float(position.get("realized_pnl_pct"))
            pnl_usdc = safe_float(position.get("realized_pnl_usdc"))
            if pnl_pct >= 0 and pnl_usdc >= 0:
                continue
            copied = dict(position)
            copied["_closed_ts"] = closed_ts
            matching.append(copied)
        if not matching:
            return ""

        def severity_key(position: Dict[str, Any]) -> Tuple[int, float]:
            reason = str(position.get("exit_reason") or "").lower()
            pnl_pct = safe_float(position.get("realized_pnl_pct"))
            severe = int(
                "hard stop" in reason
                or "soft stop" in reason
                or pnl_pct <= -abs(self.reentry_memory_hard_loss_pct)
            )
            return severe, safe_float(position.get("_closed_ts"))

        failed = max(matching, key=severity_key)
        closed_ts = safe_float(failed.get("_closed_ts"))
        fresh = self._fresh_confirmation_after(signal, closed_ts)
        reason = str(failed.get("exit_reason") or "").lower()
        pnl_pct = safe_float(failed.get("realized_pnl_pct"))
        severe = (
            "hard stop" in reason
            or "soft stop" in reason
            or pnl_pct <= -abs(self.reentry_memory_hard_loss_pct)
        )
        review = {
            "active": True,
            "last_failed_position_id": failed.get("position_id"),
            "last_closed_at": failed.get("closed_at"),
            "last_exit_reason": failed.get("exit_reason"),
            "last_realized_pnl_pct": pnl_pct,
            "last_realized_pnl_usdc": safe_float(failed.get("realized_pnl_usdc")),
            "severe_failure": severe,
            "fresh_confirmation": fresh,
        }
        signal["reentry_memory"] = review
        if not fresh["material"]:
            return (
                "same market/outcome recently closed at a loss; "
                f"fresh post-close flow ${fresh['new_usdc']:,.0f}/{fresh['new_addresses']} addrs "
                "is not material enough for re-entry"
            )
        if severe:
            exit_price = safe_float(failed.get("exit_price"))
            latest_price = safe_float(fresh.get("latest_price"))
            required_price = exit_price * (1.0 + max(0.0, self.reentry_memory_price_recovery_pct))
            if exit_price > 0 and latest_price > 0 and latest_price < required_price:
                return (
                    "same market/outcome hit a recent stop; post-close flow is fresh but price "
                    f"{latest_price:.2f} has not recovered above {required_price:.2f}"
                )
        review["allowed"] = True
        return ""

    def _trade_signal(self, signal, open_positions=None):
        # === LEAN B SHORT-CIRCUIT (方案B) ===
        try:
            import lean_strategy as _ls
        except Exception:
            _ls = None
        if _ls is not None:
            import datetime as _dt
            _actions = signal.get("actions") or []
            _avg = self._weighted_avg_price(_actions) or safe_float(_actions[0].get("price") if _actions else 0)
            _latest = safe_float(_actions[0].get("price") if _actions else _avg, _avg)
            _mt = str(signal.get("market_type") or self._market_type(signal.get("market_slug", ""), signal.get("market", "")))
            _side = str(signal.get("side") or "BUY").upper()
            _tier = signal.get("tier")
            _score = safe_float(signal.get("score"))
            _addrs = [str(a.get("address") or "") for a in (signal.get("addresses") or [])]
            _lsig = _ls.Signal(
                signal_id=str(signal.get("id") or ""),
                market_slug=str(signal.get("market_slug") or ""),
                outcome=str(signal.get("outcome") or ""),
                direction=_side,
                entry_price=_latest,
                tier=_tier,
                score=_score,
                market_type=_mt,
                source_addresses=_addrs,
                timestamp=_dt.datetime.now(_dt.timezone.utc),
            )
            _reason = _ls.filter_signal(_lsig)
            if _reason is not None:
                return {
                    "trade_intent": "entry",
                    "signal_source": "insider_money",
                    "insider_signal_id": signal.get("id"),
                    "market_slug": signal.get("market_slug"),
                    "outcome": signal.get("outcome"),
                    "direction": _side,
                    "lean_block": True,
                    "lean_reason": _reason,
                    "rule_review_decision": "block",
                    "rule_review_reason": "leanB filter: " + str(_reason),
                    "position_multiplier": 0.0,
                    "position_cap_usdc": 0.0,
                    "initial_cap_usdc": 0.0,
                    "target_cap_usdc": 0.0,
                    "max_loss_usdc": 0.0,
                    "insider_tier": _tier,
                    "insider_score": _score,
                    "insider_market_type": _mt,
                    "stop_loss_price": 0.0,
                    "take_profit_price": 0.0,
                    "stop_loss_pct": 0.0,
                    "take_profit_pct": 0.0,
                    "trade_decision": {"allow_entry": False, "block_reason": "leanB filter: " + str(_reason), "stage": "leanB_blocked"},
                    "market_structure": {},
                    "portfolio_risk_governor": {},
                    "edge_allocation": {},
                    "adaptive_trade": {},
                    "insider_addresses": _addrs,
                    "insider_criteria_hits": [],
                    "insider_core_hits": safe_int(signal.get("core_hits")),
                    "insider_aux_hits": safe_int(signal.get("aux_hits")),
                    "insider_total_usdc": safe_float(signal.get("total_usdc")),
                    "insider_market_recent_usdc": safe_float(signal.get("market_recent_usdc")),
                    "insider_distinct_addresses": safe_int(signal.get("distinct_addresses")),
                    "insider_action_count": safe_int(signal.get("action_count")),
                    "insider_latest_hours_ago": safe_float(signal.get("latest_hours_ago")),
                }
            _address = _addrs[0] if _addrs else ""
            return {
                "trade_intent": "entry",
                "signal_source": "insider_money",
                "insider_signal_id": signal.get("id"),
                "address": _address,
                "market": signal.get("market"),
                "market_slug": signal.get("market_slug"),
                "outcome": signal.get("outcome"),
                "direction": _side,
                "trend_strength": _score,
                "total_size": safe_float(signal.get("total_usdc")),
                "avg_price": _avg,
                "lean_allow": True,
                "lean_entry_price": _latest,
                "lean_market_type": _mt,
                "lean_score": _score,
                "lean_tier": _tier,
                "lean_source_address": _address,
                "position_multiplier": 1.0,
                "max_entry_price": min(self.auto_trade_max_entry_price, round(_latest * (1.0 + self.auto_trade_max_chase), 4)) if _latest else 0.0,
                "rule_review_decision": "enter_now",
                "rule_review_score": _score,
                "rule_review_reason": "leanB pass | " + _mt + " | tier=" + str(_tier) + " score=" + str(_score) + " px=" + str(_latest),
                "position_cap_usdc": _ls.MAX_SINGLE_TRADE_NORMAL,
                "initial_cap_usdc": _ls.MAX_SINGLE_TRADE_NORMAL,
                "target_cap_usdc": _ls.MAX_SINGLE_TRADE_NORMAL,
                "max_loss_usdc": _ls.MAX_SINGLE_TRADE_NORMAL,
                "decision_stage": "leanB",
                "trade_decision": {"allow_entry": True, "stage": "leanB", "position_multiplier": 1.0, "position_cap_usdc": _ls.MAX_SINGLE_TRADE_NORMAL},
                "market_structure": {"market_type": _mt, "tier": "leanB"},
                "portfolio_risk_governor": {},
                "edge_allocation": {"active": False, "tier": "leanB"},
                "adaptive_trade": {},
                "stop_loss_price": 0.0,
                "take_profit_price": 0.0,
                "stop_loss_pct": 0.0,
                "take_profit_pct": 0.0,
                "insider_tier": _tier,
                "insider_score": _score,
                "insider_addresses": _addrs,
                "insider_market_type": _mt,
                "insider_criteria_hits": [k for k, v in (signal.get("criteria") or {}).items() if isinstance(v, dict) and v.get("hit")],
                "insider_core_hits": safe_int(signal.get("core_hits")),
                "insider_aux_hits": safe_int(signal.get("aux_hits")),
                "insider_total_usdc": safe_float(signal.get("total_usdc")),
                "insider_market_recent_usdc": safe_float(signal.get("market_recent_usdc")),
                "insider_distinct_addresses": safe_int(signal.get("distinct_addresses")),
                "insider_action_count": safe_int(signal.get("action_count")),
                "insider_latest_hours_ago": safe_float(signal.get("latest_hours_ago")),
                "insider_position_sizing": {"strategy": "leanB", "market_type": _mt, "tier": _tier, "score": _score, "entry_price": _latest},
            }
        # === FALLBACK: 原逻辑 (lean_strategy 不可用时) ===
        actions = signal.get("actions") or []
        avg_price = self._weighted_avg_price(actions) or safe_float(actions[0].get("price") if actions else 0)
        latest_price = safe_float(actions[0].get("price") if actions else avg_price, avg_price)
        trend_strength = max(float(self.auto_trade_min_score), safe_float(signal.get("score")))
        max_entry_price = min(
            self.auto_trade_max_entry_price,
            round(max(latest_price, avg_price) * (1.0 + self.auto_trade_max_chase), 4),
        )
        stop_loss_price = max(0.01, round(latest_price * (1.0 - self.auto_trade_stop_loss_pct), 4)) if latest_price else 0.0
        take_profit_price = min(0.99, round(latest_price * (1.0 + self.auto_trade_take_profit_pct), 4)) if latest_price else 0.0
        address = ""
        if signal.get("addresses"):
            address = str(signal["addresses"][0].get("address") or "")
        elif actions:
            address = str(actions[0].get("address") or "")
        market_type = str(signal.get("market_type") or self._market_type(signal.get("market_slug", ""), signal.get("market", "")))
        market_multiplier = self._market_type_multiplier(market_type)
        low_entry_multiplier = 1.0
        low_entry_reason = ""
        if (
            latest_price > 0
            and latest_price < self.low_entry_price_threshold
            and safe_float(signal.get("total_usdc")) < self.low_entry_require_group_usdc
        ):
            low_entry_multiplier = max(0.0, min(self.low_entry_size_multiplier, 1.0))
            low_entry_reason = f"low entry price {latest_price:.2f} size x{low_entry_multiplier:.2f}"
        elif latest_price > 0 and latest_price < self.low_entry_price_threshold:
            low_entry_reason = f"low entry price {latest_price:.2f} allowed by strong group size"
        base_multiplier = max(0.0, min(self.auto_trade_position_multiplier, 1.0))
        try:
            from trade_decision_engine import DecisionConfig, TradeDecisionEngine
        except ImportError:
            class DecisionConfig:
                @classmethod
                def from_env(cls): return cls()
            class TradeDecisionEngine:
                def __init__(self, *a, **kw): pass
                def decide_insider_entry(self, *a, **kw):
                    return {"allow_entry": False, "block_reason": "leanB stub", "position_multiplier": 0.0, "position_cap_usdc": 0.0, "initial_cap_usdc": 0.0, "target_cap_usdc": 0.0, "max_loss_usdc": 0.0, "stage": "leanB_fallback"}

        decision_signal = dict(signal)
        decision_signal["market_type"] = market_type
        decision = TradeDecisionEngine(DecisionConfig.from_env()).decide_insider_entry(
            decision_signal,
            latest_price=latest_price,
            base_multiplier=base_multiplier,
            market_multiplier=market_multiplier,
            low_entry_multiplier=low_entry_multiplier,
            open_positions=open_positions or [],
        )
        if not hasattr(self, "edge_allocation_kernel"):
            if hasattr(self, "data_dir"):
                try:
                    from edge_allocation_kernel import EdgeAllocationKernel
                    self.edge_allocation_kernel = EdgeAllocationKernel(data_dir=os.getenv("POLYMARKET_DATA_DIR", "data"))
                except ImportError:
                    class _StubEAK2:
                        def allocate(self, *a, **kw):
                            return {"active": False, "position_multiplier": 1.0, "position_cap_multiplier": 1.0, "block_entry": False, "block_reason": "", "tier": "leanB", "adaptive_trade": {}}
                    self.edge_allocation_kernel = _StubEAK2()
            else:
                class _NeutralEdgeAllocationKernel:
                    def allocate(self, *_args, **_kwargs):
                        return {
                            "active": False,
                            "position_multiplier": 1.0,
                            "position_cap_multiplier": 1.0,
                            "block_entry": False,
                            "block_reason": "",
                            "tier": "neutral",
                            "adaptive_trade": {},
                        }

                self.edge_allocation_kernel = _NeutralEdgeAllocationKernel()
        edge_allocation = self.edge_allocation_kernel.allocate(
            decision_signal,
            decision,
            latest_price=latest_price,
            market_type=market_type,
        )
        decision["edge_allocation"] = edge_allocation
        if edge_allocation.get("block_entry"):
            decision["allow_entry"] = False
            decision["block_reason"] = edge_allocation.get("block_reason") or "edge allocation blocked entry"
        final_multiplier = safe_float(decision.get("position_multiplier"))
        edge_multiplier = safe_float(edge_allocation.get("position_multiplier"), 1.0)
        final_multiplier = max(0.0, min(final_multiplier * edge_multiplier, 1.0))
        decision["position_multiplier"] = round(final_multiplier, 4)
        cap_multiplier = safe_float(edge_allocation.get("position_cap_multiplier"), 1.0)
        if cap_multiplier > 0:
            for cap_key in ("position_cap_usdc", "initial_cap_usdc", "target_cap_usdc", "max_loss_usdc"):
                value = safe_float(decision.get(cap_key))
                if value > 0:
                    decision[cap_key] = round(value * cap_multiplier, 2)
        criteria_hits = [
            key for key, item in (signal.get("criteria") or {}).items()
            if isinstance(item, dict) and item.get("hit")
        ]
        reason_tail = decision.get("reason") or f"{market_type} size x{final_multiplier:.2f}"
        if edge_allocation.get("active"):
            reason_tail = f"{reason_tail} | edge {edge_allocation.get('tier')} x{edge_multiplier:.2f}"
        adaptive_trade = edge_allocation.get("adaptive_trade") if isinstance(edge_allocation.get("adaptive_trade"), dict) else {}
        if low_entry_reason:
            reason_tail = f"{reason_tail} | {low_entry_reason}"
        return {
            "trade_intent": "entry",
            "signal_source": "insider_money",
            "insider_signal_id": signal.get("id"),
            "address": address,
            "market": signal.get("market"),
            "market_slug": signal.get("market_slug"),
            "outcome": signal.get("outcome"),
            "direction": signal.get("side"),
            "trend_strength": trend_strength,
            "total_size": safe_float(signal.get("total_usdc")),
            "avg_price": avg_price,
            "position_multiplier": final_multiplier,
            "max_entry_price": max_entry_price,
            "rule_review_decision": "enter_now",
            "rule_review_score": safe_float(signal.get("score")),
            "rule_review_reason": (
                f"insider {signal.get('tier')} | core {signal.get('core_hits')} aux {signal.get('aux_hits')} | "
                f"${safe_float(signal.get('total_usdc')):,.0f} | {reason_tail}"
            ),
            "position_cap_usdc": safe_float(decision.get("position_cap_usdc")),
            "initial_cap_usdc": safe_float(decision.get("initial_cap_usdc")),
            "target_cap_usdc": safe_float(decision.get("target_cap_usdc")),
            "max_loss_usdc": safe_float(decision.get("max_loss_usdc")),
            "decision_stage": decision.get("stage"),
            "trade_decision": decision,
            "market_structure": decision.get("market_structure") or {},
            "portfolio_risk_governor": decision.get("portfolio_risk_governor") or {},
            "edge_allocation": edge_allocation,
            "adaptive_trade": adaptive_trade,
            "insider_latest_action_ts": safe_int(decision.get("latest_action_ts")),
            "stop_loss_price": stop_loss_price,
            "take_profit_price": take_profit_price,
            "stop_loss_pct": self.auto_trade_stop_loss_pct,
            "take_profit_pct": self.auto_trade_take_profit_pct,
            "insider_tier": signal.get("tier"),
            "insider_score": signal.get("score"),
            "insider_addresses": [row.get("address") for row in signal.get("addresses", [])],
            "insider_market_type": market_type,
            "insider_criteria_hits": criteria_hits,
            "insider_core_hits": safe_int(signal.get("core_hits")),
            "insider_aux_hits": safe_int(signal.get("aux_hits")),
            "insider_total_usdc": safe_float(signal.get("total_usdc")),
            "insider_market_recent_usdc": safe_float(signal.get("market_recent_usdc")),
            "insider_distinct_addresses": safe_int(signal.get("distinct_addresses")),
            "insider_action_count": safe_int(signal.get("action_count")),
            "insider_latest_hours_ago": safe_float(signal.get("latest_hours_ago")),
            "insider_position_sizing": {
                "base_multiplier": base_multiplier,
                "market_type": market_type,
                "market_multiplier": market_multiplier,
                "low_entry_multiplier": low_entry_multiplier,
                "low_entry_reason": low_entry_reason,
                "final_multiplier": final_multiplier,
                "position_cap_usdc": safe_float(decision.get("position_cap_usdc")),
                "initial_cap_usdc": safe_float(decision.get("initial_cap_usdc")),
                "target_cap_usdc": safe_float(decision.get("target_cap_usdc")),
                "max_loss_usdc": safe_float(decision.get("max_loss_usdc")),
                "decision_stage": decision.get("stage"),
                "market_structure": decision.get("market_structure") or {},
                "signal_strength": decision.get("signal_strength") or {},
                "followability": decision.get("followability") or {},
                "price_geometry": decision.get("price_geometry") or {},
                "ledger_feedback": decision.get("ledger_feedback") or {},
                "portfolio_risk_governor": decision.get("portfolio_risk_governor") or {},
                "edge_allocation": edge_allocation,
                "loss_budget": decision.get("loss_budget") or {},
                "shadow": decision.get("shadow") or {},
                "shadow_base_multiplier": base_multiplier,
                "shadow_unadjusted_amount_hint": safe_float(signal.get("total_usdc")) * 0.15 * base_multiplier,
            },
        }

    def _liquidity_block_reason(self, signal: Dict[str, Any], amount: float) -> str:
        try:
            from liquidity_checker import LiquidityChecker

            liq = LiquidityChecker().check(str(signal.get("market_slug") or ""), str(signal.get("outcome") or ""), amount)
        except Exception as exc:
            return f"liquidity check failed: {exc}"
        signal["auto_trade_liquidity"] = liq
        if safe_float(liq.get("mid_price")) <= 0:
            return f"liquidity unavailable: {liq.get('note') or 'no orderbook'}" if self.auto_trade_require_liquidity else ""
        slippage = safe_float(liq.get("slippage_pct"))
        if slippage > self.auto_trade_max_slippage:
            return f"slippage {slippage:.1%} exceeds insider max {self.auto_trade_max_slippage:.1%}"
        return ""

    def _apply_exitability_budget(
        self,
        signal: Dict[str, Any],
        trade_signal: Dict[str, Any],
        amount: float,
    ) -> Dict[str, Any]:
        if os.getenv("POLYMARKET_EXITABILITY_BUDGET_ACTIVE", "1").strip().lower() in {"0", "false", "no", "off"}:
            return {"active": False, "adjusted_amount": round(amount, 2), "factor": 1.0, "reason": "disabled"}
        if amount <= 0:
            return {"active": True, "adjusted_amount": 0.0, "factor": 1.0, "reason": "zero amount"}

        liq = signal.get("auto_trade_liquidity") if isinstance(signal.get("auto_trade_liquidity"), dict) else {}
        trade_signal["auto_trade_liquidity"] = liq
        entry_price = safe_float(liq.get("effective_price") or liq.get("best_ask") or trade_signal.get("avg_price"))
        stop_price = safe_float(trade_signal.get("stop_loss_price"))
        try:
            from liquidity_checker import LiquidityChecker

            exitability = LiquidityChecker().check_exitability(
                str(signal.get("market_slug") or ""),
                str(signal.get("outcome") or ""),
                amount,
                entry_price=entry_price,
                stop_price=stop_price,
            )
        except Exception as exc:
            exitability = {
                "sufficient": True,
                "exitability_score": 1.0,
                "note": f"exitability check failed open: {exc}",
            }

        decision = trade_signal.get("trade_decision") if isinstance(trade_signal.get("trade_decision"), dict) else {}
        followability = decision.get("followability") if isinstance(decision.get("followability"), dict) else {}
        market_structure = trade_signal.get("market_structure") if isinstance(trade_signal.get("market_structure"), dict) else {}
        topology = market_structure.get("topology") if isinstance(market_structure.get("topology"), dict) else {}
        topology_name = str(topology.get("topology") or market_structure.get("topology") or "")
        risk_class = str(topology.get("risk_class") or "")
        score = safe_float(signal.get("score") or trade_signal.get("insider_score"))
        follow_score = safe_float(followability.get("score"))
        strong_evidence = safe_int((decision.get("edge_allocation") or {}).get("strong_evidence_count"))
        adaptive_trade = trade_signal.get("adaptive_trade") if isinstance(trade_signal.get("adaptive_trade"), dict) else {}
        alpha_router = adaptive_trade.get("alpha_router") if isinstance(adaptive_trade.get("alpha_router"), dict) else {}
        alpha_lane = str(alpha_router.get("lane") or "")
        quality_tier = str(adaptive_trade.get("quality_tier") or "")

        base_floor = safe_float(os.getenv("POLYMARKET_EXITABILITY_CORE_FLOOR", "0.65"))
        base_floor = max(0.20, min(base_floor, 1.0))
        core_quality = (
            alpha_lane in {"CONVEX_ALPHA", "ALPHA_MAX", "CORE_FOLLOW"}
            and quality_tier in {"convex_alpha", "alpha_max", "premium", "standard"}
            and score >= 90
            and follow_score >= 75
            and strong_evidence >= 2
        )
        if core_quality:
            base_floor = max(base_floor, safe_float(os.getenv("POLYMARKET_EXITABILITY_STRONG_CORE_FLOOR", "0.72")))
        elif alpha_lane == "THIN_FOLLOW" and score >= 90 and strong_evidence >= 2:
            base_floor = min(base_floor, safe_float(os.getenv("POLYMARKET_EXITABILITY_THIN_CORE_FLOOR", "0.50")))
        elif quality_tier == "defensive" or alpha_lane in {"EXPLORE", "NO_EDGE"}:
            base_floor = min(base_floor, safe_float(os.getenv("POLYMARKET_EXITABILITY_DEFENSIVE_CORE_FLOOR", "0.35")))
        if topology_name != "reversal_capable" and risk_class != "recovery" and core_quality:
            base_floor = max(base_floor, safe_float(os.getenv("POLYMARKET_EXITABILITY_NON_REVERSAL_FLOOR", "0.85")))
        elif topology_name == "terminal_jump" or risk_class == "strict":
            base_floor = min(base_floor, safe_float(os.getenv("POLYMARKET_EXITABILITY_STRICT_MAX_FLOOR", "0.55")) if not core_quality else base_floor)
        base_floor = max(0.20, min(base_floor, 1.0))

        exit_score = safe_float(exitability.get("exitability_score"), 1.0)
        if exitability.get("sufficient") or exit_score >= 1.0:
            factor = 1.0
            reason = "exit depth supports full core+elastic size"
        else:
            factor = base_floor + (1.0 - base_floor) * max(0.0, min(exit_score, 1.0))
            reason = (
                f"exitability stress keeps {quality_tier or alpha_lane or 'standard'} "
                f"core {base_floor:.0%} and reduces elastic size"
            )
        factor = max(base_floor, min(factor, 1.0))
        adjusted = round(max(0.0, amount * factor), 2)
        budget = {
            "active": True,
            "nominal_amount": round(amount, 2),
            "adjusted_amount": adjusted,
            "factor": round(factor, 4),
            "core_floor": round(base_floor, 4),
            "topology": topology_name,
            "risk_class": risk_class,
            "alpha_lane": alpha_lane,
            "quality_tier": quality_tier,
            "core_quality": bool(core_quality),
            "reason": reason,
            "liquidity": liq,
            "exitability": exitability,
        }
        trade_signal["execution_exitability"] = budget
        if adjusted < amount:
            trade_signal["execution_position_cap_usdc"] = adjusted
            trade_signal["rule_review_reason"] = (
                f"{trade_signal.get('rule_review_reason') or ''} | exitability x{factor:.2f}"
            )
        return budget

    @staticmethod
    def _signal_relation_to_position(position: Dict[str, Any], signal: Dict[str, Any]) -> str:
        position_outcome = str(position.get("outcome") or "").lower()
        signal_outcome = str(signal.get("outcome") or "").lower()
        signal_side = str(signal.get("side") or signal.get("direction") or "").upper()
        position_side = str(position.get("direction") or "BUY").upper()
        if not position_outcome or not signal_outcome or signal_side not in {"BUY", "SELL"}:
            return "none"

        same_outcome = signal_outcome == position_outcome
        if position_side == "SELL":
            if same_outcome and signal_side == "SELL":
                return "support"
            if same_outcome and signal_side == "BUY":
                return "oppose"
            if not same_outcome and signal_side == "BUY":
                return "support_weak"
            if not same_outcome and signal_side == "SELL":
                return "oppose"
            return "none"

        if same_outcome and signal_side == "BUY":
            return "support"
        if same_outcome and signal_side == "SELL":
            return "oppose"
        if not same_outcome and signal_side == "BUY":
            return "oppose"
        if not same_outcome and signal_side == "SELL":
            return "support_weak"
        return "none"

    def _market_direction_evidence(
        self,
        position: Dict[str, Any],
        signals: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        slug = str(position.get("market_slug") or "")
        evidence: Dict[str, Any] = {
            "support_usdc": 0.0,
            "opposing_usdc": 0.0,
            "support_count": 0,
            "opposing_count": 0,
            "support_best_score": 0.0,
            "opposing_best_score": 0.0,
            "support_best_signal": None,
            "opposing_best_signal": None,
            "classification": "none",
            "signal_state": "missing",
            "reason": "no fresh same-market insider flow",
        }
        if not slug:
            return evidence

        for signal in signals:
            if str(signal.get("market_slug") or "") != slug:
                continue
            relation = self._signal_relation_to_position(position, signal)
            amount = safe_float(signal.get("total_usdc"))
            score = safe_float(signal.get("score"))
            if relation in {"support", "support_weak"}:
                weight = 0.45 if relation == "support_weak" else 1.0
                evidence["support_usdc"] += amount * weight
                evidence["support_count"] += 1
                if score > safe_float(evidence.get("support_best_score")):
                    evidence["support_best_score"] = score
                    evidence["support_best_signal"] = signal
            elif relation == "oppose":
                evidence["opposing_usdc"] += amount
                evidence["opposing_count"] += 1
                if score > safe_float(evidence.get("opposing_best_score")):
                    evidence["opposing_best_score"] = score
                    evidence["opposing_best_signal"] = signal

        support_usdc = safe_float(evidence.get("support_usdc"))
        opposing_usdc = safe_float(evidence.get("opposing_usdc"))
        support_score = safe_float(evidence.get("support_best_score"))
        opposing_score = safe_float(evidence.get("opposing_best_score"))
        support_ratio = support_usdc / max(opposing_usdc, 1.0)
        opposing_ratio = opposing_usdc / max(support_usdc, 1.0)
        score_gap = opposing_score - support_score
        min_material_usdc = max(self.auto_trade_min_usdc, 5000.0)
        opposing_dominant = (
            opposing_usdc >= min_material_usdc
            and opposing_ratio >= max(1.35, self.market_conflict_size_ratio)
            and score_gap >= -5.0
            and (opposing_score >= 90.0 or opposing_usdc >= 15000.0 or safe_int(evidence.get("opposing_count")) >= 2)
        )
        support_dominant = (
            support_usdc >= min_material_usdc
            and support_ratio >= 1.15
            and support_score >= opposing_score - self.market_conflict_score_gap
        )
        evidence.update(
            {
                "support_ratio": round(support_ratio, 4),
                "opposing_ratio": round(opposing_ratio, 4),
                "score_gap": round(score_gap, 2),
                "opposing_dominant": opposing_dominant,
                "support_dominant": support_dominant,
            }
        )

        if support_dominant:
            evidence["classification"] = "support_dominant"
            evidence["signal_state"] = "confirmed"
            evidence["reason"] = (
                f"same-market flow still supports position "
                f"(${support_usdc:,.0f} vs ${opposing_usdc:,.0f})"
            )
        elif support_usdc > 0 and opposing_usdc > 0:
            evidence["classification"] = "mixed"
            evidence["signal_state"] = "weak"
            evidence["reason"] = (
                f"same-market flow is mixed; manage by lifecycle "
                f"(${support_usdc:,.0f} support vs ${opposing_usdc:,.0f} reverse)"
            )
        elif support_usdc > 0:
            evidence["classification"] = "support_present"
            evidence["signal_state"] = "confirmed"
            evidence["reason"] = f"fresh same-market support remains (${support_usdc:,.0f})"
        elif opposing_usdc > 0:
            evidence["classification"] = "opposing_present"
            evidence["signal_state"] = "weak"
            evidence["reason"] = (
                f"reverse same-market flow present but not an exit command "
                f"(${opposing_usdc:,.0f}); manage by lifecycle"
            )
        return evidence

    def _open_market_conflict_block_reason(self, signal: Dict[str, Any], executor) -> str:
        slug = str(signal.get("market_slug") or "")
        outcome = str(signal.get("outcome") or "").lower()
        direction = str(signal.get("side") or signal.get("direction") or "").upper()
        if not slug or not outcome:
            return ""
        for position in executor.get_open_positions():
            if str(position.get("market_slug") or "") != slug:
                continue
            same_outcome = str(position.get("outcome") or "").lower() == outcome
            same_direction = str(position.get("direction") or "").upper() == direction
            if same_outcome and same_direction:
                continue
            return (
                "same-market position already active; reverse flow is lifecycle evidence, "
                "not an immediate close-and-flip command"
            )
        return ""

    def _matching_insider_proxy_for_position(
        self,
        position: Dict[str, Any],
        signals: List[Dict[str, Any]],
    ) -> Optional[SimpleNamespace]:
        evidence = self._market_direction_evidence(position, signals)
        support_signal = evidence.get("support_best_signal")
        opposing_signal = evidence.get("opposing_best_signal")
        best = support_signal or opposing_signal
        if not best:
            return None
        signal_state = str(evidence.get("signal_state") or "missing")
        decision = "enter_now" if signal_state == "confirmed" else "observe"
        return SimpleNamespace(
            market=best.get("market"),
            market_slug=best.get("market_slug"),
            outcome=best.get("outcome"),
            decision=decision,
            rule_review_decision=decision,
            score=safe_float(best.get("score")),
            reason=evidence.get("reason") or "same-market direction evidence reviewed",
            market_direction_evidence=evidence,
        )

    def _tracked_source_sell_exit_signal(
        self,
        position: Dict[str, Any],
        signals: List[Dict[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        slug = str(position.get("market_slug") or "")
        outcome = str(position.get("outcome") or "").lower()
        source_address = str(position.get("source_address") or "").lower()
        if not slug or not outcome or not source_address:
            return None
        competitors = [
            signal
            for signal in signals
            if str(signal.get("market_slug") or "") == slug
            and str(signal.get("outcome") or "").lower() == outcome
            and str(signal.get("side") or "").upper() == "SELL"
            and (
                source_address in {
                    str(row.get("address") or "").lower()
                    for row in (signal.get("addresses") or [])
                }
                or source_address in {
                    str(row.get("address") or "").lower()
                    for row in (signal.get("actions") or [])
                }
            )
        ]
        if not competitors:
            return None
        leader = max(competitors, key=self._signal_sort_key)
        return {
            "alert": "tracked source address sell signal",
            "market_slug": leader.get("market_slug"),
            "market": leader.get("market"),
            "outcome": position.get("outcome"),
            "address_short": source_address[:12],
            "usdc_size": safe_float(leader.get("total_usdc")),
            "hours_ago": safe_float(leader.get("latest_hours_ago")),
        }

    def _monitor_live_positions(self, executor, signals: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        from rule_review_analyzer import RuleReviewAnalyzer

        reviewer = RuleReviewAnalyzer(data_dir=self.data_dir)
        reviews: List[Dict[str, Any]] = []
        for position in executor.get_open_positions():
            if str(position.get("execution_mode") or "").lower() != "live":
                continue
            if str(position.get("position_lifecycle_state") or position.get("lifecycle_state") or "").upper() in {
                "EXIT_PENDING",
                "CLOSED",
                "SETTLED_REDEEMABLE",
                "TERMINAL_LOSS",
            }:
                continue
            try:
                snapshot = executor.get_position_market_snapshot(position)
                current_price = safe_float(snapshot.get("reference_price"))
            except Exception as exc:
                reviews.append(
                    {
                        "position_id": position.get("position_id"),
                        "market": position.get("market_title"),
                        "action": "error",
                        "reason": f"snapshot unavailable: {exc}",
                    }
                )
                continue

            matching_signal = self._matching_insider_proxy_for_position(position, signals)
            exit_signal = self._tracked_source_sell_exit_signal(position, signals)
            review = reviewer.review_open_position(position, current_price, matching_signal, exit_signal)
            account_lifecycle_state = str(position.get("position_lifecycle_state") or "").upper()
            if account_lifecycle_state == "QUARANTINED" and review.action == "hold":
                review.action = "exit_now"
                review.reason = "quarantined live account position; source unclear, exit-only lifecycle state"
                review.risk_note = f"{review.risk_note} | quarantine exit"
            terminal_reason = ""
            if snapshot.get("market_closed") or snapshot.get("market_archived"):
                terminal_reason = "market closed or archived; reconcile live position"
            elif snapshot.get("market_end_passed") and not snapshot.get("market_accepting_orders"):
                terminal_reason = "market end date passed and no longer accepts orders"
            elif snapshot.get("terminal_price"):
                terminal_reason = "terminal market price reached"
            if terminal_reason and review.action == "hold":
                review.action = "exit_now"
                review.reason = terminal_reason
                review.risk_note = f"{review.risk_note} | terminal cleanup"

            item = {
                "position_id": position.get("position_id"),
                "market": position.get("market_title"),
                "market_slug": position.get("market_slug"),
                "outcome": position.get("outcome"),
                "action": review.action,
                "reason": review.reason,
                "current_price": review.current_price,
                "pnl_pct": review.pnl_pct,
                "lifecycle_state": position.get("lifecycle_state"),
                "exit_success": False,
                "exit_ref": "",
            }
            if review.action == "exit_now":
                result = executor.execute_exit(position, review.reason, review.__dict__)
                item["exit_success"] = bool(result.get("success"))
                item["exit_ref"] = str(result.get("tx_hash") or result.get("order_id") or "")
                if not result.get("success"):
                    item["reason"] = str(result.get("error") or review.reason)
            elif review.action == "protect_profit":
                payload = dict(review.__dict__)
                payload["partial_exit"] = True
                result = executor.execute_exit(position, review.reason, payload)
                item["exit_success"] = bool(result.get("success"))
                item["exit_ref"] = str(result.get("tx_hash") or result.get("order_id") or "")
                if not result.get("success"):
                    item["reason"] = str(result.get("error") or review.reason)
            elif review.state_updates:
                executor.update_open_position_state(str(position.get("position_id") or ""), review.state_updates)
            reviews.append(item)
        return reviews

    def _market_dominance_block_reason(self, signal: Dict[str, Any], candidates: List[Dict[str, Any]]) -> str:
        slug = str(signal.get("market_slug") or "")
        outcome = str(signal.get("outcome") or "").lower()
        if not slug or not outcome:
            return ""

        competitors = [
            row
            for row in candidates
            if row is not signal
            and str(row.get("market_slug") or "") == slug
            and str(row.get("outcome") or "").lower() != outcome
        ]
        if not competitors:
            return ""

        ranked = sorted(
            [signal] + competitors,
            key=lambda row: (
                safe_float(row.get("score")),
                safe_float(row.get("total_usdc")),
                -safe_float(row.get("latest_hours_ago"), 999.0),
            ),
            reverse=True,
        )
        leader = ranked[0]
        runner_up = ranked[1]
        if leader is not signal:
            return (
                "same-market insider flow favors another outcome: "
                f"{leader.get('outcome')} score {safe_int(leader.get('score'))} "
                f"${safe_float(leader.get('total_usdc')):,.0f}"
            )

        score_gap = safe_float(signal.get("score")) - safe_float(runner_up.get("score"))
        size_ratio = safe_float(signal.get("total_usdc")) / max(1.0, safe_float(runner_up.get("total_usdc")))
        if score_gap < self.market_conflict_score_gap and size_ratio < self.market_conflict_size_ratio:
            return (
                "same-market insider flow is conflicted; leader is not dominant enough "
                f"(score gap {score_gap:.1f}, size ratio {size_ratio:.2f}x)"
            )

        signal["market_conflict_review"] = {
            "allowed": True,
            "leader_outcome": signal.get("outcome"),
            "runner_up_outcome": runner_up.get("outcome"),
            "score_gap": round(score_gap, 2),
            "size_ratio": round(size_ratio, 3),
        }
        return ""

    def _shadow_amount(self, executor, trade_signal: Dict[str, Any]) -> float:
        decision = trade_signal.get("trade_decision") or {}
        shadow = decision.get("shadow") or {}
        if not shadow.get("enabled"):
            return 0.0
        shadow_signal = dict(trade_signal)
        shadow_signal["position_multiplier"] = safe_float(shadow.get("position_multiplier"), trade_signal.get("position_multiplier"))
        shadow_signal["position_cap_usdc"] = safe_float(shadow.get("position_cap_usdc"), trade_signal.get("position_cap_usdc"))
        return executor.calculate_position(shadow_signal)

    def _append_decision_shadow_record(
        self,
        signal: Dict[str, Any],
        trade_signal: Dict[str, Any],
        auto: Dict[str, Any],
        *,
        actual_amount: float = 0.0,
        shadow_amount: float = 0.0,
    ) -> None:
        decision = trade_signal.get("trade_decision") or {}
        if not (decision.get("shadow") or {}).get("enabled"):
            return
        shadow_dir = os.path.join(self.data_dir, "decision-shadow")
        os.makedirs(shadow_dir, exist_ok=True)
        path = os.path.join(shadow_dir, f"decision-shadow-{datetime.now(timezone.utc).strftime('%Y-%m')}.jsonl")
        record = {
            "recorded_at": datetime.now(timezone.utc).isoformat(),
            "signal_id": signal.get("id"),
            "market": signal.get("market"),
            "market_slug": signal.get("market_slug"),
            "outcome": signal.get("outcome"),
            "side": signal.get("side"),
            "score": safe_float(signal.get("score")),
            "total_usdc": safe_float(signal.get("total_usdc")),
            "actual": {
                "status": auto.get("status"),
                "reason": auto.get("reason") or auto.get("error") or "",
                "amount": round(safe_float(actual_amount), 2),
                "position_multiplier": safe_float(trade_signal.get("position_multiplier")),
                "position_cap_usdc": safe_float(trade_signal.get("position_cap_usdc")),
                "execution_position_cap_usdc": safe_float(trade_signal.get("execution_position_cap_usdc")),
                "exitability_budget": trade_signal.get("execution_exitability") or auto.get("exitability_budget") or {},
            },
            "shadow": {
                "amount": round(safe_float(shadow_amount), 2),
                **(decision.get("shadow") or {}),
            },
            "decision": {
                "stage": decision.get("stage"),
                "allow_entry": decision.get("allow_entry"),
                "market_structure": decision.get("market_structure") or {},
                "followability": decision.get("followability") or {},
                "price_geometry": decision.get("price_geometry") or {},
                "ledger_feedback": decision.get("ledger_feedback") or {},
                "reason": decision.get("reason"),
            },
        }
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")

    def _record_blocked_decision_shadow(self, signal: Dict[str, Any], executor, auto: Dict[str, Any]) -> None:
        tradable_tier = signal.get("tier") == "highly_suspicious" or (
            self.auto_trade_watch_enabled and signal.get("tier") == "watch"
        )
        if not tradable_tier or str(signal.get("side") or "").upper() == "SELL":
            return
        try:
            trade_signal = self._trade_signal(signal, executor.get_open_positions())
            amount = executor.calculate_position(trade_signal)
            shadow_amount = self._shadow_amount(executor, trade_signal)
            signal["followability"] = (trade_signal.get("trade_decision") or {}).get("followability") or {}
            auto["amount"] = amount
            auto["shadow_amount"] = shadow_amount
            auto["trade_decision_shadow"] = (trade_signal.get("trade_decision") or {}).get("shadow") or {}
            auto["followability"] = signal["followability"]
            self._append_decision_shadow_record(
                signal,
                trade_signal,
                auto,
                actual_amount=amount,
                shadow_amount=shadow_amount,
            )
        except Exception as exc:
            auto["shadow_error"] = str(exc)

    def _execute_auto_trades(self, signals: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        if not self.auto_trade or self.auto_trade_limit <= 0:
            return []
        from trade_executor import TradeConfig, TradeExecutor

        executor = TradeExecutor(TradeConfig.from_env(data_dir=self.data_dir))
        ranked_signals = sorted(signals, key=self._signal_sort_key, reverse=True)
        auto_trade_candidates = [
            signal for signal in signals
            if not self._auto_trade_block_reason(signal)
        ]
        results: List[Dict[str, Any]] = []
        executed_or_attempted = 0
        for signal in ranked_signals:
            auto = {"attempted": False, "success": False, "status": "blocked", "reason": ""}
            signal["auto_trade"] = auto
            block = self._auto_trade_block_reason(signal)
            if block:
                auto["reason"] = block
                self._record_blocked_decision_shadow(signal, executor, auto)
                continue
            market_conflict = self._market_dominance_block_reason(signal, auto_trade_candidates)
            if market_conflict:
                auto["reason"] = market_conflict
                self._record_blocked_decision_shadow(signal, executor, auto)
                continue
            reentry_block = self._recent_failed_reentry_reason(signal, executor)
            if reentry_block:
                auto["reason"] = reentry_block
                self._record_blocked_decision_shadow(signal, executor, auto)
                continue
            open_conflict = self._open_market_conflict_block_reason(signal, executor)
            if open_conflict:
                auto["reason"] = open_conflict
                self._record_blocked_decision_shadow(signal, executor, auto)
                continue

            trade_signal = self._trade_signal(signal, executor.get_open_positions())
            decision = trade_signal.get("trade_decision") or {}
            signal["followability"] = decision.get("followability") or {}
            shadow_amount = self._shadow_amount(executor, trade_signal)
            auto["shadow_amount"] = shadow_amount
            auto["trade_decision_shadow"] = (decision.get("shadow") or {})
            auto["followability"] = signal["followability"]
            if not decision.get("allow_entry", True):
                auto["reason"] = str(decision.get("block_reason") or "trade decision blocked entry")
                self._append_decision_shadow_record(signal, trade_signal, auto, shadow_amount=shadow_amount)
                continue

            amount = executor.calculate_position(trade_signal)
            liquidity_block = self._liquidity_block_reason(signal, amount)
            if liquidity_block:
                auto["reason"] = liquidity_block
                self._append_decision_shadow_record(signal, trade_signal, auto, actual_amount=amount, shadow_amount=shadow_amount)
                continue
            exitability_budget = self._apply_exitability_budget(signal, trade_signal, amount)
            amount = safe_float(exitability_budget.get("adjusted_amount"), amount)
            auto["exitability_budget"] = exitability_budget

            auto["attempted"] = True
            auto["status"] = "attempted"
            auto["amount"] = amount
            self._append_decision_shadow_record(signal, trade_signal, auto, actual_amount=amount, shadow_amount=shadow_amount)
            result = executor.execute_trade(trade_signal)
            auto["success"] = bool(result.get("success"))
            auto["status"] = "executed" if result.get("success") else "failed"
            auto["error"] = str(result.get("error") or "")
            if not auto["success"] and auto["error"] and not auto.get("reason"):
                auto["reason"] = auto["error"]
            auto["tx_hash"] = str(result.get("tx_hash") or result.get("order_id") or "")
            auto["execution_mode"] = str(result.get("execution_mode") or "")
            auto["resolved_market"] = result.get("resolved_market", {})
            results.append(
                {
                    "signal_id": signal.get("id"),
                    "market": signal.get("market"),
                    "outcome": signal.get("outcome"),
                    "side": signal.get("side"),
                    **auto,
                }
            )
            executed_or_attempted += 1
            if executed_or_attempted >= self.auto_trade_limit:
                break
        return results

    def run(self) -> Dict[str, Any]:
        started_at = time.time()
        print("[insider] loading recent global trades")
        trades = self._load_recent_trades()
        if not trades:
            raise RuntimeError("no recent global trades found in cache")
        print(f"[insider] loaded {len(trades)} normalized trades")
        groups, market_totals = self._group_trades(trades)
        print(f"[insider] evaluating {len(groups)} candidate outcome/side groups")
        addresses = set()
        for group in groups:
            addresses.update(group["addresses"])
        history = self._address_history(addresses)
        signals = []
        skipped_expired = 0
        min_remaining_hours = self.min_remaining_minutes / 60.0
        for group in groups:
            market = market_totals[group["market_slug"]]
            row = self._signal_row(group, market, history)
            remaining = row.get("event_hours_remaining")
            if not self.include_expired and remaining is not None and remaining <= min_remaining_hours:
                skipped_expired += 1
                continue
            if row["score"] >= 35 or row["tier"] in {"highly_suspicious", "watch"}:
                signals.append(row)
        signals.sort(key=self._signal_sort_key, reverse=True)
        try:
            from trade_executor import TradeConfig, TradeExecutor

            executor = TradeExecutor(TradeConfig.from_env(data_dir=self.data_dir))
            redemption_results = executor.auto_redeem_resolved_positions()
            if redemption_results:
                redeemed = sum(1 for item in redemption_results if item.get("success"))
                failed = len(redemption_results) - redeemed
                print(f"[insider] auto-redeem resolved positions: redeemed={redeemed} failed={failed}")
            lifecycle_reviews = []
            if str(os.getenv("POLYMARKET_LEGACY_INSIDER_LIFECYCLE_MONITOR", "0")).lower() in {"1", "true", "yes", "on"}:
                lifecycle_reviews = self._monitor_live_positions(executor, signals)
                if lifecycle_reviews:
                    exits = sum(1 for item in lifecycle_reviews if item.get("action") in {"exit_now", "protect_profit"})
                    failed_exits = sum(
                        1
                        for item in lifecycle_reviews
                        if item.get("action") in {"exit_now", "protect_profit"} and not item.get("exit_success")
                    )
                    print(
                        "[insider] legacy live lifecycle monitor: "
                        f"positions={len(lifecycle_reviews)} exits={exits} failed_exits={failed_exits}"
                    )
        except Exception as exc:
            lifecycle_reviews = []
            print(f"[insider] live lifecycle warning: {exc}")
        auto_trade_results = self._execute_auto_trades(signals)
        paths = self._write_outputs(signals, started_at, len(trades))
        print(f"[insider] signals: {len(signals)}")
        print(f"[insider] skipped expired/too-late groups: {skipped_expired}")
        print(
            f"[insider] auto trades: attempted={sum(1 for row in auto_trade_results if row.get('attempted'))} "
            f"success={sum(1 for row in auto_trade_results if row.get('success'))}"
        )
        print(f"[insider] json: {paths['json']}")
        return {
            "success": True,
            "mode": "insider-scan",
            "signals": len(signals),
            "highly_suspicious": sum(1 for row in signals if row["tier"] == "highly_suspicious"),
            "watch": sum(1 for row in signals if row["tier"] == "watch"),
            "skipped_expired": skipped_expired,
            "json_path": paths["json"],
            "markdown_path": paths["markdown"],
            "auto_trade_attempted": sum(1 for row in auto_trade_results if row.get("attempted")),
            "auto_trade_success": sum(1 for row in auto_trade_results if row.get("success")),
            "auto_trade_results": auto_trade_results,
            "live_lifecycle_reviews": lifecycle_reviews,
            "notification": (
                f"Insider scan completed: {len(signals)} signals; "
                f"high={sum(1 for row in signals if row['tier'] == 'highly_suspicious')}; "
                f"watch={sum(1 for row in signals if row['tier'] == 'watch')}; "
                f"auto={sum(1 for row in auto_trade_results if row.get('success'))}/"
                f"{sum(1 for row in auto_trade_results if row.get('attempted'))}"
            ),
            "error": None,
        }


if __name__ == "__main__":
    result = InsiderMoneyAnalyzer().run()
    raise SystemExit(0 if result.get("success") else 1)
