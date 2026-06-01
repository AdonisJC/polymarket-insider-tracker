"""
Polymarket data fetching for the smart money candidate pool.

Layer 1:
- Goldsky PNL subgraph for broad candidate discovery
- Local multi-signal pre-ranking to avoid a pure whale list

Layer 2:
- Polymarket Data API activity feed for recent trade sizing
- Polymarket Data API closed positions for 90-day realized performance
"""

from bisect import bisect_right
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
import math
import os
import threading
import time
from typing import Dict, List, Tuple

from data_cache import PolymarketDataCache
import requests
from requests import HTTPError


class PolymarketFetcher:
    """Fetch and normalize Polymarket smart money inputs."""

    PNL_URL = (
        "https://api.goldsky.com/api/public/project_cl6mb8i9h0003e201j6li0diw/"
        "subgraphs/pnl-subgraph/0.0.14/gn"
    )
    ACTIVITY_URL = "https://data-api.polymarket.com/activity"
    CLOSED_POSITIONS_URL = "https://data-api.polymarket.com/closed-positions"
    GLOBAL_TRADES_URL = "https://data-api.polymarket.com/trades"

    LAYER1_LIMIT = 1000
    ACTIVITY_PAGE_SIZE = 500
    ACTIVITY_SLICE_DAYS = 14
    LAYER1_PAGE_SIZE = 100
    LAYER1_RECENT_PROBE_LIMIT = 1
    LAYER1_RECENT_PROBE_CANDIDATE_LIMIT = 240
    LAYER1_RECENT_PROBE_WORKERS = 4
    LAYER1_MIN_RECENT_ACTIVE = 50
    DETAIL_MAX_WORKERS = 4
    GLOBAL_TRADE_PAGE_SIZE = 1000
    GLOBAL_TRADE_MAX_OFFSET = 4000
    GLOBAL_TRADE_MIN_SIZE = 25.0
    GLOBAL_TRADE_MIN_ADDRESS_VOLUME = 1000.0
    GLOBAL_TRADE_MIN_ADDRESS_TRADES = 3
    GLOBAL_TRADE_CANDIDATE_LIMIT = 600
    MAX_ACTIVITY_OFFSET_PER_SLICE = 2500
    CLOSED_POSITIONS_PAGE_SIZE = 50
    MAX_CLOSED_POSITIONS_OFFSET = 1000
    MIN_TRADE_USD = 10.0

    def __init__(self, lookback_days: int = 90):
        self.lookback_days = lookback_days
        self._thread_local = threading.local()
        self.cache = PolymarketDataCache.default()
        # API failure tracking for alert integration
        self._api_failures: Dict[str, int] = {}
        self._api_successes: Dict[str, int] = {}

    @staticmethod
    def _exponential_backoff(attempt: int, base_seconds: float = 2.0, max_seconds: float = 30.0) -> float:
        """Exponential backoff with jitter to avoid thundering herd."""
        import random
        delay = min(base_seconds * (2 ** attempt), max_seconds)
        jitter = random.uniform(0, delay * 0.25)
        return delay + jitter

    def _record_api_result(self, api_name: str, success: bool):
        """Track API health for degradation decisions."""
        if success:
            self._api_successes[api_name] = self._api_successes.get(api_name, 0) + 1
            self._api_failures.pop(api_name, None)
        else:
            self._api_failures[api_name] = self._api_failures.get(api_name, 0) + 1

    def _api_consecutive_failures(self, api_name: str) -> int:
        return self._api_failures.get(api_name, 0)

    def get_api_health_report(self) -> Dict[str, int]:
        """Return API failure counts for alert integration."""
        return dict(self._api_failures)

    def _get_session(self) -> requests.Session:
        session = getattr(self._thread_local, "session", None)
        if session is None:
            session = requests.Session()
            self._thread_local.session = session
        return session

    def _query_subgraph(
        self,
        url: str,
        query: str,
        variables: Dict | None = None,
        retries: int = 3,
    ) -> Dict:
        headers = {"Content-Type": "application/json"}
        payload = {"query": query, "variables": variables or {}}

        if url == self.PNL_URL:
            retries = int(os.getenv("POLYMARKET_GOLDSKY_PNL_RETRIES", str(retries)))
            timeout = float(os.getenv("POLYMARKET_GOLDSKY_PNL_TIMEOUT", "10"))
        else:
            timeout = 30

        for attempt in range(retries):
            try:
                response = self._get_session().post(
                    url,
                    headers=headers,
                    json=payload,
                    timeout=timeout,
                )
                response.raise_for_status()
                data = response.json()
                if data.get("errors"):
                    raise RuntimeError(str(data["errors"]))
                self._record_api_result("goldsky_pnl", True)
                return data
            except Exception as exc:
                self._record_api_result("goldsky_pnl", False)
                print(f"  Subgraph error on attempt {attempt + 1}: {exc}")
                if attempt < retries - 1:
                    time.sleep(self._exponential_backoff(attempt, base_seconds=2.0))
                else:
                    return {"data": None, "error": str(exc)}

        return {"data": None, "error": "subgraph retries exhausted"}

    def _get_json_with_status(
        self,
        url: str,
        params: Dict | None = None,
        retries: int = 3,
        api_name: str = "data_api",
    ) -> Tuple[object, str | None]:
        for attempt in range(retries):
            try:
                response = self._get_session().get(url, params=params, timeout=30)
                response.raise_for_status()
                self._record_api_result(api_name, True)
                return response.json(), None
            except HTTPError as exc:
                self._record_api_result(api_name, False)
                status_code = exc.response.status_code if exc.response is not None else None
                if status_code and 400 <= status_code < 500 and status_code != 429:
                    print(f"  API client error {status_code}; treating as terminal for params={params}")
                    return [], "client_error"
                print(f"  API error on attempt {attempt + 1}: {exc}")
                if attempt < retries - 1:
                    time.sleep(self._exponential_backoff(attempt, base_seconds=2.0))
                else:
                    return [], "error"
            except Exception as exc:
                self._record_api_result(api_name, False)
                print(f"  API error on attempt {attempt + 1}: {exc}")
                if attempt < retries - 1:
                    time.sleep(self._exponential_backoff(attempt, base_seconds=2.0))
                else:
                    return [], "error"

        return [], "error"

    @staticmethod
    def _as_float(value) -> float:
        if value is None:
            return 0.0
        try:
            return float(value)
        except (TypeError, ValueError):
            return 0.0

    @staticmethod
    def _as_int(value) -> int:
        try:
            return int(float(value))
        except (TypeError, ValueError):
            return 0

    @staticmethod
    def _clamp(value: float, lower: float, upper: float) -> float:
        return max(lower, min(value, upper))

    def _lookback_window(self) -> Tuple[int, int]:
        end = datetime.now(timezone.utc)
        start = end - timedelta(days=self.lookback_days)
        return int(start.timestamp()), int(end.timestamp())

    def _time_slices(self, start_ts: int, end_ts: int) -> List[Tuple[int, int]]:
        slices: List[Tuple[int, int]] = []
        cursor = datetime.fromtimestamp(start_ts, tz=timezone.utc)
        end = datetime.fromtimestamp(end_ts, tz=timezone.utc)

        while cursor < end:
            slice_end = min(cursor + timedelta(days=self.ACTIVITY_SLICE_DAYS), end)
            slices.append((int(cursor.timestamp()), int(slice_end.timestamp())))
            cursor = slice_end

        return slices

    def _percentile_score(self, value: float, sorted_values: List[float]) -> float:
        if not sorted_values:
            return 50.0

        n = len(sorted_values)
        idx = bisect_right(sorted_values, value)
        return (idx / n) * 100

    def fetch_top_positions(self, limit: int = 1000) -> List[Dict]:
        """Fetch the top PNL positions for Layer 1 discovery."""
        target_limit = max(50, min(limit, self.LAYER1_LIMIT))
        page_size = min(self.LAYER1_PAGE_SIZE, target_limit)

        print(f"Layer 1: Fetching up to {target_limit} positions from PNL subgraph...")
        print("  Note: prefer paged retrieval to avoid large-query Goldsky timeouts")

        positions_by_id: Dict[str, Dict] = {}
        page_failures: List[int] = []

        for skip in range(0, target_limit, page_size):
            current_first = min(page_size, target_limit - skip)
            print(f"  Trying Goldsky page first={current_first}, skip={skip}")
            query = f"""
            {{
                userPositions(
                    first: {current_first}
                    skip: {skip}
                    orderBy: totalBought
                    orderDirection: desc
                ) {{
                    id
                    user
                    tokenId
                    amount
                    avgPrice
                    realizedPnl
                    totalBought
                }}
            }}
            """

            result = self._query_subgraph(self.PNL_URL, query, {})
            if result.get("error") and not result.get("data"):
                page_failures.append(skip)
                print(f"  Goldsky page failed at skip={skip}: {str(result.get('error'))[:240]}")
                if os.getenv("POLYMARKET_GOLDSKY_STOP_ON_FIRST_ERROR", "1") == "1":
                    print("  Goldsky PNL source enabled but unavailable this run; stop probing this source")
                    break
            data = result.get("data") or {}
            page = data.get("userPositions", [])

            if not page:
                page_failures.append(skip)
                print(f"  Goldsky page returned no rows at skip={skip}")
                continue

            for position in page:
                position_id = position.get("id") or f"{position.get('user')}:{position.get('tokenId')}"
                positions_by_id[position_id] = position

            print(f"  Page ok: {len(page)} rows, cumulative unique positions {len(positions_by_id)}")

            if len(positions_by_id) >= target_limit:
                break
            if len(page) < current_first:
                break

        positions = list(positions_by_id.values())
        positions.sort(key=lambda item: self._as_int(item.get("totalBought", 0)), reverse=True)

        if positions:
            if page_failures:
                print(f"  Goldsky page failures/skips: {page_failures}")
            print(f"  Fetched {len(positions[:target_limit])} positions across paged queries")
            return positions[:target_limit]

        raise RuntimeError("Layer 1 Goldsky query failed after paged attempts")

    def fetch_cached_pnl_positions(self, limit: int = 1000) -> List[Dict]:
        """Build a PNL discovery lane from cached Data API closed positions."""
        target_limit = max(50, min(limit, self.LAYER1_LIMIT))
        min_positions = int(os.getenv("POLYMARKET_LOCAL_PNL_MIN_POSITIONS", "3"))
        sql = """
            SELECT
                address,
                COUNT(*) AS position_count,
                SUM(COALESCE(CAST(json_extract(payload_json, '$.totalBought') AS REAL), 0)) AS total_bought,
                SUM(COALESCE(CAST(json_extract(payload_json, '$.realizedPnl') AS REAL), 0)) AS realized_pnl,
                SUM(CASE
                    WHEN COALESCE(CAST(json_extract(payload_json, '$.realizedPnl') AS REAL), 0) > 0
                    THEN 1 ELSE 0 END
                ) AS winning_positions
            FROM closed_positions
            WHERE address IS NOT NULL AND address != ''
            GROUP BY address
            HAVING position_count >= ? AND total_bought > 0
            ORDER BY total_bought DESC
            LIMIT ?
        """
        try:
            with self.cache._lock, self.cache._connect() as conn:
                rows = conn.execute(sql, (min_positions, target_limit)).fetchall()
        except Exception as exc:
            print(f"  Local PNL cache discovery unavailable: {exc}")
            return []

        positions: List[Dict] = []
        for address, position_count, total_bought, realized_pnl, winning_positions in rows:
            if not address:
                continue
            positions.append({
                "id": f"local-pnl:{address}",
                "user": str(address).lower(),
                "tokenId": "local-pnl",
                "amount": "0",
                "avgPrice": "0",
                "totalBought": str(int(float(total_bought or 0.0) * 1_000_000)),
                "realizedPnl": str(int(float(realized_pnl or 0.0) * 1_000_000)),
                "_positionCount": int(position_count or 0),
                "_winningPositions": int(winning_positions or 0),
                "_source": "local_closed_positions_cache",
            })
        print(f"  Local PNL cache discovery produced {len(positions)} candidate address records")
        return positions

    def _record_key(self, record: Dict) -> str:
        return ":".join(
            [
                str(record.get("id") or ""),
                str(record.get("transactionHash") or ""),
                str(record.get("timestamp") or ""),
                str(record.get("asset") or ""),
                str(record.get("conditionId") or ""),
                str(record.get("slug") or ""),
                str(record.get("side") or ""),
                str(record.get("size") or ""),
                str(record.get("price") or ""),
            ]
        )

    def _merge_records(self, primary: List[Dict], fallback: List[Dict]) -> List[Dict]:
        merged: Dict[str, Dict] = {}
        for record in primary + fallback:
            if not isinstance(record, dict):
                continue
            key = self._record_key(record)
            if key not in merged:
                merged[key] = record
        rows = list(merged.values())
        rows.sort(key=lambda item: self._as_int(item.get("timestamp", 0)), reverse=True)
        return rows

    def fetch_recent_global_trades(self, limit: int | None = None) -> List[Dict]:
        """Fetch recent market-wide trades to discover active addresses beyond PNL whales."""
        max_rows = min(limit or self.GLOBAL_TRADE_MAX_OFFSET, self.GLOBAL_TRADE_MAX_OFFSET)
        page_size = min(self.GLOBAL_TRADE_PAGE_SIZE, max_rows)
        start_ts, _ = self._lookback_window()

        print(f"Layer 0: Fetching up to {max_rows} recent global trades from Data API...")
        trades_by_id: Dict[str, Dict] = {}
        page_failures = 0

        for offset in range(0, max_rows, page_size):
            page, status = self._get_json_with_status(
                self.GLOBAL_TRADES_URL,
                params={"limit": page_size, "offset": offset},
                retries=3,
                api_name="global_trades",
            )
            if status is not None or not isinstance(page, list) or not page:
                page_failures += 1
                print(f"  Global trades page failed/empty at offset={offset}")
                if page_failures >= 3:
                    break
                continue

            old_rows = 0
            for trade in page:
                ts = self._as_int(trade.get("timestamp", 0))
                if ts and ts < start_ts:
                    old_rows += 1
                    continue
                address = (trade.get("proxyWallet") or trade.get("user") or "").lower()
                if not address:
                    continue
                trade_id = ":".join(
                    [
                        address,
                        str(ts),
                        str(trade.get("asset") or trade.get("conditionId") or trade.get("slug") or ""),
                        str(trade.get("side") or ""),
                        str(trade.get("size") or ""),
                        str(trade.get("price") or ""),
                    ]
                )
                trades_by_id[trade_id] = trade

            print(f"  Global trades page ok: {len(page)} rows, cumulative unique trades {len(trades_by_id)}")
            if len(page) < page_size or old_rows == len(page):
                break

        # Degradation: if API returned nothing, fall back entirely to cache
        if not trades_by_id and page_failures > 0:
            fail_count = self._api_consecutive_failures("global_trades")
            print(f"  [degradation] global trades API failed {fail_count} times; using cache only")

        trades = list(trades_by_id.values())
        trades.sort(key=lambda item: self._as_int(item.get("timestamp", 0)), reverse=True)
        stored_count = self.cache.store_global_trades(trades)
        cached_trades = self.cache.get_global_trades(start_ts, limit=50000)
        if cached_trades:
            merged_trades = self._merge_records(trades, cached_trades)
            if len(merged_trades) > len(trades):
                print(f"  Cache added {len(merged_trades) - len(trades)} global trades from local history")
            trades = merged_trades
        if os.getenv("POLYMARKET_USE_ONCHAIN_IN_FILTERS", "1").lower() not in {"0", "false", "no"}:
            onchain_limit = int(os.getenv("POLYMARKET_GLOBAL_ONCHAIN_SUPPLEMENT_LIMIT", "50000"))
            onchain_trades = self.cache.get_onchain_actions(
                start_ts,
                limit=onchain_limit,
                include_taker=os.getenv("POLYMARKET_ONCHAIN_INCLUDE_TAKER", "1").lower() not in {"0", "false", "no"},
            )
            if onchain_trades:
                before = len(trades)
                trades = self._merge_records(trades, onchain_trades)
                added = len(trades) - before
                if added:
                    print(f"  On-chain supplement added {added} mapped global trades")
        print(f"  Fetched {len(trades)} recent global trades ({stored_count} stored this run)")
        return trades

    def refresh_global_trades_cache(
        self,
        page_size: int | None = None,
        max_pages: int | None = None,
        min_pages: int | None = None,
        overlap_minutes: int | None = None,
    ) -> Dict:
        """Incrementally refresh market-wide trades for insider-money scanning.

        The Data API is offset-based and newest-first. We fetch enough overlapping
        pages to survive inserts while the job runs, then stop once records are
        older than the cached high-water mark minus a configurable overlap.
        """
        page_size = page_size or int(os.getenv("POLYMARKET_GLOBAL_TRADES_PAGE_SIZE", "1000"))
        max_pages = max_pages or int(os.getenv("POLYMARKET_GLOBAL_TRADES_MAX_PAGES", "4"))
        min_pages = min_pages or int(os.getenv("POLYMARKET_GLOBAL_TRADES_MIN_PAGES", "4"))
        overlap_minutes = overlap_minutes or int(os.getenv("POLYMARKET_GLOBAL_TRADES_OVERLAP_MINUTES", "180"))

        page_size = max(100, min(page_size, 1000))
        max_pages = max(1, max_pages)
        min_pages = max(1, min(min_pages, max_pages))

        before_stats = self.cache.table_stats("global_trades")
        cached_max_ts = before_stats.get("max_event_ts") or 0
        cutoff_ts = max(0, cached_max_ts - (overlap_minutes * 60))

        print(
            "Global trades refresh: "
            f"page_size={page_size}, max_pages={max_pages}, min_pages={min_pages}, "
            f"overlap={overlap_minutes}m"
        )

        trades_by_id: Dict[str, Dict] = {}
        pages_ok = 0
        pages_failed = 0
        stop_reason = "max_pages"

        for page_index in range(max_pages):
            offset = page_index * page_size
            page, status = self._get_json_with_status(
                self.GLOBAL_TRADES_URL,
                params={"limit": page_size, "offset": offset},
                retries=3,
                api_name="global_trades_refresh",
            )
            if status is not None or not isinstance(page, list):
                pages_failed += 1
                print(f"  Page failed at offset={offset}: {status or 'invalid'}")
                if pages_failed >= 3:
                    stop_reason = "api_failures"
                    break
                continue
            if not page:
                stop_reason = "empty_page"
                break

            pages_ok += 1
            page_newest = 0
            page_oldest = 0
            for trade in page:
                ts = self._as_int(trade.get("timestamp", 0))
                if ts:
                    page_newest = max(page_newest, ts)
                    page_oldest = ts if not page_oldest else min(page_oldest, ts)
                address = (trade.get("proxyWallet") or trade.get("user") or "").lower()
                trade_id = ":".join(
                    [
                        address,
                        str(ts),
                        str(trade.get("asset") or trade.get("conditionId") or trade.get("slug") or ""),
                        str(trade.get("side") or ""),
                        str(trade.get("size") or ""),
                        str(trade.get("price") or ""),
                    ]
                )
                trades_by_id[trade_id] = trade

            print(
                f"  Page {page_index + 1}/{max_pages} ok: rows={len(page)}, "
                f"unique={len(trades_by_id)}, newest={page_newest}, oldest={page_oldest}"
            )

            if len(page) < page_size:
                stop_reason = "short_page"
                break
            if pages_ok >= min_pages and cutoff_ts and page_oldest and page_oldest <= cutoff_ts:
                stop_reason = "overlap_reached"
                break

        trades = list(trades_by_id.values())
        stored_count = self.cache.store_global_trades(trades)
        after_stats = self.cache.table_stats("global_trades")
        now_ts = int(time.time())
        event_lag_seconds = (
            now_ts - after_stats["max_event_ts"]
            if after_stats.get("max_event_ts")
            else None
        )
        fetch_lag_seconds = (
            now_ts - after_stats["max_fetched_at"]
            if after_stats.get("max_fetched_at")
            else None
        )
        result = {
            "fetched_unique": len(trades),
            "stored_this_run": stored_count,
            "pages_ok": pages_ok,
            "pages_failed": pages_failed,
            "stop_reason": stop_reason,
            "cache_before": before_stats,
            "cache_after": after_stats,
            "event_lag_seconds": event_lag_seconds,
            "fetch_lag_seconds": fetch_lag_seconds,
        }
        print(f"Global trades refresh result: {result}")
        return result

    def aggregate_by_user_global_trades(self, trades: List[Dict]) -> List[Dict]:
        """Aggregate market-wide recent trades into address-level discovery candidates."""
        user_stats: Dict[str, Dict] = {}

        for trade in trades:
            address = (trade.get("proxyWallet") or trade.get("user") or "").lower()
            if not address:
                continue

            size = self._as_float(trade.get("size", 0.0))
            if size < self.GLOBAL_TRADE_MIN_SIZE:
                continue

            if address not in user_stats:
                user_stats[address] = {
                    "address": address,
                    "position_count": 0,
                    "total_bought": 0.0,
                    "total_realized_pnl": 0.0,
                    "winning_positions": 0,
                    "recent_unique_markets": set(),
                    "recent_last_trade_ts": 0,
                    "source_flags": {"global_trades"},
                }

            market_key = trade.get("slug") or trade.get("conditionId") or trade.get("asset") or ""
            user_stats[address]["position_count"] += 1
            user_stats[address]["total_bought"] += size
            user_stats[address]["recent_last_trade_ts"] = max(
                user_stats[address]["recent_last_trade_ts"],
                self._as_int(trade.get("timestamp", 0)),
            )
            if market_key:
                user_stats[address]["recent_unique_markets"].add(market_key)

        result = []
        for item in user_stats.values():
            if (
                item["total_bought"] < self.GLOBAL_TRADE_MIN_ADDRESS_VOLUME
                and item["position_count"] < self.GLOBAL_TRADE_MIN_ADDRESS_TRADES
            ):
                continue
            item["recent_unique_market_count"] = len(item["recent_unique_markets"])
            item["recent_unique_markets"] = list(item["recent_unique_markets"])[:20]
            item["layer1_realized_pnl_rate"] = 0.0
            item["layer1_winning_position_rate"] = 0.0
            item["layer1_capital_signal"] = math.log1p(max(item["total_bought"], 0.0))
            item["layer1_activity_signal"] = math.log1p(item["position_count"])
            item["layer1_diversity_signal"] = math.log1p(item["recent_unique_market_count"])
            result.append(item)

        if not result:
            return []

        volume_values = sorted(item["layer1_capital_signal"] for item in result)
        activity_values = sorted(item["layer1_activity_signal"] for item in result)
        diversity_values = sorted(item["layer1_diversity_signal"] for item in result)
        recency_values = sorted(item["recent_last_trade_ts"] for item in result)

        for item in result:
            volume_score = self._percentile_score(item["layer1_capital_signal"], volume_values)
            activity_score = self._percentile_score(item["layer1_activity_signal"], activity_values)
            diversity_score = self._percentile_score(item["layer1_diversity_signal"], diversity_values)
            recency_score = self._percentile_score(item["recent_last_trade_ts"], recency_values)

            item["whale_score"] = round(volume_score, 2)
            item["layer1_pre_score"] = round(
                (0.45 * volume_score)
                + (0.25 * activity_score)
                + (0.20 * diversity_score)
                + (0.10 * recency_score),
                2,
            )
            item["selection_reason"] = "global_trades"

        result.sort(
            key=lambda item: (
                item["layer1_pre_score"],
                item["whale_score"],
                item["position_count"],
                item["total_bought"],
            ),
            reverse=True,
        )
        return result[: self.GLOBAL_TRADE_CANDIDATE_LIMIT]

    def merge_layer1_candidates(self, *candidate_groups: List[Dict]) -> List[Dict]:
        """Merge discovery lanes while preserving the strongest Layer 1 evidence per address."""
        merged: Dict[str, Dict] = {}

        for group in candidate_groups:
            for candidate in group:
                address = candidate.get("address", "").lower()
                if not address:
                    continue

                enriched = dict(candidate)
                enriched["address"] = address
                enriched.setdefault("position_count", 0)
                enriched.setdefault("total_bought", 0.0)
                enriched.setdefault("total_realized_pnl", 0.0)
                enriched.setdefault("winning_positions", 0)
                enriched.setdefault("whale_score", 0.0)
                enriched.setdefault("layer1_pre_score", 0.0)
                enriched.setdefault("selection_reason", "unknown")

                if address not in merged:
                    merged[address] = enriched
                    continue

                current = merged[address]
                current["position_count"] = max(current.get("position_count", 0), enriched.get("position_count", 0))
                current["total_bought"] = max(current.get("total_bought", 0.0), enriched.get("total_bought", 0.0))
                current["whale_score"] = round(max(current.get("whale_score", 0.0), enriched.get("whale_score", 0.0)), 2)
                current["layer1_pre_score"] = round(
                    max(current.get("layer1_pre_score", 0.0), enriched.get("layer1_pre_score", 0.0)),
                    2,
                )

                existing_reasons = set(str(current.get("selection_reason", "unknown")).split("+"))
                new_reasons = set(str(enriched.get("selection_reason", "unknown")).split("+"))
                current["selection_reason"] = "+".join(sorted((existing_reasons | new_reasons) - {""}))

                for key in ("recent_last_trade_ts", "recent_unique_market_count"):
                    if key in enriched:
                        current[key] = max(current.get(key, 0), enriched.get(key, 0))

        result = list(merged.values())
        result.sort(
            key=lambda item: (
                item.get("layer1_pre_score", 0.0),
                item.get("whale_score", 0.0),
                item.get("total_bought", 0.0),
                item.get("position_count", 0),
            ),
            reverse=True,
        )
        return result

    def aggregate_by_user_layer1(self, positions: List[Dict]) -> List[Dict]:
        """Aggregate Layer 1 positions into address-level stats and a pre-score."""
        user_stats: Dict[str, Dict] = {}

        for pos in positions:
            addr = pos.get("user", "").lower()
            if not addr:
                continue

            if addr not in user_stats:
                user_stats[addr] = {
                    "address": addr,
                    "position_count": 0,
                    "total_bought": 0.0,
                    "total_realized_pnl": 0.0,
                    "winning_positions": 0,
                }

            total_bought = self._as_int(pos.get("totalBought", 0)) / 1e6
            realized_pnl = self._as_int(pos.get("realizedPnl", 0)) / 1e6

            position_increment = max(1, self._as_int(pos.get("_positionCount", 1)))
            win_increment = self._as_int(pos.get("_winningPositions", 0)) if "_winningPositions" in pos else (1 if realized_pnl > 0 else 0)

            user_stats[addr]["position_count"] += position_increment
            user_stats[addr]["total_bought"] += total_bought
            user_stats[addr]["total_realized_pnl"] += realized_pnl
            user_stats[addr]["winning_positions"] += min(win_increment, position_increment)

        result = list(user_stats.values())
        if not result:
            return result

        for item in result:
            item["layer1_realized_pnl_rate"] = (
                item["total_realized_pnl"] / item["total_bought"]
                if item["total_bought"] > 0
                else 0.0
            )
            item["layer1_winning_position_rate"] = (
                item["winning_positions"] / item["position_count"]
                if item["position_count"] > 0
                else 0.0
            )
            item["layer1_capital_signal"] = math.log1p(max(item["total_bought"], 0.0))
            item["layer1_activity_signal"] = math.log1p(item["position_count"])

        capital_values = sorted(item["layer1_capital_signal"] for item in result)
        pnl_rate_values = sorted(item["layer1_realized_pnl_rate"] for item in result)
        win_rate_values = sorted(item["layer1_winning_position_rate"] for item in result)
        activity_values = sorted(item["layer1_activity_signal"] for item in result)

        for item in result:
            whale_score = self._percentile_score(item["layer1_capital_signal"], capital_values)
            pnl_score = self._percentile_score(item["layer1_realized_pnl_rate"], pnl_rate_values)
            win_score = self._percentile_score(item["layer1_winning_position_rate"], win_rate_values)
            activity_score = self._percentile_score(item["layer1_activity_signal"], activity_values)

            item["whale_score"] = round(whale_score, 2)
            item["layer1_pre_score"] = round(
                (0.35 * whale_score)
                + (0.25 * pnl_score)
                + (0.20 * win_score)
                + (0.20 * activity_score),
                2,
            )

        result.sort(
            key=lambda item: (
                item["layer1_pre_score"],
                item["whale_score"],
                item["total_bought"],
            ),
            reverse=True,
        )
        return result

    def _probe_recent_activity_candidate(
        self,
        candidate: Dict,
        start_ts: int,
        end_ts: int,
    ) -> Dict:
        enriched = dict(candidate)
        page, status = self._get_json_with_status(
            self.ACTIVITY_URL,
            params={
                "user": candidate["address"].lower(),
                "type": "TRADE",
                "start": start_ts,
                "end": end_ts,
                "limit": self.LAYER1_RECENT_PROBE_LIMIT,
                "offset": 0,
                "sortBy": "TIMESTAMP",
                "sortDirection": "DESC",
            },
            retries=1,
        )
        enriched["recent_trade_probe"] = bool(status is None and isinstance(page, list) and page)
        enriched["recent_trade_probe_error"] = status is not None
        if enriched["recent_trade_probe"]:
            enriched["selection_reason"] = f"{enriched['selection_reason']}+recent"
        return enriched

    def _filter_recent_layer2_candidates(self, candidates: List[Dict]) -> List[Dict]:
        if not candidates:
            return []

        probe_limit = min(len(candidates), self.LAYER1_RECENT_PROBE_CANDIDATE_LIMIT)
        probe_candidates = candidates[:probe_limit]
        start_ts, end_ts = self._lookback_window()
        recent_candidates: List[Dict] = []
        max_workers = min(self.LAYER1_RECENT_PROBE_WORKERS, max(1, len(probe_candidates)))

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {
                executor.submit(self._probe_recent_activity_candidate, candidate, start_ts, end_ts): candidate
                for candidate in probe_candidates
            }
            for future in as_completed(futures):
                candidate = futures[future]
                try:
                    recent_candidates.append(future.result())
                except Exception as exc:
                    failed = dict(candidate)
                    failed["recent_trade_probe"] = False
                    failed["recent_trade_probe_error"] = True
                    failed["recent_trade_probe_error_text"] = str(exc)
                    recent_candidates.append(failed)

        recent_candidates.sort(
            key=lambda item: (
                item.get("recent_trade_probe", False),
                item.get("layer1_final_score", item.get("layer1_pre_score", 0.0)),
                item.get("layer1_pre_score", 0.0),
                item.get("total_bought", 0.0),
            ),
            reverse=True,
        )

        active = [item for item in recent_candidates if item.get("recent_trade_probe")]
        error_count = sum(1 for item in recent_candidates if item.get("recent_trade_probe_error"))
        min_active = min(self.LAYER1_MIN_RECENT_ACTIVE, max(5, probe_limit // 4))

        if error_count >= max(5, probe_limit // 2):
            print(
                "Recent-activity probe unreliable "
                f"({error_count}/{probe_limit} failed); keeping original Layer 1 ordering"
            )
            return candidates

        if len(active) < min_active:
            print(
                "Recent-activity probe kept too few candidates "
                f"({len(active)}/{probe_limit}, min {min_active}); keeping original Layer 1 ordering"
            )
            return candidates

        print(f"Selected {len(active)}/{probe_limit} Layer 2 candidates with recent 90-day trade activity")
        active_addresses = {item["address"] for item in active}
        return active + [item for item in candidates if item["address"] not in active_addresses]

    def select_layer2_candidates(self, layer1_candidates: List[Dict], top_n: int = 200) -> List[Dict]:
        """Select Layer 2 inputs using both whale and skill lanes, then keep recent-active addresses."""
        if not layer1_candidates:
            return []

        if len(layer1_candidates) <= top_n:
            combined = []
            for candidate in layer1_candidates:
                enriched = dict(candidate)
                enriched["selection_reason"] = "all_candidates"
                enriched["layer1_final_score"] = candidate["layer1_pre_score"]
                combined.append(enriched)
            combined.sort(
                key=lambda item: (
                    item["layer1_final_score"],
                    item["layer1_pre_score"],
                    item["total_bought"],
                ),
                reverse=True,
            )
            return self._filter_recent_layer2_candidates(combined)[:top_n]

        whale_pool_size = min(len(layer1_candidates), max(top_n // 2, 80))
        skill_pool_size = min(len(layer1_candidates), max(top_n // 2, 80))

        whale_lane = sorted(layer1_candidates, key=lambda item: item["total_bought"], reverse=True)
        skill_lane = sorted(layer1_candidates, key=lambda item: item["layer1_pre_score"], reverse=True)

        selected_by_address: Dict[str, Dict] = {}

        for candidate in whale_lane[:whale_pool_size]:
            enriched = dict(candidate)
            enriched["selection_reason"] = "whale_lane"
            selected_by_address[enriched["address"]] = enriched

        for candidate in skill_lane[:skill_pool_size]:
            enriched = dict(candidate)
            if enriched["address"] in selected_by_address:
                selected_by_address[enriched["address"]]["selection_reason"] = "whale+skill"
            else:
                enriched["selection_reason"] = "skill_lane"
                selected_by_address[enriched["address"]] = enriched

        combined = list(selected_by_address.values())
        for candidate in combined:
            candidate["layer1_final_score"] = round(
                (0.60 * candidate["layer1_pre_score"]) + (0.40 * candidate["whale_score"]),
                2,
            )

        combined.sort(
            key=lambda item: (
                item["layer1_final_score"],
                item["layer1_pre_score"],
                item["total_bought"],
            ),
            reverse=True,
        )

        if len(combined) < top_n:
            seen = {candidate["address"] for candidate in combined}
            for candidate in layer1_candidates:
                if candidate["address"] in seen:
                    continue
                enriched = dict(candidate)
                enriched["selection_reason"] = "fill"
                enriched["layer1_final_score"] = round(
                    (0.60 * candidate["layer1_pre_score"]) + (0.40 * candidate["whale_score"]),
                    2,
                )
                combined.append(enriched)
                seen.add(enriched["address"])
                if len(combined) >= top_n:
                    break

        return self._filter_recent_layer2_candidates(combined)[:top_n]

    def fetch_recent_trade_activity(self, user_address: str) -> Tuple[List[Dict], Dict]:
        """Fetch 90-day trade activity using time slices instead of huge offsets."""
        start_ts, end_ts = self._lookback_window()
        slices = self._time_slices(start_ts, end_ts)
        activities: List[Dict] = []
        seen_trade_ids = set()

        total_slices = len(slices)
        completed_slices = 0
        truncated_slices = 0
        api_error_slices = 0

        for slice_start, slice_end in slices:
            slice_complete = True

            for offset in range(0, self.MAX_ACTIVITY_OFFSET_PER_SLICE + 1, self.ACTIVITY_PAGE_SIZE):
                page, status = self._get_json_with_status(
                    self.ACTIVITY_URL,
                    params={
                        "user": user_address.lower(),
                        "type": "TRADE",
                        "start": slice_start,
                        "end": slice_end,
                        "limit": self.ACTIVITY_PAGE_SIZE,
                        "offset": offset,
                        "sortBy": "TIMESTAMP",
                        "sortDirection": "DESC",
                    },
                )

                if status == "client_error":
                    slice_complete = False
                    truncated_slices += 1
                    break

                if status == "error":
                    slice_complete = False
                    api_error_slices += 1
                    break

                if not isinstance(page, list) or not page:
                    break

                for trade in page:
                    trade_id = trade.get("id") or (
                        f"{trade.get('transactionHash')}:{trade.get('timestamp')}:{trade.get('asset')}"
                    )
                    if trade_id in seen_trade_ids:
                        continue
                    seen_trade_ids.add(trade_id)
                    activities.append(trade)

                if len(page) < self.ACTIVITY_PAGE_SIZE:
                    break

            if slice_complete:
                completed_slices += 1

        activities.sort(key=lambda item: self._as_int(item.get("timestamp")), reverse=True)
        stored_count = self.cache.store_activity(user_address, activities[:1000])
        cached_activities = self.cache.get_activity(user_address, start_ts, end_ts)
        cache_used = False
        if cached_activities:
            merged_activities = self._merge_records(activities, cached_activities)
            cache_used = len(merged_activities) > len(activities) or api_error_slices > 0 or truncated_slices > 0
            if len(merged_activities) > len(activities):
                print(
                    f"  Cache added {len(merged_activities) - len(activities)} activity records "
                    f"for {user_address[:12]}..."
                )
            activities = merged_activities

        slice_coverage = round(completed_slices / total_slices, 3) if total_slices else 1.0
        if cache_used:
            slice_coverage = max(slice_coverage, 0.75)

        metadata = {
            "total_slices": total_slices,
            "completed_slices": completed_slices,
            "truncated_slices": truncated_slices,
            "api_error_slices": api_error_slices,
            "cache_records": len(cached_activities),
            "cache_used": cache_used,
            "stored_records": stored_count,
            "slice_coverage": slice_coverage,
            "activity_complete": truncated_slices == 0 and api_error_slices == 0,
        }
        return activities, metadata

    def fetch_activity_window(
        self,
        user_address: str,
        start_ts: int,
        end_ts: int,
        limit: int = 40,
    ) -> List[Dict]:
        """Fetch recent trade activity for a narrower window."""
        page_size = min(self.ACTIVITY_PAGE_SIZE, max(10, limit))
        max_offset = max(page_size * 3, limit)
        actions: List[Dict] = []
        seen_ids = set()

        had_error = False

        for offset in range(0, max_offset + 1, page_size):
            page, status = self._get_json_with_status(
                self.ACTIVITY_URL,
                params={
                    "user": user_address.lower(),
                    "type": "TRADE",
                    "start": start_ts,
                    "end": end_ts,
                    "limit": page_size,
                    "offset": offset,
                    "sortBy": "TIMESTAMP",
                    "sortDirection": "DESC",
                },
            )

            if status in {"client_error", "error"}:
                had_error = True
                break

            if not isinstance(page, list) or not page:
                break

            for action in page:
                action_id = action.get("id") or (
                    f"{action.get('transactionHash')}:{action.get('timestamp')}:{action.get('asset')}"
                )
                if action_id in seen_ids:
                    continue
                seen_ids.add(action_id)
                actions.append(action)
                if len(actions) >= limit:
                    return actions

            if len(page) < page_size:
                break

        self.cache.store_activity(user_address, actions)
        onchain_actions: List[Dict] = []
        if os.getenv("POLYMARKET_USE_ONCHAIN_IN_FILTERS", "1").lower() not in {"0", "false", "no"}:
            onchain_actions = self.cache.get_onchain_actions(
                start_ts,
                end_ts=end_ts,
                address=user_address,
                limit=max(limit * 3, 30),
                include_taker=os.getenv("POLYMARKET_ONCHAIN_INCLUDE_TAKER", "1").lower() not in {"0", "false", "no"},
            )
            if onchain_actions:
                actions = self._merge_records(actions, onchain_actions)

        if had_error or len(actions) < limit:
            cached_actions = self.cache.get_activity(user_address, start_ts, end_ts, limit=limit)
            if cached_actions:
                merged_actions = self._merge_records(actions, cached_actions)
                if len(merged_actions) > len(actions):
                    print(f"  Cache filled recent window for {user_address[:12]}...")
                actions = merged_actions

        actions.sort(key=lambda item: self._as_int(item.get("timestamp", 0)), reverse=True)
        return actions[:limit]

    def fetch_recent_closed_positions(self, user_address: str) -> List[Dict]:
        """Fetch 90-day closed positions for realized performance metrics."""
        start_ts, _ = self._lookback_window()
        positions: List[Dict] = []
        seen_position_ids = set()
        had_error = False

        for offset in range(
            0,
            self.MAX_CLOSED_POSITIONS_OFFSET + 1,
            self.CLOSED_POSITIONS_PAGE_SIZE,
        ):
            page, status = self._get_json_with_status(
                self.CLOSED_POSITIONS_URL,
                params={
                    "user": user_address.lower(),
                    "limit": self.CLOSED_POSITIONS_PAGE_SIZE,
                    "offset": offset,
                    "sortBy": "TIMESTAMP",
                    "sortDirection": "DESC",
                },
            )

            if status in {"client_error", "error"}:
                had_error = True
                break

            if not isinstance(page, list) or not page:
                break

            stop_paging = False
            for item in page:
                ts = self._as_int(item.get("timestamp"))
                if ts and ts >= start_ts:
                    unique_id = (
                        item.get("asset")
                        or item.get("conditionId")
                        or item.get("slug")
                        or f"{item.get('title')}:{ts}"
                    )
                    if unique_id in seen_position_ids:
                        continue
                    seen_position_ids.add(unique_id)
                    positions.append(item)
                else:
                    stop_paging = True

            if stop_paging or len(page) < self.CLOSED_POSITIONS_PAGE_SIZE:
                break

        positions.sort(key=lambda item: self._as_int(item.get("timestamp", 0)), reverse=True)
        stored_count = self.cache.store_closed_positions(user_address, positions[:1500])
        cached_positions = self.cache.get_closed_positions(user_address, start_ts)
        if cached_positions:
            merged_positions = self._merge_records(positions, cached_positions)
            if had_error or len(merged_positions) > len(positions):
                print(
                    f"  Cache added {len(merged_positions) - len(positions)} closed positions "
                    f"for {user_address[:12]}..."
                )
            positions = merged_positions
        elif had_error:
            print(f"  No closed-position cache available for {user_address[:12]}...")

        if stored_count:
            pass
        return positions

    def analyze_user_detail(self, user_address: str, layer1_data: Dict) -> Dict:
        """Build a 90-day realized-performance profile for one user."""
        trades, activity_meta = self.fetch_recent_trade_activity(user_address)
        closed_positions = self.fetch_recent_closed_positions(user_address)

        eligible_trade_amounts: List[float] = []
        recent_market_activity: Dict[str, Dict] = {}
        last_activity_ts = 0
        recent_trade_count_7d = 0
        recent_trade_count_30d = 0
        now_ts = int(datetime.now(timezone.utc).timestamp())

        for trade in trades:
            trade_ts = self._as_int(trade.get("timestamp"))
            if trade_ts > last_activity_ts:
                last_activity_ts = trade_ts

            usdc_size = self._as_float(trade.get("usdcSize"))
            if usdc_size <= 0:
                usdc_size = self._as_float(trade.get("size")) * self._as_float(trade.get("price"))
            if usdc_size >= self.MIN_TRADE_USD:
                eligible_trade_amounts.append(usdc_size)

            if trade_ts >= now_ts - (7 * 24 * 3600):
                recent_trade_count_7d += 1
            if trade_ts >= now_ts - (30 * 24 * 3600):
                recent_trade_count_30d += 1

            market_key = (
                trade.get("slug")
                or trade.get("conditionId")
                or trade.get("title")
                or trade.get("asset")
                or "unknown-market"
            )
            if market_key not in recent_market_activity:
                recent_market_activity[market_key] = {
                    "title": trade.get("title") or trade.get("slug") or market_key,
                    "trade_count": 0,
                    "buy_count": 0,
                    "sell_count": 0,
                    "volume": 0.0,
                    "last_ts": 0,
                }
            recent_market_activity[market_key]["trade_count"] += 1
            recent_market_activity[market_key]["volume"] += usdc_size
            recent_market_activity[market_key]["last_ts"] = max(
                recent_market_activity[market_key]["last_ts"],
                trade_ts,
            )
            side = (trade.get("side") or "").upper()
            if side == "BUY":
                recent_market_activity[market_key]["buy_count"] += 1
            elif side == "SELL":
                recent_market_activity[market_key]["sell_count"] += 1

        qualified_positions = []
        monthly_pnl: Dict[str, float] = {}
        closed_pnls: List[float] = []
        total_invested = 0.0
        total_returned = 0.0
        market_exposure: Dict[str, float] = {}
        market_labels: Dict[str, str] = {}

        for position in closed_positions:
            total_bought = self._as_float(position.get("totalBought"))
            realized_pnl = self._as_float(position.get("realizedPnl"))
            timestamp = self._as_int(position.get("timestamp"))

            if total_bought < self.MIN_TRADE_USD:
                continue

            qualified_positions.append(position)
            closed_pnls.append(realized_pnl)
            total_invested += total_bought
            total_returned += total_bought + realized_pnl

            if timestamp:
                month_key = datetime.fromtimestamp(timestamp, tz=timezone.utc).strftime("%Y-%m")
                monthly_pnl[month_key] = monthly_pnl.get(month_key, 0.0) + realized_pnl

            market_key = (
                position.get("slug")
                or position.get("conditionId")
                or position.get("asset")
                or position.get("title")
                or "unknown-market"
            )
            market_exposure[market_key] = market_exposure.get(market_key, 0.0) + total_bought
            market_labels[market_key] = position.get("title") or position.get("slug") or market_key

        min_trade_size = min(eligible_trade_amounts) if eligible_trade_amounts else 0.0
        total_trades = max(len(eligible_trade_amounts), len(qualified_positions))
        winning_trades = sum(1 for pnl in closed_pnls if pnl > 0)
        active_months = len(monthly_pnl)
        unique_markets = len(market_exposure)
        largest_market_share = (
            max(market_exposure.values()) / total_invested
            if total_invested > 0 and market_exposure
            else 1.0
        )
        top_markets = [
            market_labels[key]
            for key, _ in sorted(market_exposure.items(), key=lambda item: item[1], reverse=True)[:3]
        ]
        recent_markets = [
            item["title"]
            for _, item in sorted(
                recent_market_activity.items(),
                key=lambda pair: (pair[1]["trade_count"], pair[1]["volume"], pair[1]["last_ts"]),
                reverse=True,
            )[:5]
        ]

        closed_positions_signal = 1.0 if qualified_positions else (0.25 if trades else 0.0)
        data_completeness = round(
            self._clamp(
                (0.65 * activity_meta["slice_coverage"]) + (0.35 * closed_positions_signal),
                0.0,
                1.0,
            ),
            3,
        )

        if not trades and not closed_positions:
            return {
                "address": user_address,
                "total_trades": 0,
                "winning_trades": 0,
                "settled_trades": 0,
                "min_trade_size": 0.0,
                "total_invested": 0.0,
                "total_returned": 0.0,
                "monthly_pnl": {},
                "closed_pnls": [],
                "active_months": 0,
                "unique_markets": 0,
                "largest_market_share": 1.0,
                "top_markets": [],
                "recent_markets": [],
                "last_activity_ts": 0,
                "recent_trade_count_7d": 0,
                "recent_trade_count_30d": 0,
                "data_completeness": 0.0,
                "activity_complete": False,
                "has_detail": False,
                "data_source": "PNL",
                "layer1_total_bought": layer1_data["total_bought"],
                "layer1_pre_score": layer1_data.get("layer1_pre_score", 0.0),
                "selection_reason": layer1_data.get("selection_reason", "unknown"),
            }

        return {
            "address": user_address,
            "total_trades": total_trades,
            "winning_trades": winning_trades,
            "settled_trades": len(qualified_positions),
            "min_trade_size": round(min_trade_size, 2),
            "total_invested": round(total_invested, 2),
            "total_returned": round(total_returned, 2),
            "monthly_pnl": monthly_pnl,
            "closed_pnls": closed_pnls,
            "active_months": active_months,
            "unique_markets": unique_markets,
            "largest_market_share": round(largest_market_share, 4),
            "top_markets": top_markets,
            "recent_markets": recent_markets,
            "last_activity_ts": last_activity_ts,
            "recent_trade_count_7d": recent_trade_count_7d,
            "recent_trade_count_30d": recent_trade_count_30d,
            "data_completeness": data_completeness,
            "activity_complete": activity_meta["activity_complete"],
            "has_detail": True,
            "data_source": "Activity+ClosedPositions",
            "layer1_total_bought": layer1_data["total_bought"],
            "layer1_pre_score": layer1_data.get("layer1_pre_score", 0.0),
            "selection_reason": layer1_data.get("selection_reason", "unknown"),
        }

    def fetch_detailed_analysis(self, top_candidates: List[Dict], top_n: int = 100) -> List[Dict]:
        """Layer 2 deep analysis with bounded parallelism."""
        target_candidates = top_candidates[:top_n]
        detailed_results: List[Dict] = []

        print(
            f"\nLayer 2: Analyzing top {len(target_candidates)} candidates "
            f"over the last {self.lookback_days} days..."
        )

        index_by_address = {
            candidate["address"]: idx
            for idx, candidate in enumerate(target_candidates)
        }
        max_workers = min(self.DETAIL_MAX_WORKERS, max(1, len(target_candidates)))

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {
                executor.submit(self.analyze_user_detail, candidate["address"], candidate): candidate["address"]
                for candidate in target_candidates
            }

            for i, future in enumerate(as_completed(futures), 1):
                address = futures[future]
                try:
                    detailed_results.append(future.result())
                except Exception as exc:
                    print(f"  Detail analysis failed for {address[:12]}...: {exc}")
                    detailed_results.append(
                        {
                            "address": address,
                            "total_trades": 0,
                            "winning_trades": 0,
                            "settled_trades": 0,
                            "min_trade_size": 0.0,
                            "total_invested": 0.0,
                            "total_returned": 0.0,
                            "monthly_pnl": {},
                            "closed_pnls": [],
                            "active_months": 0,
                            "unique_markets": 0,
                            "largest_market_share": 1.0,
                            "top_markets": [],
                            "data_completeness": 0.0,
                            "activity_complete": False,
                            "has_detail": False,
                            "data_source": "PNL",
                            "layer1_total_bought": 0.0,
                            "layer1_pre_score": 0.0,
                            "selection_reason": "error",
                        }
                    )

                if i % 10 == 0 or i == len(target_candidates):
                    print(f"  Analyzed {i}/{len(target_candidates)} addresses")

        detailed_results.sort(key=lambda item: index_by_address[item["address"]])
        return detailed_results


class MockFetcher(PolymarketFetcher):
    """Mock fetcher for local pipeline testing."""

    def fetch_top_positions(self, limit: int = 1000) -> List[Dict]:
        import random

        positions = []

        for addr_idx in range(220):
            addr = "0x" + "".join(random.choice("0123456789abcdef") for _ in range(40))

            if addr_idx < 40:
                num_positions = random.randint(25, 45)
                base_bought = random.randint(100000000, 3000000000)
                win_rate = random.uniform(0.55, 0.82)
            elif addr_idx < 90:
                num_positions = random.randint(12, 30)
                base_bought = random.randint(30000000, 500000000)
                win_rate = random.uniform(0.45, 0.70)
            else:
                num_positions = random.randint(5, 18)
                base_bought = random.randint(5000000, 90000000)
                win_rate = random.uniform(0.25, 0.58)

            for pos_idx in range(num_positions):
                is_win = random.random() < win_rate
                realized_pnl = (
                    random.randint(1000000, 12000000)
                    if is_win
                    else random.randint(-6000000, -100000)
                )

                positions.append(
                    {
                        "id": f"{addr}_{pos_idx}",
                        "user": addr,
                        "tokenId": str(random.randint(1000000000, 9999999999)),
                        "amount": str(random.randint(0, 10000000)),
                        "avgPrice": str(random.randint(300000, 700000)),
                        "realizedPnl": str(realized_pnl),
                        "totalBought": str(base_bought),
                    }
                )

        return positions[:limit]

    def analyze_user_detail(self, user_address: str, layer1_data: Dict) -> Dict:
        import random

        total_trades = max(40, layer1_data["position_count"] + random.randint(15, 90))
        settled_trades = max(20, int(total_trades * random.uniform(0.45, 0.95)))
        winning_trades = min(settled_trades, int(settled_trades * random.uniform(0.35, 0.78)))

        total_invested = round(layer1_data["total_bought"] * random.uniform(0.25, 1.20), 2)
        total_pnl = round(total_invested * random.uniform(-0.20, 0.55), 2)
        total_returned = round(total_invested + total_pnl, 2)

        month_count = random.randint(2, 6)
        monthly_pnl = {}
        for idx in range(month_count):
            month = datetime(2025 + (idx // 12), ((idx % 12) + 1), 1).strftime("%Y-%m")
            monthly_pnl[month] = round(random.uniform(-0.08, 0.18) * max(total_invested, 1000) / month_count, 2)

        closed_pnls = []
        for idx in range(settled_trades):
            if idx < winning_trades:
                closed_pnls.append(round(random.uniform(8, 220), 2))
            else:
                closed_pnls.append(round(-random.uniform(5, 140), 2))

        top_markets = [f"Mock market {i}" for i in range(1, 4)]

        return {
            "address": user_address,
            "total_trades": total_trades,
            "winning_trades": winning_trades,
            "settled_trades": settled_trades,
            "min_trade_size": round(random.uniform(10, 80), 2),
            "total_invested": total_invested,
            "total_returned": total_returned,
            "monthly_pnl": monthly_pnl,
            "closed_pnls": closed_pnls,
            "active_months": len(monthly_pnl),
            "unique_markets": random.randint(3, 18),
            "largest_market_share": round(random.uniform(0.08, 0.65), 4),
            "top_markets": top_markets,
            "recent_markets": top_markets[:],
            "last_activity_ts": int(datetime.now(timezone.utc).timestamp()) - random.randint(0, 5 * 24 * 3600),
            "recent_trade_count_7d": random.randint(0, 35),
            "recent_trade_count_30d": random.randint(10, 120),
            "data_completeness": round(random.uniform(0.72, 1.0), 3),
            "activity_complete": random.random() > 0.2,
            "has_detail": True,
            "data_source": "Mock",
            "layer1_total_bought": layer1_data["total_bought"],
            "layer1_pre_score": layer1_data.get("layer1_pre_score", 0.0),
            "selection_reason": layer1_data.get("selection_reason", "mock"),
        }

    def fetch_activity_window(
        self,
        user_address: str,
        start_ts: int,
        end_ts: int,
        limit: int = 40,
    ) -> List[Dict]:
        import random

        del start_ts, end_ts

        outcomes = ["Yes", "No"]
        sides = ["BUY", "BUY", "BUY", "SELL"]
        market_pool = [
            "Will BTC break 120k before year end?",
            "Will Fed cut rates by September?",
            "Will Trump nominate Judy Shelton as the next Fed chair?",
            "Will OpenAI ship GPT-6 this year?",
            "Will the S&P 500 finish the month green?",
        ]

        now_ts = int(datetime.now(timezone.utc).timestamp())
        actions = []
        for idx in range(random.randint(max(3, limit // 3), limit)):
            price = round(random.uniform(0.18, 0.82), 3)
            usdc_size = round(random.uniform(25, 2000), 2)
            market = random.choice(market_pool)
            actions.append(
                {
                    "id": f"{user_address}-{idx}",
                    "timestamp": now_ts - random.randint(0, 48 * 3600),
                    "transactionHash": f"0xmock{idx:06d}",
                    "title": market,
                    "slug": market.lower().replace(" ", "-").replace("?", ""),
                    "side": random.choice(sides),
                    "outcome": random.choice(outcomes),
                    "price": price,
                    "size": round(usdc_size / max(price, 0.1), 4),
                    "usdcSize": usdc_size,
                    "asset": f"asset-{idx}",
                }
            )

        actions.sort(key=lambda item: item["timestamp"], reverse=True)
        return actions[:limit]
