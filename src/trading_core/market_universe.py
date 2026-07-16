"""Complete active-market discovery through the official Gamma events endpoint."""

from __future__ import annotations

from datetime import timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import tempfile
import time
from typing import Any, Mapping

import requests

from .contracts import CanonicalEvent, stable_id, utc_now
from .event_store import EventStore
from .market_lifecycle import MarketLifecycleStore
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


def _tag_labels(value: Any) -> tuple[str, ...]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            value = [value]
    if not isinstance(value, (list, tuple)):
        return ()
    labels = []
    for item in value:
        if isinstance(item, Mapping):
            label = item.get("slug") or item.get("label") or item.get("name") or item.get("id")
        else:
            label = item
        if label is not None and str(label).strip():
            labels.append(str(label).strip())
    return tuple(dict.fromkeys(labels))


class ActiveMarketUniverse:
    def __init__(self, events: EventStore, session: requests.Session | None = None, timeout: float = 60):
        self.events = events
        self.session = session or requests.Session()
        self.timeout = timeout

    def _get_with_retry(self, url: str, params: dict, *, max_retries: int = 3) -> requests.Response:
        last_exc: Exception | None = None
        for attempt in range(max_retries):
            try:
                response = self.session.get(url, params=params, timeout=self.timeout)
                response.raise_for_status()
                return response
            except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as exc:
                last_exc = exc
                if attempt < max_retries - 1:
                    wait = 2.0 * (2 ** attempt)
                    time.sleep(wait)
                    continue
                raise
            except requests.exceptions.HTTPError as exc:
                status = exc.response.status_code if exc.response is not None else 0
                if 500 <= status < 600 and attempt < max_retries - 1:
                    last_exc = exc
                    wait = 2.0 * (2 ** attempt)
                    time.sleep(wait)
                    continue
                raise
        raise last_exc if last_exc else RuntimeError("retry loop exhausted")

    def refresh(
        self,
        output_path: str | Path,
        *,
        page_size: int = 500,
        event_liquidity_min: float = 100_000.0,
        market_liquidity_min: float = 10_000.0,
        horizon_days: int = 7,
        candidate_market_limit: int | None = None,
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
            response = self._get_with_retry(
                f"{GAMMA_API}/events/keyset",
                params=params,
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
        market_catalog: list[dict[str, Any]] = []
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
                market_id = str(
                    market.get("conditionId") or market.get("condition_id") or market.get("id") or ""
                )
                market_catalog.append({
                    "market_id": market_id,
                    "event_id": str(event.get("id") or ""),
                    "event_slug": str(event.get("slug") or ""),
                    "category": str(event.get("category") or ""),
                    "tags": list(_tag_labels(event.get("tags"))),
                    "series_slug": str(event.get("seriesSlug") or ""),
                    "question": str(market.get("question") or event.get("title") or ""),
                    "token_ids": list(market_tokens),
                    "outcomes": list(_tokens(market.get("outcomes"))),
                    "liquidity_usdc": liquidity,
                    "end_date": str(market.get("endDate") or event.get("endDate") or ""),
                    "game_start_time": str(market.get("gameStartTime") or ""),
                    "sports_market_type": str(market.get("sportsMarketType") or ""),
                    "accepting_orders": bool(market.get("acceptingOrders")),
                    "closed": bool(market.get("closed")),
                    "enable_order_book": bool(market.get("enableOrderBook")),
                    "fees_enabled": bool(market.get("feesEnabled")),
                    "fee_schedule": market.get("feeSchedule") or {},
                    "neg_risk": bool(market.get("negRisk")),
                    "min_incentive_size": float(market.get("rewardsMinSize") or market.get("minIncentiveSize") or 0),
                    "max_incentive_spread": float(market.get("rewardsMaxSpread") or market.get("maxIncentiveSpread") or 0),
                    "reward_pool_usdc": float(market.get("rewardsDailyRate") or market.get("rewardPool") or 0),
                    "volume_24h_usdc": float(
                        market.get("volume24hr") or market.get("volume24h") or market.get("volume1d") or 0
                    ),
                })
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
                        market_id=market_id,
                        token_id=market_tokens[0] if len(market_tokens) == 1 else "",
                        normalizer_version="gamma-active-v1",
                        quality="complete",
                        payload={"event": event_metadata, "market": market_metadata},
                    )
                )
        inserted = sum(result.inserted for result in self.events.append_many(canonical))
        MarketLifecycleStore(self.events.db).register_active_markets(
            market_catalog,
            observed_at=observed_at,
        )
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
        output_path = Path(output_path)
        candidate_market_limit = max(
            1,
            int(candidate_market_limit or os.getenv("POLYMARKET_CORE_MAKER_CANDIDATE_MARKETS", "40")),
        )
        ranked_markets = self._rank_markets(market_catalog)
        conn = self.events.db.connect()
        try:
            protected_tokens = {
                str(row[0])
                for row in conn.execute(
                    """SELECT token_id FROM maker_inventory WHERE ABS(shares)>1e-9
                       UNION
                       SELECT token_id FROM maker_order
                        WHERE status IN ('PENDING','RESTING','PARTIAL','CANCEL_PENDING','ACK_UNKNOWN')"""
                )
                if row[0]
            }
        finally:
            conn.close()
        selected_markets: list[dict[str, Any]] = []
        for row in ranked_markets:
            market_tokens = set(_tokens(row.get("token_ids")))
            if protected_tokens.intersection(market_tokens):
                selected_markets.append(row)
        selected_ids = {str(row.get("market_id") or "") for row in selected_markets}
        remaining = [
            row for row in ranked_markets
            if str(row.get("market_id") or "") not in selected_ids
        ]
        capacity = max(0, candidate_market_limit - len(selected_markets))
        try:
            exploration_fraction = float(os.getenv(
                "POLYMARKET_CORE_MAKER_EXPLORATION_FRACTION", "0.25"
            ))
        except ValueError:
            exploration_fraction = 0.25
        exploration_fraction = max(0.0, min(0.5, exploration_fraction))
        exploration_slots = 0
        if capacity > 0 and exploration_fraction > 0 and len(remaining) > capacity:
            exploration_slots = max(1, int(round(capacity * exploration_fraction)))
        exploitation_slots = max(0, capacity - exploration_slots)
        exploitation = remaining[:exploitation_slots]
        selected_markets.extend(exploitation)
        selected_ids.update(str(row.get("market_id") or "") for row in exploitation)
        exploration_pool = [
            row for row in remaining[exploitation_slots:]
            if str(row.get("market_id") or "") not in selected_ids
        ]
        rotation_bucket = int(observed_at.timestamp()) // (6 * 3600)
        exploration_pool.sort(key=lambda row: sha256(
            f"{rotation_bucket}:{row.get('market_id') or ''}".encode("utf-8")
        ).hexdigest())
        exploration = exploration_pool[:exploration_slots]
        selected_markets.extend(exploration)
        if len(selected_markets) < candidate_market_limit:
            selected_ids.update(str(row.get("market_id") or "") for row in selected_markets)
            for row in remaining:
                market_id = str(row.get("market_id") or "")
                if market_id in selected_ids:
                    continue
                selected_markets.append(row)
                selected_ids.add(market_id)
                if len(selected_markets) >= candidate_market_limit:
                    break
        execution_tokens = set(protected_tokens)
        for row in selected_markets:
            execution_tokens.update(_tokens(row.get("token_ids")))
        discovery_path = Path(os.getenv(
            "POLYMARKET_CORE_DISCOVERY_TOKEN_FILE",
            str(output_path.with_name("active-token-ids-all.txt")),
        ))
        self._write_tokens(discovery_path, sorted(token_ids))
        self._write_tokens(output_path, sorted(execution_tokens))
        catalog_path = Path(
            os.getenv(
                "POLYMARKET_CORE_MARKET_CATALOG",
                str(Path(output_path).with_name("active-markets.json")),
            )
        )
        self._write_catalog(catalog_path, ranked_markets, observed_at)
        return {
            "event_count": len(all_events),
            "token_count": len(token_ids),
            "execution_token_count": len(execution_tokens),
            "candidate_market_count": len(selected_markets),
            "exploration_market_count": len(exploration),
            "exploration_fraction": exploration_fraction,
            "rotation_bucket_hours": 6,
            "events_inserted": inserted,
            "page_count": page_count,
            "event_liquidity_min": event_liquidity_min,
            "market_liquidity_min": market_liquidity_min,
            "horizon_days": horizon_days,
            "output_path": str(output_path),
            "discovery_output_path": str(discovery_path),
            "catalog_path": str(catalog_path),
            "market_count": len(market_catalog),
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

    @staticmethod
    def _rank_markets(markets: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return sorted(
            markets,
            key=lambda row: (
                -float(row.get("reward_pool_usdc") or 0),
                -float(row.get("volume_24h_usdc") or 0),
                -float(row.get("liquidity_usdc") or 0),
                str(row.get("market_id") or ""),
            ),
        )

    @staticmethod
    def _write_catalog(path: Path, markets: list[dict[str, Any]], observed_at) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "schema_version": 1,
            "generated_at": observed_at.isoformat(),
            "markets": markets,
        }
        fd, temporary = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
                json.dump(payload, handle, ensure_ascii=False, separators=(",", ":"))
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, path)
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)
