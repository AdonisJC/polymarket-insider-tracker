"""Backfill terminal CLOB market facts missed by the WebSocket stream."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import json
import math
import time
from typing import Any, Callable, Mapping

import requests

from .contracts import CanonicalEvent, ExecutionMode, stable_id, utc_now
from .database import TradingCoreDB
from .event_store import EventStore
from .maker_store import MakerStore
from .market_lifecycle import MarketLifecycleStore
from .polymarket_api import PolymarketCLOBAPI


SOURCE = "clob_market_rest"
NORMALIZER_VERSION = "clob-market-rest-resolution-v1"


class ResolutionReconciliationError(RuntimeError):
    """The official response cannot prove one unambiguous terminal payout."""


@dataclass(frozen=True, slots=True)
class ResolutionReconciliationReport:
    candidate_tokens: int
    conditions_checked: int
    pending_conditions: int
    inserted_events: int
    duplicate_events: int
    discovered_tokens: int
    deferred_conditions: int
    errors: tuple[dict[str, str], ...]

    @property
    def healthy(self) -> bool:
        return not self.errors

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


class ClosedMarketResolutionReconciler:
    """Recover missed one-shot resolution events from the official REST state.

    Candidate scope is deliberately inventory-driven.  Active-universe polling
    may drop a market as soon as it closes, while an outstanding Maker position
    still needs its terminal value.  This service therefore starts from all
    non-zero Shadow and Live Maker inventory lacking a durable payout.
    """

    def __init__(
        self,
        db: TradingCoreDB,
        events: EventStore | None = None,
        api: PolymarketCLOBAPI | None = None,
        *,
        max_attempts: int = 3,
        sleeper: Callable[[float], None] = time.sleep,
    ):
        if max_attempts < 1:
            raise ValueError("max_attempts must be positive")
        self.db = db
        self.events = events or EventStore(db, migrate=False)
        self.api = api or PolymarketCLOBAPI(timeout=6.0)
        self.max_attempts = int(max_attempts)
        self.sleeper = sleeper

    def run(self, *, max_markets: int = 100) -> ResolutionReconciliationReport:
        if max_markets < 1:
            raise ValueError("max_markets must be positive")
        tokens = self._unresolved_inventory_tokens()
        by_condition, missing = self._registered_conditions(tokens)
        errors: list[dict[str, str]] = []
        discovered = 0

        for token_id in sorted(missing):
            try:
                payload = self._fetch_with_retry(self.api.market_by_token, token_id)
                condition_id, official_tokens = self._market_identity(payload)
                if token_id not in official_tokens:
                    raise ResolutionReconciliationError(
                        "market-by-token response does not contain the requested token"
                    )
                by_condition.setdefault(condition_id, set()).update(official_tokens)
                discovered += 1
            except Exception as exc:
                errors.append(self._error("discover", token_id, exc))

        checked = pending = inserted = duplicates = 0
        for condition_id in sorted(by_condition)[:max_markets]:
            try:
                payload = self._fetch_with_retry(self.api.market, condition_id)
                message = self._terminal_message(
                    payload,
                    expected_condition=condition_id,
                    expected_tokens=by_condition[condition_id],
                )
                checked += 1
                if message is None:
                    pending += 1
                    continue
                if self._existing_event_matches(condition_id, message):
                    duplicates += 1
                    continue
                now = utc_now()
                source_id = stable_id("clob_market_resolution", {"market_id": condition_id})
                event = CanonicalEvent(
                    event_id=stable_id("event", {"source": SOURCE, "source_id": source_id}),
                    source=SOURCE,
                    source_id=source_id,
                    event_type="MARKET_RESOLVED",
                    event_time=now,
                    available_at=now,
                    ingested_at=now,
                    market_id=condition_id,
                    normalizer_version=NORMALIZER_VERSION,
                    quality="complete",
                    payload={
                        "message": message,
                        "retrieval": {
                            "endpoint": "GET /markets/{condition_id}",
                            "observed_terminal_state": True,
                        },
                    },
                )
                result = self.events.append(event)
                inserted += int(result.inserted)
                duplicates += int(not result.inserted)
            except Exception as exc:
                errors.append(self._error("reconcile", condition_id, exc))

        return ResolutionReconciliationReport(
            candidate_tokens=len(tokens),
            conditions_checked=checked,
            pending_conditions=pending,
            inserted_events=inserted,
            duplicate_events=duplicates,
            discovered_tokens=discovered,
            deferred_conditions=max(0, len(by_condition) - max_markets),
            errors=tuple(errors),
        )

    def _unresolved_inventory_tokens(self) -> set[str]:
        store = MakerStore(self.db)
        tokens = set(store.open_inventory_tokens(ExecutionMode.SHADOW))
        tokens.update(store.open_inventory_tokens(ExecutionMode.LIVE))
        existing = set(MarketLifecycleStore(self.db).terminal_payouts(sorted(tokens)))
        return tokens - existing

    def _registered_conditions(
        self,
        tokens: set[str],
    ) -> tuple[dict[str, set[str]], set[str]]:
        if not tokens:
            return {}, set()
        placeholders = ",".join("?" for _ in tokens)
        conn = self.db.connect_read_only()
        try:
            rows = conn.execute(
                f"""SELECT requested.token_id,requested.market_id,all_tokens.token_id AS peer_token
                       FROM market_registry_token requested
                       JOIN market_registry_token all_tokens
                         ON all_tokens.market_id=requested.market_id
                      WHERE requested.token_id IN ({placeholders})""",
                sorted(tokens),
            ).fetchall()
        finally:
            conn.close()
        conditions: dict[str, set[str]] = {}
        found: set[str] = set()
        for row in rows:
            condition_id = str(row["market_id"])
            found.add(str(row["token_id"]))
            conditions.setdefault(condition_id, set()).add(str(row["peer_token"]))
        return conditions, tokens - found

    def _fetch_with_retry(self, call: Callable[[str], Mapping[str, Any]], identity: str) -> Mapping[str, Any]:
        for attempt in range(1, self.max_attempts + 1):
            try:
                return call(identity)
            except requests.RequestException:
                if attempt >= self.max_attempts:
                    raise
                self.sleeper(0.5 * (2 ** (attempt - 1)))
        raise AssertionError("retry loop did not return or raise")

    def _existing_event_matches(self, condition_id: str, message: Mapping[str, Any]) -> bool:
        source_id = stable_id("clob_market_resolution", {"market_id": condition_id})
        conn = self.db.connect_read_only()
        try:
            row = conn.execute(
                "SELECT market_id,payload_json FROM canonical_event WHERE source=? AND source_id=?",
                (SOURCE, source_id),
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            return False
        try:
            existing_payload = json.loads(str(row["payload_json"]))
            existing_message = existing_payload["message"]
        except (json.JSONDecodeError, KeyError, TypeError) as exc:
            raise ResolutionReconciliationError("stored REST resolution event is malformed") from exc
        def comparable(value: Mapping[str, Any]) -> dict[str, Any]:
            return {
                "condition_id": str(value.get("condition_id") or ""),
                "assets_ids": [str(token) for token in value.get("assets_ids") or ()],
                "payouts": [float(payout) for payout in value.get("payouts") or ()],
            }
        if str(row["market_id"]) != condition_id or comparable(existing_message) != comparable(message):
            raise ResolutionReconciliationError("official terminal payout conflicts with stored REST fact")
        return True

    @staticmethod
    def _market_identity(payload: Mapping[str, Any]) -> tuple[str, set[str]]:
        condition_id = str(payload.get("condition_id") or payload.get("conditionId") or "")
        raw_tokens = payload.get("tokens")
        if not condition_id or not isinstance(raw_tokens, list) or len(raw_tokens) != 2:
            raise ResolutionReconciliationError("CLOB market identity is incomplete")
        tokens = {
            str(row.get("token_id") or row.get("tokenId") or row.get("asset_id") or "")
            for row in raw_tokens
            if isinstance(row, Mapping)
        }
        if len(tokens) != 2 or "" in tokens:
            raise ResolutionReconciliationError("CLOB market token identity is ambiguous")
        return condition_id, tokens

    @classmethod
    def _terminal_message(
        cls,
        payload: Mapping[str, Any],
        *,
        expected_condition: str,
        expected_tokens: set[str],
    ) -> dict[str, Any] | None:
        condition_id, official_tokens = cls._market_identity(payload)
        if condition_id != expected_condition:
            raise ResolutionReconciliationError("CLOB condition identity changed")
        if expected_tokens and official_tokens != set(expected_tokens):
            raise ResolutionReconciliationError("CLOB token set conflicts with durable market identity")
        closed = payload.get("closed")
        if closed is False:
            return None
        if closed is not True:
            raise ResolutionReconciliationError("CLOB closed state is missing or malformed")
        if payload.get("accepting_orders") is not False or payload.get("enable_order_book") is not False:
            raise ResolutionReconciliationError("closed CLOB market still reports an executable order book")

        rows = payload["tokens"]
        parsed: list[tuple[str, str, float, bool]] = []
        for row in rows:
            if not isinstance(row, Mapping) or not isinstance(row.get("winner"), bool):
                raise ResolutionReconciliationError("terminal token winner flag is missing")
            token_id = str(row.get("token_id") or row.get("tokenId") or row.get("asset_id") or "")
            outcome = str(row.get("outcome") or "")
            try:
                payout = float(row.get("price"))
            except (TypeError, ValueError) as exc:
                raise ResolutionReconciliationError("terminal token payout is malformed") from exc
            if not outcome or not math.isfinite(payout):
                raise ResolutionReconciliationError("terminal token outcome or payout is incomplete")
            parsed.append((token_id, outcome, payout, bool(row["winner"])))

        values = [row[2] for row in parsed]
        binary = sorted(round(value, 12) for value in values) == [0.0, 1.0]
        half = all(math.isclose(value, 0.5, abs_tol=1e-12) for value in values)
        if binary:
            winners = [row for row in parsed if row[3]]
            if len(winners) != 1 or not math.isclose(winners[0][2], 1.0, abs_tol=1e-12):
                raise ResolutionReconciliationError("winner flags conflict with terminal payouts")
        elif half:
            if payload.get("is_50_50_outcome") is not True or any(row[3] for row in parsed):
                raise ResolutionReconciliationError("equal split lacks official 50/50 confirmation")
        else:
            raise ResolutionReconciliationError("CLOB market is closed without a terminal payout vector")

        winning_asset = next((row[0] for row in parsed if row[3]), "")
        return {
            "event_type": "market_resolved",
            "market": condition_id,
            "condition_id": condition_id,
            "assets_ids": [row[0] for row in parsed],
            "outcomes": [row[1] for row in parsed],
            "payouts": values,
            "winning_asset_id": winning_asset,
            "question": str(payload.get("question") or ""),
            "closed": True,
            "accepting_orders": False,
            "enable_order_book": False,
            "is_50_50_outcome": bool(payload.get("is_50_50_outcome")),
        }

    @staticmethod
    def _error(stage: str, identity: str, exc: Exception) -> dict[str, str]:
        return {
            "stage": stage,
            "identity": identity,
            "error_type": type(exc).__name__,
            "error": str(exc),
        }
