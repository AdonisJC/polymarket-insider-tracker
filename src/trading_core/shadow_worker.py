"""Bounded worker that turns new CLOB trades into auditable shadow decisions."""

from __future__ import annotations

from datetime import timedelta
import json
from typing import Any, Collection, Mapping

from .config import CoreConfig
from .contracts import ExecutionMode, iso_utc, parse_utc, utc_now
from .database import TradingCoreDB
from .decision_store import DecisionStore
from .event_store import EventStore
from .execution import BookLevel
from .feature_store import CoverageRequirement
from .model import FeatureLogisticConfig, MarketFeatureLogisticModel
from .model_repository import ModelRepository
from .pipeline import Candidate, TradingCorePipeline
from .polymarket_api import PolymarketCLOBAPI, SourceCoverageError
from .venues import ShadowVenue


FEATURE_NAMES = (
    "flow_depth_ratio",
    "independent_cluster_count",
    "signal_age_seconds",
    "spread",
    "price_absorption",
    "wallet_reliability_offset",
)


class ShadowDecisionWorker:
    NAME = "shadow_decision_v2"

    def __init__(
        self,
        db: TradingCoreDB,
        config: CoreConfig,
        *,
        clob: PolymarketCLOBAPI | None = None,
        minimum_source_notional_usdc: float = 500.0,
        lookback_seconds: int = 300,
        allowed_token_ids: Collection[str] | None = None,
    ):
        if config.mode is ExecutionMode.LIVE:
            raise ValueError("shadow worker cannot run in live mode")
        self.db = db
        self.config = config
        self.clob = clob or PolymarketCLOBAPI()
        self.minimum_source_notional_usdc = float(minimum_source_notional_usdc)
        self.lookback_seconds = max(60, int(lookback_seconds))
        self.allowed_token_ids = (
            frozenset(str(token) for token in allowed_token_ids if token)
            if allowed_token_ids is not None
            else None
        )
        try:
            model = ModelRepository(db).load(config.model_version)
        except Exception:
            # A zero-edge prior is safe and still records forward candidates.
            model = MarketFeatureLogisticModel(FeatureLogisticConfig(feature_names=FEATURE_NAMES))
        self.pipeline = TradingCorePipeline(db=db, config=config, model=model, venue=ShadowVenue())
        self.events = EventStore(db)
        self.decisions = DecisionStore(db)

    def run_once(self, *, limit: int = 100) -> Mapping[str, Any]:
        cursor = int(self._cursor() or 0)
        conn = self.db.connect()
        try:
            rows = conn.execute(
                """
                SELECT rowid AS event_rowid,* FROM canonical_event
                 WHERE source='polygon_order_filled' AND event_type='ORDER_FILLED' AND rowid > ?
                 ORDER BY rowid LIMIT ?
                """,
                (cursor, limit),
            ).fetchall()
        finally:
            conn.close()
        totals = {"seen": len(rows), "filled": 0, "abstained": 0, "errors": 0}
        last_cursor = cursor
        for row in rows:
            last_cursor = int(row["event_rowid"])
            payload = json.loads(str(row["payload_json"]))
            candidate_id = f"candidate:{row['event_id']}"
            if (
                str(row["economic_side"]) != "BUY"
                or float(row["notional_usdc"]) < self.minimum_source_notional_usdc
                or not str(row["actor"])
                or not str(row["market_id"])
                or not str(row["token_id"])
                or (
                    self.allowed_token_ids is not None
                    and str(row["token_id"]) not in self.allowed_token_ids
                )
            ):
                self.decisions.record_candidate(
                    candidate_id=candidate_id,
                    mode=self.config.mode,
                    outcome="NOT_ACTIONABLE",
                    reason="pre-registered source side/notional candidate boundary",
                    occurred_at=utc_now(),
                    payload={"event_id": str(row["event_id"])},
                )
                totals["abstained"] += 1
                continue
            try:
                result = self._evaluate_row(row, payload, candidate_id)
                totals["filled" if result.action == "FILLED" else "abstained"] += 1
            except SourceCoverageError as exc:
                self.decisions.record_candidate(
                    candidate_id=candidate_id,
                    mode=self.config.mode,
                    outcome="ABSTAIN",
                    reason=f"execution preflight unavailable: {exc}",
                    occurred_at=utc_now(),
                    payload={"event_id": str(row["event_id"])},
                )
                totals["abstained"] += 1
            except Exception as exc:
                self.decisions.record_candidate(
                    candidate_id=candidate_id,
                    mode=self.config.mode,
                    outcome="ERROR",
                    reason=str(exc),
                    occurred_at=utc_now(),
                    payload={"event_id": str(row["event_id"])},
                )
                totals["errors"] += 1
        if last_cursor != cursor:
            self._set_cursor(str(last_cursor))
        return {**totals, "cursor": last_cursor}

    def _evaluate_row(self, row, payload: Mapping[str, Any], candidate_id: str):
        now = utc_now()
        coverage_end, coverage = self._coverage_window(now)
        token_id = str(row["token_id"])
        book = self.clob.order_book(token_id)
        bids = sorted((BookLevel(level["price"], level["shares"]) for level in book["bids"]), key=lambda level: level.price, reverse=True)
        asks = sorted((BookLevel(level["price"], level["shares"]) for level in book["asks"]), key=lambda level: level.price)
        recent = []
        for event_type in ("CLOB_TRADE", "ORDER_FILLED"):
            recent.extend(
                event
                for event in self.events.events_as_of(coverage_end, event_type=event_type, token_id=token_id)
                if event.event_time >= coverage_end - timedelta(seconds=self.lookback_seconds)
            )
        if not bids or not asks:
            raise RuntimeError("two-sided executable book is required")
        message = dict(payload.get("message") or {})
        fee_bps = float(message.get("fee_rate_bps") or 0)
        source_price = float(row["price"])
        market_probability = (bids[0].price + asks[0].price) / 2
        latency_cost = max(0.0, asks[0].price - source_price)
        return self.pipeline.evaluate(
            Candidate(
                candidate_id=candidate_id,
                market_id=str(row["market_id"]),
                token_id=token_id,
                outcome="YES_TOKEN",
                market_cohort=self._market_cohort(str(row["market_id"]), now),
                event_cluster_id=str(row["market_id"]),
                decision_at=now,
                source_trade_price=source_price,
                market_probability=market_probability,
                best_bid=bids[0].price,
                best_ask=asks[0].price,
                ask_levels=tuple(asks),
                events=tuple(recent),
                coverage=coverage,
                fee_probability=asks[0].price * fee_bps / 10_000,
                latency_cost_probability=latency_cost,
                adverse_selection_probability=0.0,
                cost_standard_error=max(0.01, latency_cost / 2),
            )
        )

    def _coverage_window(self, now):
        conn = self.db.connect()
        try:
            rows = [
                conn.execute(
                    "SELECT complete,covered_from,covered_until,checked_at FROM source_watermark "
                    "WHERE source=? AND stream=?",
                    key,
                ).fetchone()
                for key in (
                    ("clob_market_ws", "market"),
                    ("polygon_order_filled", "confirmed_fills"),
                )
            ]
        finally:
            conn.close()
        if any(row is None or not bool(row["complete"]) for row in rows):
            raise RuntimeError("current market/on-chain coverage is incomplete")
        if any((now - parse_utc(str(row["checked_at"]))).total_seconds() > 180 for row in rows):
            raise RuntimeError("current market/on-chain coverage is stale")
        coverage_end = min(parse_utc(str(row["covered_until"])) for row in rows)
        coverage_start = coverage_end - timedelta(seconds=self.lookback_seconds)
        if any(parse_utc(str(row["covered_from"])) > coverage_start for row in rows):
            raise RuntimeError("current market/on-chain coverage is shorter than the lookback")
        return coverage_end, (
            CoverageRequirement("clob_market_ws", "market", coverage_start, coverage_end),
            CoverageRequirement("polygon_order_filled", "confirmed_fills", coverage_start, coverage_end),
        )

    def _market_cohort(self, market_id: str, as_of) -> str:
        conn = self.db.connect()
        try:
            row = conn.execute(
                """
                SELECT payload_json FROM canonical_event
                WHERE event_type IN ('MARKET_CREATED','MARKET_METADATA_SNAPSHOT')
                  AND market_id=? AND ingested_at <= ?
                 ORDER BY ingested_at DESC LIMIT 1
                """,
                (market_id, iso_utc(as_of)),
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            return "Other"
        raw = json.loads(str(row["payload_json"]))
        payload = raw.get("message") or raw.get("market") or raw
        event = raw.get("event") or {}
        tags = payload.get("tags") or event.get("tags") or ["Other"]
        return str(payload.get("sportsMarketType") or payload.get("sports_market_type") or tags[0] or "Other")

    def _cursor(self) -> str:
        conn = self.db.connect()
        try:
            row = conn.execute("SELECT cursor_value FROM worker_cursor WHERE worker_name=?", (self.NAME,)).fetchone()
            return str(row["cursor_value"]) if row else ""
        finally:
            conn.close()

    def _set_cursor(self, value: str) -> None:
        with self.db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO worker_cursor(worker_name,cursor_value,updated_at) VALUES(?,?,?)
                ON CONFLICT(worker_name) DO UPDATE SET cursor_value=excluded.cursor_value,updated_at=excluded.updated_at
                """,
                (self.NAME, value, iso_utc(utc_now())),
            )
