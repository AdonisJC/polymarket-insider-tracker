"""Durable, event-driven Polymarket market-maker worker."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import json
import logging
import math
import os
from pathlib import Path
import signal
import statistics
import time
from typing import Any, Mapping, Sequence

from .book_builder import BookHealth, LiveOrderBookManager, OrderBook
from .config import CoreConfig
from .contracts import CanonicalEvent, ExecutionMode, iso_utc, parse_utc, stable_id, utc_now
from .database import TradingCoreDB
from .event_store import _row_to_event
from .feed_health import CLOBFeedHealth
from .maker_gate import MakerLiveGate
from .maker_condition_planner import (
    ConditionOrderIntent,
    ConditionPlanner,
    ConditionTokenState,
)
from .maker_executability import (
    MakerInventoryAvailability,
    ShadowLiveExecutabilityPolicy,
)
from .maker_market_selection import MakerMarketEconomicsSelector, MakerMarketStatistics
from .maker_market_phase import MarketContext, MarketPhase, MarketPhaseDecision, MarketPhasePolicy
from .maker_order_controller import (
    MakerOrderController,
    OrderControllerInput,
    WorkingMakerOrder,
)
from .maker_order_control_store import (
    ExecutionCommandStatus,
    ExecutionCommandType,
    MakerOrderControlStore,
)
from .maker_order_lifecycle import (
    HealthState,
    LifecycleAction,
    OrderLifecycleState,
    decide_order_lifecycle,
)
from .maker_order_value import OrderValueInputs, QueueEstimate, QueueFlowEvidence
from .maker_quote_intent import PriceTickRange, QuoteIntent, QuotePurpose
from .maker_store import IncompleteMakerValuationError, MakerStore
from .market_lifecycle import MarketLifecycleStore, TerminalPayout
from .market_maker import MarketMakerStrategy, estimate_sigma
from .polymarket_api import PolymarketCLOBAPI, SourceCoverageError
from .venues import PyClobVenue, ShadowVenue


LOGGER = logging.getLogger(__name__)
_REST_RECONCILE_INTERVAL = 60.0
_REST_RECONCILE_MAX_TOKENS = 6
_REST_RECONCILE_TIMEOUT_SECONDS = 12.0
_HYDRATE_EVENT_LIMIT = 200000
_MIN_FORWARD_EVIDENCE_RATIO = 0.9
_OPTIONAL_FORWARD_FIELDS = frozenset({"maker_markout_1s"})
_BOOTSTRAP_MISSING_FIELDS = frozenset({
    "maker_markout_1s", "maker_markout_10s", "maker_markout_60s",
})
_MARKET_TRADE_WINDOW_SECONDS = 30 * 60
_MARKET_HISTORY_MARGIN_SECONDS = 330
_MAX_TOKEN_TRADE_HISTORY = 10_000
_FILL_MARKOUT_HORIZONS = (1, 10, 60, 300)
_FILL_MARKOUT_PROJECTOR = "actual-fill-markout-v1"
_MARKOUT_MODEL_WINDOW_DAYS = 28


@dataclass(frozen=True, slots=True)
class TargetMarket:
    market_id: str
    token_ids: tuple[str, str]
    liquidity_usdc: float
    end_date: str
    reward_pool_usdc: float
    min_incentive_size: float
    max_incentive_spread: float
    event_id: str = ""
    question: str = ""
    game_start_time: str = ""
    category: str = ""
    tags: tuple[str, ...] = ()
    sports_market_type: str = ""
    neg_risk: bool = False
    accepting_orders: bool = True
    closed: bool = False
    enable_order_book: bool = True
    phase_decision: MarketPhaseDecision | None = None

    @property
    def risk_cutoff(self) -> str:
        decision = self.phase_decision
        return iso_utc(decision.safe_cutoff) if decision and decision.safe_cutoff else ""


@dataclass(slots=True)
class MakerCycleResult:
    timestamp: str
    tokens_evaluated: int
    orders_submitted: int
    orders_canceled: int
    resting_count: int
    errors: int
    inventory_total_usdc: float
    details: list[dict[str, Any]]
    fills_recorded: int = 0
    gate_status: str = "shadow"
    metrics: dict[str, Any] | None = None
    lifetime_metrics: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class GlobalPortfolioRiskBaseline:
    incumbent_intents_by_market: Mapping[str, tuple[ConditionOrderIntent, ...]]
    condition_worst_loss_usdc: Mapping[str, float]
    total_worst_loss_usdc: float
    identity_errors: tuple[str, ...]
    risk_reducing_buy_markets: frozenset[str]

    @property
    def complete(self) -> bool:
        return not self.identity_errors


class MarketMakerWorker:
    """One durable lifecycle for shadow and live maker orders."""

    def __init__(
        self,
        config: CoreConfig,
        venue: ShadowVenue | PyClobVenue,
        *,
        db: TradingCoreDB | None = None,
        book_manager: LiveOrderBookManager | None = None,
        token_file: str | Path | None = None,
        catalog_file: str | Path | None = None,
        rest_reconcile_interval: float = _REST_RECONCILE_INTERVAL,
        rest_reconcile_max_tokens: int = _REST_RECONCILE_MAX_TOKENS,
        rest_reconcile_timeout: float = _REST_RECONCILE_TIMEOUT_SECONDS,
        hydrate_event_limit: int = _HYDRATE_EVENT_LIMIT,
        state_file: str | Path | None = None,
    ):
        self.config = config
        self.venue = venue
        self.db = db or TradingCoreDB(config.core_db_path)
        self.db.migrate()
        self.store = MakerStore(self.db)
        self.control_store = MakerOrderControlStore(self.db)
        self.lifecycle = MarketLifecycleStore(self.db)
        self.gate = MakerLiveGate(
            self.db, config.maker_strategy_version, config.maker_evidence_version,
            max_arm_ttl_seconds=config.live_arm_max_ttl_seconds,
        )
        self.book_manager = book_manager or LiveOrderBookManager()
        self.token_file = Path(token_file or os.getenv("POLYMARKET_CORE_TOKEN_FILE", "data/runtime/active-token-ids.txt"))
        self.feed_health = CLOBFeedHealth(
            self.db,
            self.token_file,
            shard_size=int(os.getenv("POLYMARKET_CORE_CLOB_SHARD_SIZE", "750")),
            stale_seconds=config.maker_book_stale_seconds,
        )
        self.catalog_file = Path(catalog_file or config.maker_market_catalog_path)
        self.strategy = MarketMakerStrategy(
            gamma=config.maker_gamma,
            min_spread=config.maker_min_spread,
            max_spread=config.maker_max_spread,
            order_size_usdc=config.maker_order_size_usdc,
            max_inventory_usdc=config.maker_max_inventory_usdc,
        )
        self.phase_policy = MarketPhasePolicy(
            reduce_only_seconds=config.maker_phase_reduce_only_seconds,
            exit_only_seconds=config.maker_phase_exit_only_seconds,
        )
        self.condition_planner = ConditionPlanner(
            max_condition_loss_usdc=config.maker_max_condition_loss_usdc,
            min_complete_set_edge=config.maker_min_complete_set_edge,
        )
        self.bootstrap_condition_planner = ConditionPlanner(
            max_condition_loss_usdc=config.maker_shadow_bootstrap_condition_loss_usdc,
            min_complete_set_edge=config.maker_min_complete_set_edge,
        )
        # token -> side -> horizon -> (signed markout, historical fill price).
        # Long-lived, side-conditioned evidence is deliberately separate from
        # the short public-flow window used for queue depletion.
        self._fill_markout_cache: dict[
            str, dict[str, dict[int, list[tuple[float, float]]]]
        ] = {}
        # Frozen artifacts also expose a pre-registered hierarchical fallback:
        # side/price plus phase/category/spread/queue/depth when supported.
        # Exact-token evidence wins when sufficiently supported; unseen tokens
        # may only use a supported frozen stratum, never production outcomes.
        self._fill_markout_strata: dict[
            tuple[object, ...], dict[int, list[tuple[float, float]]]
        ] = {}
        self.rest_reconcile_interval = max(5.0, rest_reconcile_interval)
        self.rest_reconcile_max_tokens = max(1, int(rest_reconcile_max_tokens))
        self.rest_reconcile_timeout = max(0.25, float(rest_reconcile_timeout))
        self.hydrate_event_limit = max(1, int(hydrate_event_limit))
        self._last_rest_reconcile = 0.0
        self._rest_reconcile_cursor = 0
        self._rest_executor = ThreadPoolExecutor(max_workers=self.rest_reconcile_max_tokens)
        self._rest_futures: dict[Any, tuple[str, str]] = {}
        self._rest_failure_until: dict[str, float] = {}
        self._rest_failure_reason: dict[str, str] = {}
        self._state_file = Path(state_file or os.getenv("POLYMARKET_CORE_MAKER_STATE", "data/runtime/maker-state.json"))
        self._running = False
        self._worker_name = (
            f"maker:{config.mode.value}:{config.maker_strategy_version}:"
            f"{config.maker_evidence_version}"
        )
        self._trade_history: dict[str, list[tuple[float, str, float, datetime]]] = {}
        self._mid_history: dict[str, list[tuple[datetime, float]]] = {}
        self._economics = MakerMarketEconomicsSelector()
        self._executability = ShadowLiveExecutabilityPolicy()
        self._hydrated_tokens: set[str] = set()
        self._hydrated_through_rowid = -1
        self._book_state_seen: dict[str, str] = {}
        self._terminal_payouts: dict[str, TerminalPayout] = {}
        self._replacement_signals: dict[tuple[str, str], str] = {}

    def _active_orders(self, token_id: str | None = None) -> list[dict[str, Any]]:
        """Working orders owned by this exact execution partition."""

        return self.store.active_orders(
            token_id,
            mode=self.config.mode,
            strategy_version=self.config.maker_strategy_version,
            data_quality_version=self.config.maker_evidence_version,
        )

    @staticmethod
    def _response_order_id(row: Mapping[str, Any]) -> str:
        return str(
            row.get("order_id") or row.get("orderID") or row.get("id") or ""
        )

    def _cancel_is_confirmed(
        self,
        *,
        response: Mapping[str, Any],
        target_order_id: str,
        token_id: str,
    ) -> bool:
        """Require explicit cancel acknowledgement or authenticated absence."""

        status = str(response.get("status") or "").upper()
        response_id = self._response_order_id(response)
        if status in {"CANCELED", "CANCELLED"} and response_id == target_order_id:
            return True
        canceled = response.get("canceled") or response.get("cancelled") or ()
        if isinstance(canceled, str):
            canceled = (canceled,)
        if isinstance(canceled, (list, tuple, set)) and target_order_id in {
            str(value) for value in canceled
        }:
            return True
        open_orders = self.venue.get_open_orders(token_id or None)
        if not isinstance(open_orders, list):
            raise RuntimeError("venue open-order reconciliation returned malformed data")
        return target_order_id not in {
            self._response_order_id(row)
            for row in open_orders
            if isinstance(row, Mapping)
        }

    def _handoff_stale_live_generations(self) -> tuple[list[dict[str, Any]], bool]:
        """Account-level Live handoff without granting cross-partition trading."""

        if self.config.mode is not ExecutionMode.LIVE:
            return [], False
        conn = self.db.connect_read_only()
        try:
            marks = ",".join("?" for _ in (
                "PENDING", "RESTING", "PARTIAL", "CANCEL_PENDING", "ACK_UNKNOWN",
            ))
            rows = [dict(row) for row in conn.execute(
                f"""SELECT * FROM maker_order
                      WHERE mode='live' AND status IN ({marks})
                        AND (strategy_version<>? OR data_quality_version<>?)
                      ORDER BY created_at,order_id""",
                (
                    "PENDING", "RESTING", "PARTIAL", "CANCEL_PENDING", "ACK_UNKNOWN",
                    self.config.maker_strategy_version,
                    self.config.maker_evidence_version,
                ),
            ).fetchall()]
        finally:
            conn.close()
        details: list[dict[str, Any]] = []
        blocked = False
        for order in rows:
            if not str(order.get("exchange_order_id") or ""):
                blocked = True
                details.append({
                    "reason": "stale Live generation lacks an exact venue order id",
                    "order_id": str(order["order_id"]),
                    "strategy_version": str(order["strategy_version"]),
                    "evidence_version": str(order.get("data_quality_version") or ""),
                })
                continue
            ok = self._cancel_one(order, reason="account-level Live generation handoff")
            blocked = blocked or not ok
            details.append({
                "reason": (
                    "stale Live generation order canceled"
                    if ok else "stale Live generation cancel unresolved"
                ),
                "order_id": str(order["order_id"]),
            })
        conn = self.db.connect_read_only()
        try:
            unresolved = [dict(row) for row in conn.execute(
                """SELECT c.command_id,c.order_id,o.status order_status
                     FROM maker_execution_command c
                     JOIN maker_order_decision d ON d.decision_id=c.decision_id
                     LEFT JOIN maker_order o ON o.order_id=c.order_id
                    WHERE d.mode='live'
                      AND (d.strategy_version<>? OR d.evidence_version<>?)
                      AND c.status IN ('PENDING','DISPATCHING','UNKNOWN')""",
                (
                    self.config.maker_strategy_version,
                    self.config.maker_evidence_version,
                ),
            ).fetchall()]
        finally:
            conn.close()
        for command in unresolved:
            if str(command.get("order_status") or "") in {
                "FILLED", "CANCELED", "REJECTED", "EXPIRED",
            }:
                self.control_store.transition_command(
                    str(command["command_id"]),
                    ExecutionCommandStatus.FAILED,
                    error="account-level handoff confirmed no working exposure",
                )
                details.append({
                    "reason": "stale Live execution command retired after handoff",
                    "command_id": str(command["command_id"]),
                })
            else:
                blocked = True
                details.append({
                    "reason": "stale Live execution command remains unresolved",
                    "command_id": str(command["command_id"]),
                })
        return details, blocked

    def _reconcile_unresolved_execution_commands(
        self,
    ) -> tuple[list[dict[str, Any]], bool]:
        """Resolve the durable outbox before any new exposure can be added."""

        details: list[dict[str, Any]] = []
        blocked = False
        handoff_details, handoff_blocked = self._handoff_stale_live_generations()
        details.extend(handoff_details)
        blocked = blocked or handoff_blocked
        conn = self.db.connect_read_only()
        try:
            orphan_prepared = [dict(row) for row in conn.execute(
                """SELECT o.* FROM maker_order o
                     WHERE o.mode=? AND o.strategy_version=?
                       AND o.data_quality_version=? AND o.status='PENDING'
                       AND NOT EXISTS(
                           SELECT 1 FROM maker_execution_command c
                           WHERE c.order_id=o.order_id AND c.command_type='SUBMIT'
                       )""",
                (
                    self.config.mode.value,
                    self.config.maker_strategy_version,
                    self.config.maker_evidence_version,
                ),
            ).fetchall()]
            reservations = [dict(row) for row in conn.execute(
                """SELECT r.reservation_id,r.order_id,o.status
                     FROM maker_live_arm_reservation r
                     JOIN maker_order o ON o.order_id=r.order_id
                    WHERE r.status='RESERVED' AND o.mode=?
                      AND o.strategy_version=? AND o.data_quality_version=?""",
                (
                    self.config.mode.value,
                    self.config.maker_strategy_version,
                    self.config.maker_evidence_version,
                ),
            ).fetchall()]
        finally:
            conn.close()
        for order in orphan_prepared:
            order_id = str(order["order_id"])
            self.store.transition(
                order_id, "REJECTED",
                "prepared order had no durable SUBMIT command",
            )
            if self.config.mode is ExecutionMode.LIVE:
                self.gate.release_reservation(
                    order_id=order_id,
                    reason="prepared order had no durable SUBMIT command",
                )
            details.append({
                "reason": "orphan prepared order retired",
                "order_id": order_id,
            })
        for reservation in reservations:
            status = str(reservation["status"])
            reservation_id = str(reservation["reservation_id"])
            if status in {"RESTING", "PARTIAL", "FILLED"}:
                self.gate.finalize_reservation(reservation_id)
                details.append({
                    "reason": "accepted order reservation finalized during startup",
                    "order_id": str(reservation["order_id"]),
                })
            elif status in {"REJECTED", "CANCELED", "EXPIRED"}:
                self.gate.release_reservation(
                    reservation_id=reservation_id,
                    reason="terminal order reservation released during startup",
                )
                details.append({
                    "reason": "terminal order reservation released during startup",
                    "order_id": str(reservation["order_id"]),
                })
        for command in self.control_store.unresolved_commands(
            mode=self.config.mode,
            strategy_version=self.config.maker_strategy_version,
            evidence_version=self.config.maker_evidence_version,
            limit=1000,
        ):
            command_id = str(command["command_id"])
            status = str(command["status"])
            command_type = str(command["command_type"])
            try:
                payload = json.loads(str(command.get("payload_json") or "{}"))
            except (TypeError, json.JSONDecodeError):
                payload = {}
            token_id = str(payload.get("token_id") or "")
            order_id = str(command.get("order_id") or "")
            try:
                if status == ExecutionCommandStatus.PENDING.value:
                    # PENDING proves dispatch never started.  A ledger row may
                    # have been prepared immediately before a process death,
                    # but no Venue side effect is credited.
                    if command_type == ExecutionCommandType.SUBMIT.value and order_id:
                        matching = next((
                            order for order in self._active_orders(token_id or None)
                            if str(order["order_id"]) == order_id
                        ), None)
                        if matching is not None and str(matching["status"]) == "PENDING":
                            self.store.transition(
                                order_id, "REJECTED",
                                "undispatched outbox command recovered after restart",
                            )
                        if self.config.mode is ExecutionMode.LIVE:
                            self.gate.release_reservation(
                                order_id=order_id,
                                reason="undispatched outbox command recovered after restart",
                            )
                    self.control_store.transition_command(
                        command_id,
                        ExecutionCommandStatus.FAILED,
                        error="command was durably queued but never dispatched before restart",
                    )
                    details.append({
                        "reason": "undispatched execution command retired",
                        "command_id": command_id,
                    })
                    continue

                if status == ExecutionCommandStatus.UNKNOWN.value:
                    self.control_store.transition_command(
                        command_id, ExecutionCommandStatus.DISPATCHING,
                    )
                if command_type == ExecutionCommandType.CANCEL.value and order_id:
                    rows = [
                        order for order in self._active_orders()
                        if str(order["order_id"]) == order_id
                    ]
                    if rows:
                        order = rows[0]
                        if not str(order.get("exchange_order_id") or ""):
                            raise RuntimeError(
                                "exact cancel reconciliation requires exchange_order_id"
                            )
                        response = self.venue.cancel_order(
                            str(order["exchange_order_id"]),
                        )
                        target_order_id = str(
                            order["exchange_order_id"]
                        )
                        if not self._cancel_is_confirmed(
                            response=response,
                            target_order_id=target_order_id,
                            token_id=str(order["token_id"]),
                        ):
                            raise RuntimeError("venue did not confirm cancel and order remains open")
                        self.store.transition(
                            order_id, "CANCELED",
                            "unresolved cancel reconciled after restart",
                            details=dict(response),
                        )
                    else:
                        response = {"status": "already_terminal_or_absent"}
                elif command_type == ExecutionCommandType.SUBMIT.value:
                    # A submit with an unknown outcome cannot be resolved by a
                    # broad token/account cancel without destroying unrelated
                    # queues.  Keep it UNKNOWN and fail closed until an exact
                    # client-order-id venue reconciliation is available.
                    blocked = True
                    details.append({
                        "reason": "unknown submit requires exact venue reconciliation",
                        "command_id": command_id,
                        "token_id": token_id,
                    })
                    continue
                else:
                    blocked = True
                    details.append({
                        "reason": "unsupported unresolved command requires supervisor reconciliation",
                        "command_id": command_id,
                        "command_type": command_type,
                    })
                    continue
                self.control_store.transition_command(
                    command_id, ExecutionCommandStatus.ACKED, response=dict(response),
                )
                details.append({
                    "reason": "unresolved execution command reconciled",
                    "command_id": command_id,
                    "command_type": command_type,
                })
            except Exception as exc:
                blocked = True
                try:
                    if status == ExecutionCommandStatus.DISPATCHING.value:
                        self.control_store.transition_command(
                            command_id, ExecutionCommandStatus.UNKNOWN, error=str(exc),
                        )
                except Exception:
                    pass
                details.append({
                    "reason": "execution command reconciliation failed",
                    "command_id": command_id,
                    "error": str(exc),
                })
        return details, blocked

    def _project_market_lifecycle(self, now: datetime) -> tuple[list[dict[str, Any]], bool]:
        try:
            invalidated_versions = (
                self.store.invalidate_legacy_shadow_fill_evidence(now=now)
                if self.config.mode is ExecutionMode.SHADOW else 0
            )
            report = self.lifecycle.project_resolutions()
            inventory_tokens = self.store.open_inventory_tokens(self.config.mode)
            monitored_tokens = set(inventory_tokens)
            monitored_tokens.update(
                str(order["token_id"]) for order in self._active_orders()
            )
            blocking_issues = self.lifecycle.blocking_issue_count(sorted(monitored_tokens))
            self._terminal_payouts = self.lifecycle.terminal_payouts(inventory_tokens)
            settlements = (
                self.store.settle_shadow_inventory(self._terminal_payouts, now=now)
                if self.config.mode is ExecutionMode.SHADOW else []
            )
        except Exception as exc:
            LOGGER.exception("market lifecycle projection failed")
            return [{"reason": "market lifecycle projection failed", "error": str(exc)}], True
        details: list[dict[str, Any]] = []
        if invalidated_versions:
            details.append({
                "reason": "legacy shadow fill evidence invalidated",
                "invalidated_versions": invalidated_versions,
                "fill_model": "trade-through-queue-v1",
            })
        if report.scanned:
            details.append({
                "reason": "market lifecycle events projected",
                "scanned": report.scanned,
                "applied": report.applied,
                "duplicate": report.duplicate,
                "conflict": report.conflict,
                "rejected": report.rejected,
                "blocking_issues": blocking_issues,
            })
        for settlement in settlements:
            details.append({"reason": "maker inventory terminally settled", **settlement})
        return details, blocking_issues > 0

    def _load_targets(self) -> list[TargetMarket]:
        if not self.catalog_file.exists():
            return []
        try:
            payload = json.loads(self.catalog_file.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return []
        subscribed_tokens: set[str] | None = None
        if self.config.maker_require_ws:
            try:
                subscribed_tokens = {
                    line.strip()
                    for line in self.token_file.read_text(encoding="utf-8").splitlines()
                    if line.strip() and not line.lstrip().startswith("#")
                }
            except OSError:
                return []
            if not subscribed_tokens:
                return []
        now = utc_now()
        inventory_tokens = set(self.store.open_inventory_tokens(
            self.config.mode,
            strategy_version=self.config.maker_strategy_version,
            data_quality_version=self.config.maker_evidence_version,
        ))
        candidates: list[TargetMarket] = []
        for row in payload.get("markets", []):
            tokens = tuple(str(v) for v in row.get("token_ids", []) if v)
            if len(tokens) != 2:
                continue
            # The hot token file is the execution contract shared with CLOB.
            # Never issue REST reconciliation or quotes for a broad-discovery
            # catalog market that is absent from the current subscription.
            if subscribed_tokens is not None and not set(tokens).issubset(subscribed_tokens):
                continue
            liquidity = float(row.get("liquidity_usdc") or 0)
            has_inventory = bool(inventory_tokens.intersection(tokens))
            if liquidity < self.config.maker_min_market_liquidity_usdc and not has_inventory:
                continue
            end_date = str(row.get("end_date") or "")
            context = MarketContext(
                market_id=str(row.get("market_id") or ""),
                event_id=str(row.get("event_id") or ""),
                token_ids=(tokens[0], tokens[1]),
                end_date=end_date,
                game_start_time=str(row.get("game_start_time") or ""),
                category=str(row.get("category") or ""),
                tags=tuple(str(value) for value in row.get("tags", []) if str(value)),
                sports_market_type=str(row.get("sports_market_type") or ""),
                accepting_orders=bool(row.get("accepting_orders", True)),
                closed=bool(row.get("closed", False)),
                enable_order_book=bool(row.get("enable_order_book", True)),
                neg_risk=bool(row.get("neg_risk", False)),
            )
            phase = self.phase_policy.evaluate(context, observed_at=now)
            if phase.phase is not MarketPhase.NORMAL and not has_inventory:
                continue
            candidates.append(TargetMarket(
                str(row.get("market_id") or ""), (tokens[0], tokens[1]), liquidity,
                end_date, float(row.get("reward_pool_usdc") or 0),
                float(row.get("min_incentive_size") or 0),
                float(row.get("max_incentive_spread") or 0),
                event_id=str(row.get("event_id") or ""),
                question=str(row.get("question") or ""),
                game_start_time=str(row.get("game_start_time") or ""),
                category=str(row.get("category") or ""),
                tags=context.tags,
                sports_market_type=str(row.get("sports_market_type") or ""),
                neg_risk=bool(row.get("neg_risk", False)),
                accepting_orders=bool(row.get("accepting_orders", True)),
                closed=bool(row.get("closed", False)),
                enable_order_book=bool(row.get("enable_order_book", True)),
                phase_decision=phase,
            ))
        candidates.sort(key=lambda m: (
            0 if inventory_tokens.intersection(m.token_ids) else 1,
            -m.reward_pool_usdc, -m.liquidity_usdc, m.market_id,
        ))
        return candidates[: self.config.maker_candidate_markets]

    def _reconcile_books(self, tokens: Sequence[str]) -> None:
        failures: list[str] = []
        for future, (token_id, submitted_update) in list(self._rest_futures.items()):
            if not future.done():
                continue
            del self._rest_futures[future]
            try:
                data = future.result()
                book = self.book_manager.book(token_id)
                current_update = str(book.last_update_ts) if book is not None else ""
                if current_update != submitted_update:
                    # A WebSocket update won the race; a delayed REST response
                    # must never overwrite the newer in-memory book.
                    continue
                self.book_manager.reconcile_from_rest(
                    token_id, list(data["bids"]), list(data["asks"]),
                )
                raw = data.get("raw", {})
                book = self.book_manager.book(token_id)
                if book is not None:
                    try:
                        tick = float(raw.get("tick_size") or raw.get("minimum_tick_size") or book.tick_size)
                        if tick in {0.1, 0.01, 0.001, 0.0001}:
                            book.tick_size = tick
                    except (TypeError, ValueError):
                        pass
                self._rest_failure_until.pop(token_id, None)
                self._rest_failure_reason.pop(token_id, None)
            except Exception as exc:
                reason = " ".join(str(exc).split())[:160] or type(exc).__name__
                cooldown = 300.0 if isinstance(exc, SourceCoverageError) else 30.0
                self._rest_failure_until[token_id] = time.monotonic() + cooldown
                self._rest_failure_reason[token_id] = f"{type(exc).__name__}: {reason}"
                failures.append(f"{token_id[:16]}:{type(exc).__name__}:{reason}")
        if failures:
            LOGGER.warning(
                "REST book reconcile incomplete for %s completed token(s); samples=%s",
                len(failures), ",".join(failures[:3]),
            )

        now = time.monotonic()
        if now - self._last_rest_reconcile < self.rest_reconcile_interval:
            return
        pending_tokens = {token_id for token_id, _update in self._rest_futures.values()}
        needed = [
            token_id for token_id in tokens
            if token_id not in pending_tokens
            if now >= self._rest_failure_until.get(token_id, 0.0)
            if (
                (book := self.book_manager.book(token_id)) is None
                or not book.is_two_sided()
                or (
                    not self.config.maker_require_ws
                    and not self._is_fresh(book, self.config.maker_book_stale_seconds)
                )
            )
        ]
        if not needed:
            self._last_rest_reconcile = time.monotonic()
            return

        # REST is bounded, progressive repair. It must not turn a handful of
        # bad endpoints into a minute-long pause for otherwise healthy WS
        # markets. Rotate the bounded slice so every token gets a chance.
        start = self._rest_reconcile_cursor % len(needed)
        ordered = needed[start:] + needed[:start]
        selected = ordered[: self.rest_reconcile_max_tokens]
        self._rest_reconcile_cursor = (start + len(selected)) % len(needed)
        self._last_rest_reconcile = time.monotonic()

        for token_id in selected:
            book = self.book_manager.book(token_id)
            submitted_update = str(book.last_update_ts) if book is not None else ""
            future = self._rest_executor.submit(
                lambda selected_token=token_id: PolymarketCLOBAPI(
                    timeout=self.rest_reconcile_timeout,
                ).order_book(selected_token),
            )
            self._rest_futures[future] = (token_id, submitted_update)

    @staticmethod
    def _book_state_event(row: Mapping[str, Any]) -> CanonicalEvent:
        available_at = parse_utc(str(row["available_at"]))
        source_id = stable_id("clob_book_state", {
            "token_id": str(row["token_id"]),
            "available_at": str(row["available_at"]),
        })
        return CanonicalEvent(
            event_id=stable_id("event", {"source": "clob_book_state", "source_id": source_id}),
            source="clob_book_state",
            source_id=source_id,
            event_time=parse_utc(str(row["event_time"])),
            available_at=available_at,
            ingested_at=parse_utc(str(row["updated_at"])),
            event_type="BOOK_SNAPSHOT",
            market_id=str(row["market_id"]),
            token_id=str(row["token_id"]),
            normalizer_version="clob-book-state-v1",
            quality="complete",
            payload={
                "message": {
                    "bids": json.loads(str(row["bids_json"])),
                    "asks": json.loads(str(row["asks_json"])),
                    "tick_size": float(row["tick_size"]),
                },
                "snapshot_at": str(row["snapshot_at"]),
                "connection_epoch": str(row["connection_epoch"]),
            },
        )

    def _apply_book_state_row(self, row: Mapping[str, Any]) -> None:
        token_id = str(row["token_id"])
        updated_at = str(row["updated_at"])
        if self._book_state_seen.get(token_id) == updated_at:
            return
        event = self._book_state_event(row)
        self.book_manager.apply_event(event)
        book = self.book_manager.book(token_id)
        if book is not None:
            try:
                tick = float(row["tick_size"])
                if tick in {0.1, 0.01, 0.001, 0.0001}:
                    book.tick_size = tick
            except (TypeError, ValueError):
                pass
            self._remember_mid(token_id, event.available_at)
        self._book_state_seen[token_id] = updated_at

    def _refresh_book_states(self, allowed_tokens: set[str]) -> None:
        if not allowed_tokens:
            return
        placeholders = ",".join("?" for _ in allowed_tokens)
        conn = self.db.connect()
        try:
            rows = conn.execute(
                f"SELECT * FROM clob_book_state WHERE token_id IN ({placeholders})",
                tuple(sorted(allowed_tokens)),
            ).fetchall()
        finally:
            conn.close()
        for row in rows:
            self._apply_book_state_row(row)

    def _remember_trade(self, event: CanonicalEvent) -> None:
        if event.price is None:
            return
        history = self._trade_history.setdefault(event.token_id, [])
        history.append((
            float(event.price), event.economic_side,
            float(event.shares), event.available_at,
        ))
        cutoff = utc_now() - timedelta(
            seconds=_MARKET_TRADE_WINDOW_SECONDS + _MARKET_HISTORY_MARGIN_SECONDS,
        )
        history[:] = [row for row in history if row[3] >= cutoff]
        if len(history) > _MAX_TOKEN_TRADE_HISTORY:
            del history[:-_MAX_TOKEN_TRADE_HISTORY]

    def _hydrate_recent_events(self, allowed_tokens: set[str]) -> None:
        pending_tokens = allowed_tokens - self._hydrated_tokens
        if not pending_tokens:
            return
        placeholders = ",".join("?" for _ in pending_tokens)
        since = utc_now() - timedelta(
            seconds=_MARKET_TRADE_WINDOW_SECONDS + _MARKET_HISTORY_MARGIN_SECONDS,
        )
        conn = self.db.connect()
        try:
            state_rows = conn.execute(
                f"SELECT * FROM clob_book_state WHERE token_id IN ({placeholders})",
                tuple(sorted(pending_tokens)),
            ).fetchall()
            trade_rows = conn.execute(
                f"""SELECT rowid,* FROM canonical_event
                     WHERE source='clob_market_ws' AND event_type='CLOB_TRADE'
                       AND available_at>=? AND token_id IN ({placeholders})
                     ORDER BY rowid LIMIT ?""",
                (iso_utc(since), *sorted(pending_tokens), self.hydrate_event_limit),
            ).fetchall()
            mid_rows = conn.execute(
                f"""SELECT token_id,mid_price,available_at FROM clob_mid_sample
                     WHERE sample_second>=? AND token_id IN ({placeholders})
                     ORDER BY token_id,sample_second""",
                (int(since.timestamp()), *sorted(pending_tokens)),
            ).fetchall()
            high_water = int(conn.execute(
                "SELECT COALESCE(MAX(rowid),0) FROM canonical_event WHERE source='clob_market_ws'",
            ).fetchone()[0])
            state_tokens = {str(row["token_id"]) for row in state_rows}
            missing = pending_tokens - state_tokens
            legacy_rows = []
            if missing:
                legacy_marks = ",".join("?" for _ in missing)
                legacy_rows = conn.execute(
                    f"""SELECT rowid,* FROM canonical_event
                         WHERE source='clob_market_ws' AND available_at>=?
                           AND token_id IN ({legacy_marks})
                           AND (event_type='BOOK_SNAPSHOT' OR event_type LIKE 'BOOK_DELTA:%'
                                OR event_type IN ('BEST_BID_ASK','TICK_SIZE_CHANGE'))
                         ORDER BY rowid DESC LIMIT ?""",
                    (iso_utc(utc_now() - timedelta(minutes=90)), *sorted(missing), self.hydrate_event_limit),
                ).fetchall()
        finally:
            conn.close()
        # Mark tokens only after the query succeeds.  A failed read must be
        # retryable, while events committed just after this read are handled by
        # the durable cursor path.
        self._hydrated_tokens.update(pending_tokens)
        self._hydrated_through_rowid = max(self._hydrated_through_rowid, high_water)
        for row in mid_rows:
            token_id = str(row["token_id"])
            self._mid_history.setdefault(token_id, []).append(
                (parse_utc(str(row["available_at"])), float(row["mid_price"])),
            )
        for row in state_rows:
            self._apply_book_state_row(row)
        for row in trade_rows:
            self._remember_trade(_row_to_event(row))

        # Backward-compatible bootstrap for a release transition before the
        # new CLOB state projector has published every token.
        rows = list(reversed(legacy_rows))
        first_snapshot_rowid: dict[str, int] = {}
        for row in rows:
            if row["event_type"] == "BOOK_SNAPSHOT":
                first_snapshot_rowid.setdefault(str(row["token_id"]), int(row["rowid"]))
        for row in rows:
            token_id = str(row["token_id"])
            snapshot_rowid = first_snapshot_rowid.get(token_id)
            if snapshot_rowid is None or int(row["rowid"]) < snapshot_rowid:
                continue
            event = _row_to_event(row)
            self.book_manager.apply_event(event)
            self._remember_mid(event.token_id, event.available_at)

    def _token_feed_health(self, tokens: Sequence[str]) -> dict[str, BookHealth]:
        transports = (
            self.feed_health.snapshot(tokens)
            if self.config.maker_require_ws
            else {}
        )
        result: dict[str, BookHealth] = {}
        for token_id in tokens:
            transport = transports.get(token_id)
            result[token_id] = self.book_manager.health(
                token_id,
                max_age_seconds=self.config.maker_book_stale_seconds,
                require_ws=self.config.maker_require_ws,
                transport_healthy=bool(transport and transport.transport_healthy),
                connection_epoch=transport.connection_epoch if transport else "",
                gap_open=transport.gap_open if transport else True,
                transport_reason=transport.reason if transport else "CLOB token transport state is missing",
            )
        return result

    def _market_feed_healthy(self) -> bool:
        """Compatibility projection using token readiness, never aggregate freshness."""
        targets = self._load_targets()
        tokens = [token for market in targets for token in market.token_ids]
        return bool(tokens) and all(health.ready for health in self._token_feed_health(tokens).values())

    def _consume_market_events(self, allowed_tokens: set[str]) -> int:
        transports = (
            self.feed_health.snapshot(allowed_tokens)
            if self.config.maker_require_ws
            else {}
        )
        cursor = self.store.cursor(self._worker_name)
        conn = self.db.connect()
        try:
            if cursor < 0:
                # Start exactly at the bootstrap high-water mark so events
                # committed during hydration are consumed instead of lost.
                cursor = self._hydrated_through_rowid
                if cursor < 0:
                    cursor = int(conn.execute(
                        "SELECT COALESCE(MAX(rowid),0) FROM canonical_event WHERE source='clob_market_ws'",
                    ).fetchone()[0])
                self.store.set_cursor(self._worker_name, cursor)
            catchup_to = self._hydrated_through_rowid
            catchup_rows = []
            if cursor < catchup_to and self.config.mode is ExecutionMode.SHADOW:
                placeholders = ",".join("?" for _ in allowed_tokens)
                catchup_rows = conn.execute(
                    f"""SELECT rowid,* FROM canonical_event
                          WHERE rowid>? AND rowid<=? AND source='clob_market_ws'
                            AND event_type='CLOB_TRADE'
                            AND token_id IN ({placeholders})
                          ORDER BY rowid""",
                    (cursor, catchup_to, *sorted(allowed_tokens)),
                ).fetchall()
            effective_cursor = max(cursor, catchup_to)
            high_water = int(conn.execute(
                "SELECT COALESCE(MAX(rowid),0) FROM canonical_event WHERE source='clob_market_ws'",
            ).fetchone()[0])
            rows = conn.execute(
                """SELECT rowid,* FROM canonical_event
                     WHERE rowid>? AND rowid<=? AND source='clob_market_ws'
                       AND event_type='CLOB_TRADE'
                     ORDER BY rowid LIMIT 10000""",
                (effective_cursor, high_water),
            ).fetchall()
        finally:
            conn.close()
        fills = 0
        for row in catchup_rows:
            event = _row_to_event(row)
            fills += self._apply_shadow_trade(
                event,
                minimum_created_at=self._shadow_fill_minimum(event, transports),
            )
        if cursor < self._hydrated_through_rowid:
            cursor = self._hydrated_through_rowid
            self.store.set_cursor(self._worker_name, cursor)
        last = cursor
        for row in rows:
            last = int(row["rowid"])
            event = _row_to_event(row)
            if event.token_id not in allowed_tokens:
                continue
            if event.event_type == "CLOB_TRADE" and self.config.mode is ExecutionMode.SHADOW:
                fills += self._apply_shadow_trade(
                    event,
                    minimum_created_at=self._shadow_fill_minimum(event, transports),
                )
            if int(row["rowid"]) <= self._hydrated_through_rowid:
                # A durable cursor can lag across a restart.  Historical trades
                # must still drive deduplicated Shadow fills, but the same old
                # book events were already used to construct the newest state;
                # replaying them here would regress that state.
                continue
            if event.event_type == "CLOB_TRADE":
                self._remember_trade(event)
        if rows:
            if len(rows) < 10000:
                last = high_water
            self.store.set_cursor(self._worker_name, last)
        elif high_water > cursor:
            self.store.set_cursor(self._worker_name, high_water)
        return fills

    def _shadow_fill_minimum(self, event, transports) -> datetime | None:
        if not self.config.maker_require_ws:
            return None
        transport = transports.get(event.token_id)
        if transport is None or not transport.transport_healthy or not transport.connection_epoch:
            return event.available_at + timedelta(microseconds=1)
        return parse_utc(transport.connection_epoch)

    def _apply_shadow_trade(self, event, *, minimum_created_at: datetime | None = None) -> int:
        if event.price is None or event.shares <= 0:
            return 0
        recorded = 0
        for order in self._active_orders(event.token_id):
            if order["mode"] != "shadow" or parse_utc(str(order["created_at"])) >= event.available_at:
                continue
            if minimum_created_at is not None and parse_utc(str(order["created_at"])) < minimum_created_at:
                # The quote crossed a public-feed gap.  Missing trades make
                # its fill state unknowable, so it must be censored rather
                # than credited with a post-reconnect simulated fill.
                continue
            side = str(order["side"])
            price = float(order["price"])
            compatible = (
                side == "BUY" and event.economic_side in {"", "SELL"} and event.price <= price + 1e-12
            ) or (
                side == "SELL" and event.economic_side in {"", "BUY"} and event.price >= price - 1e-12
            )
            if not compatible:
                continue
            trade_size = float(event.shares)
            strictly_through = (side == "BUY" and event.price < price) or (side == "SELL" and event.price > price)
            fill_id = self.store.apply_shadow_trade(
                str(order["order_id"]),
                source_event_id=event.event_id,
                event_price=float(event.price),
                event_size=trade_size,
                fill_price=price,
                strictly_through=strictly_through,
                occurred_at=event.available_at,
                metadata={
                    "model": "trade-through-queue-v2-atomic",
                    "market_trade_price": event.price,
                    "evidence_version": self.config.maker_evidence_version,
                },
            )
            recorded += int(fill_id is not None)
        return recorded

    @staticmethod
    def _is_fresh(book: OrderBook, max_age: int) -> bool:
        if not book.last_update_ts:
            return False
        try:
            return (utc_now() - parse_utc(book.last_update_ts)).total_seconds() <= max_age
        except ValueError:
            return False

    def _book_eligible(self, book: OrderBook | None) -> bool:
        if (
            book is None
            or not book.is_two_sided()
            or (
                not self.config.maker_require_ws
                and not self._is_fresh(book, self.config.maker_book_stale_seconds)
            )
        ):
            return False
        mid = book.mid_price()
        if not self.config.maker_min_probability <= mid <= 1.0 - self.config.maker_min_probability:
            return False
        return min(book.depth_usdc("BUY"), book.depth_usdc("SELL")) >= self.config.maker_min_book_depth_usdc

    def _health_state(self, health: BookHealth, *, now: datetime) -> HealthState:
        """Map transport facts to the lifecycle's three-state safety model.

        A short feed interruption makes new decisions unknowable, but it does
        not instantly prove that a previously post-only order became unsafe.
        Such orders are frozen while their last trustworthy two-sided book is
        inside the existing staleness budget.  Once that bounded evidence is
        gone, cancellation is mandatory.
        """

        if health.ready:
            return HealthState.HEALTHY
        # Live has no redundant price source in this process.  A disconnected
        # public feed therefore cannot justify leaving executable stale quotes
        # exposed, even if the last local book is still inside its wall-clock
        # TTL.  Shadow may freeze briefly because it has no venue exposure.
        if self.config.mode is ExecutionMode.LIVE:
            return HealthState.UNRECOVERABLE
        book = self.book_manager.book(health.token_id)
        if book is None or not book.is_two_sided():
            return HealthState.UNRECOVERABLE
        timestamps = [value for value in (health.last_update_at, health.snapshot_at) if value]
        for value in timestamps:
            try:
                if (now - parse_utc(value)).total_seconds() <= self.config.maker_book_stale_seconds:
                    return HealthState.SUSPECT
            except ValueError:
                continue
        return HealthState.UNRECOVERABLE

    def _market_state(self, token_id: str) -> tuple[list[float], float, float]:
        now = utc_now()
        cutoff = now - timedelta(seconds=_MARKET_TRADE_WINDOW_SECONDS)
        rows = [row for row in self._trade_history.get(token_id, []) if row[3] >= cutoff]
        prices = [row[0] for row in rows]
        buy = sum(row[2] for row in rows if row[1] == "BUY")
        sell = sum(row[2] for row in rows if row[1] == "SELL")
        toxicity = abs(buy - sell) / (buy + sell) if buy + sell > 0 else 0.0
        # Cold-start conservatism belongs in the explicit spread and toxicity
        # terms. A low k would mechanically produce unusably wide 10c quotes.
        arrival_sensitivity = max(80.0, min(300.0, 80.0 + 4.0 * len(rows)))
        return prices, toxicity, arrival_sensitivity

    def _sweep_shadow_gap_orders(
        self,
        token_health: Mapping[str, BookHealth],
    ) -> tuple[int, int]:
        """Censor every cross-epoch Shadow order before ranking/orphan cleanup."""

        if self.config.mode is not ExecutionMode.SHADOW:
            return 0, 0
        canceled = errors = 0
        for order in self._active_orders():
            token_id = str(order["token_id"])
            health = token_health.get(token_id)
            if health is None or not health.ready:
                continue
            try:
                metadata = json.loads(str(order.get("metadata_json") or "{}"))
            except (TypeError, json.JSONDecodeError):
                metadata = {}
            pinned = str(metadata.get("quote_intent_watermark") or "unavailable")
            current = stable_id("maker_quote_watermark", {
                "token_id": token_id,
                "connection_epoch": health.connection_epoch,
                "data_quality_version": self.config.maker_evidence_version,
            })
            if pinned == current:
                continue
            ok = self._cancel_one(order, reason="token market feed gap")
            canceled += int(ok)
            errors += int(not ok)
        return canceled, errors

    def _research_reentry_allowed(
        self,
        token_id: str,
        *,
        side: str,
        price: float,
        tick: float,
        queue_ahead: float,
        flow: QueueFlowEvidence,
    ) -> bool:
        """Allow a suppressed research lane only after material improvement."""

        conn = self.db.connect_read_only()
        try:
            row = conn.execute(
                """SELECT e.details_json FROM maker_order_event e
                     JOIN maker_order o ON o.order_id=e.order_id
                    WHERE o.mode=? AND o.strategy_version=?
                      AND o.data_quality_version=? AND o.token_id=?
                      AND e.reason='research exploration lease expired'
                      AND json_extract(e.details_json,'$.research_suppression') IS NOT NULL
                    ORDER BY e.occurred_at DESC LIMIT 1""",
                (
                    self.config.mode.value,
                    self.config.maker_strategy_version,
                    self.config.maker_evidence_version,
                    token_id,
                ),
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            return True
        try:
            baseline = json.loads(str(row["details_json"] or "{}"))["research_suppression"]
            baseline_queue = max(0.0, float(baseline["queue_ahead_shares"]))
            baseline_price = float(baseline["price"])
            baseline_flow = max(0.0, float(baseline["same_price_rate_per_second"]))
            baseline_side = str(baseline["side"])
        except (KeyError, TypeError, ValueError, json.JSONDecodeError):
            return False
        current_flow = (
            sum(flow.same_price_volume_blocks)
            / max(1.0, len(flow.same_price_volume_blocks) * flow.block_seconds)
        )
        return bool(
            side != baseline_side
            or abs(price - baseline_price) >= 2.0 * tick - 1e-12
            or (
                baseline_queue > 0
                and queue_ahead <= baseline_queue * 0.5
            )
            or (
                current_flow > 0
                and current_flow >= max(2.0 * baseline_flow, baseline_flow + 1e-12)
            )
        )

    def _market_statistics(
        self,
        market: TargetMarket,
        token_id: str,
        book: OrderBook,
        *,
        bid_price: float,
        bid_size: float,
        arrival_rate: float = 0.0,
    ) -> MakerMarketStatistics:
        mid = book.mid_price()
        if hasattr(self, "_trade_history") and hasattr(self, "_mid_history"):
            queue_ahead = self._queue_at_price(book, "BUY", bid_price)
            markouts, markout_count, markout_stderr = self._maker_markout_evidence(
                token_id,
                maker_side="BUY",
                candidate_price=bid_price,
                category=market.category,
                market_phase=market.phase_decision.phase.value,
                spread_cents=book.spread() * 100.0,
                queue_ahead_shares=queue_ahead,
                book_depth_usdc=min(book.depth_usdc("BUY"), book.depth_usdc("SELL")),
            )
            compatible_arrival = self._compatible_trade_arrival_rate(
                token_id,
                taker_side="SELL",
            )
        else:
            markouts = self._maker_markouts(
                token_id, maker_side="BUY", candidate_price=bid_price,
            )
            markout_count, markout_stderr = 0, None
            compatible_arrival = arrival_rate
        markout_1s, markout_10s, markout_60s = markouts
        return MakerMarketStatistics(
            trade_arrival_rate_per_minute=compatible_arrival,
            queue_ahead_shares=self._queue_at_price(book, "BUY", bid_price),
            quoted_size_shares=bid_size,
            order_notional_usdc=bid_price * bid_size,
            book_depth_usdc=min(book.depth_usdc("BUY"), book.depth_usdc("SELL")),
            # A long token exits by selling into resting bids (the BUY book).
            exit_depth_usdc=book.depth_usdc("BUY"),
            quote_distance_from_mid_cents=abs(mid - bid_price) * 100.0,
            maker_markout_1s=markout_1s,
            maker_markout_10s=markout_10s,
            maker_markout_60s=markout_60s,
            markout_sample_count=markout_count,
            maker_markout_stderr=markout_stderr,
            quote_horizon_seconds=float(self.config.maker_requote_interval_seconds),
            exit_half_spread_cents=max(0.0, mid - book.best_bid().price) * 100.0,
        )

    def _cached_markout_60s(self, token_id: str) -> float | None:
        rows = self._fill_markout_cache.get(token_id, {}).get("BUY", {}).get(60, [])
        if len(rows) < self._economics.policy.min_ev_samples:
            return None
        return sum(signed for signed, _ in rows) / len(rows)

    def _cached_markout_60s_by_side(
        self, token_id: str, side: str,
    ) -> float | None:
        rows = self._fill_markout_cache.get(token_id, {}).get(side.upper(), {}).get(60, [])
        if len(rows) < self._economics.policy.min_ev_samples:
            return None
        return sum(signed for signed, _ in rows) / len(rows)

    def _compatible_trade_arrival_rate(self, token_id: str, *, taker_side: str) -> float:
        now = utc_now()
        cutoff = now - timedelta(seconds=_MARKET_TRADE_WINDOW_SECONDS)
        rows = [
            row for row in self._trade_history.get(token_id, [])
            if row[1] == taker_side.upper() and row[3] >= cutoff
        ]
        if not rows:
            return 0.0
        observed_seconds = max(60.0, (now - min(row[3] for row in rows)).total_seconds())
        return len(rows) * 60.0 / observed_seconds

    def _remember_mid(self, token_id: str, observed_at: datetime) -> None:
        book = self.book_manager.book(token_id)
        if book is None or not book.is_two_sided():
            return
        rows = self._mid_history.setdefault(token_id, [])
        mid = book.mid_price()
        if rows and observed_at < rows[-1][0]:
            return
        # A markout is an observation at a horizon, not merely a price-change
        # event.  Dropping unchanged mids creates artificial gaps (for example
        # a 60s markout can exist while 10s is missing).  Mirror the persisted
        # state plane and retain one latest observation per token/second.
        if rows and int(rows[-1][0].timestamp()) == int(observed_at.timestamp()):
            rows[-1] = (observed_at, mid)
        else:
            rows.append((observed_at, mid))
        cutoff = utc_now() - timedelta(
            seconds=_MARKET_TRADE_WINDOW_SECONDS + _MARKET_HISTORY_MARGIN_SECONDS,
        )
        rows[:] = [row for row in rows if row[0] >= cutoff]

    def _maker_markouts(
        self,
        token_id: str,
        *,
        maker_side: str,
        candidate_price: float | None = None,
    ) -> tuple[float | None, float | None, float | None]:
        return self._maker_markout_evidence(
            token_id, maker_side=maker_side, candidate_price=candidate_price,
        )[0]

    @staticmethod
    def _markout_price_decile(price: float) -> int:
        return min(9, max(0, int(math.floor(float(price) * 10.0))))

    def _markout_rows(
        self,
        token_id: str,
        *,
        maker_side: str,
        horizon: int,
        candidate_price: float | None,
        category: str = "",
        market_phase: str = "",
        spread_cents: float | None = None,
        queue_ahead_shares: float | None = None,
        book_depth_usdc: float | None = None,
    ) -> list[tuple[float, float]]:
        side = maker_side.upper()
        exact = self._fill_markout_cache.get(token_id, {}).get(side, {}).get(horizon, [])
        minimum = self._economics.policy.min_ev_samples if hasattr(self, "_economics") else 30
        artifact_id = str(
            getattr(getattr(self, "config", None), "maker_markout_model_artifact_id", "")
        )
        if (
            not artifact_id
            or len(exact) >= minimum
            or candidate_price is None
        ):
            return list(exact)
        price_decile = self._markout_price_decile(candidate_price)
        keys: list[tuple[object, ...]] = []
        if category and market_phase and spread_cents is not None:
            keys.append((
                "full", side, category.lower(), market_phase.upper(), price_decile,
                self._spread_bucket(spread_cents),
                self._magnitude_bucket(queue_ahead_shares),
                self._magnitude_bucket(book_depth_usdc),
            ))
        if market_phase:
            keys.append(("phase_price", side, market_phase.upper(), price_decile))
        keys.append(("price", side, price_decile))
        for key in keys:
            rows = self._fill_markout_strata.get(key, {}).get(horizon, [])
            if len(rows) >= minimum:
                return list(rows)
        return []

    @staticmethod
    def _spread_bucket(spread_cents: float | None) -> int:
        return min(10, max(0, int(math.floor(max(0.0, float(spread_cents or 0.0)) / 2.0))))

    @staticmethod
    def _magnitude_bucket(value: float | None) -> int:
        number = max(0.0, float(value or 0.0))
        return 0 if number <= 0 else min(20, 1 + int(math.floor(math.log2(number))))

    def _maker_markout_evidence(
        self,
        token_id: str,
        *,
        maker_side: str,
        candidate_price: float | None = None,
        category: str = "",
        market_phase: str = "",
        spread_cents: float | None = None,
        queue_ahead_shares: float | None = None,
        book_depth_usdc: float | None = None,
    ) -> tuple[tuple[float | None, float | None, float | None], int, float | None]:
        # Evidence is projected from actual maker Fill prices, never from all
        # compatible public trades.  The cache contains side-normalized values
        # and therefore does not need another maker-side transformation here.
        samples_by_horizon = [
            [
                signed
                for signed, _historical_price in self._markout_rows(
                    token_id, maker_side=maker_side, horizon=horizon,
                    candidate_price=candidate_price,
                    category=category, market_phase=market_phase,
                    spread_cents=spread_cents,
                    queue_ahead_shares=queue_ahead_shares,
                    book_depth_usdc=book_depth_usdc,
                )
            ]
            for horizon in (1, 10, 60)
        ]
        values = [sum(samples) / len(samples) if samples else None for samples in samples_by_horizon]
        terminal_samples = samples_by_horizon[-1]
        stderr = (
            statistics.stdev(terminal_samples) / math.sqrt(len(terminal_samples))
            if len(terminal_samples) >= 2 else None
        )
        return (values[0], values[1], values[2]), len(terminal_samples), stderr

    def _project_fill_markouts(self, now: datetime) -> None:
        since = now - timedelta(seconds=_MARKET_TRADE_WINDOW_SECONDS + _MARKET_HISTORY_MARGIN_SECONDS)
        fills = self.store.recent_fills(
            self.config.mode,
            strategy_version=self.config.maker_strategy_version,
            data_quality_version=self.config.maker_evidence_version,
            since=since,
        )
        existing_rows = self.store.recent_fill_markouts(
            self.config.mode,
            strategy_version=self.config.maker_strategy_version,
            data_quality_version=self.config.maker_evidence_version,
            since=since,
        )
        existing = {
            (str(row["fill_id"]), int(row["horizon_seconds"]))
            for row in existing_rows
            if str(row["projector_version"]) == _FILL_MARKOUT_PROJECTOR
        }
        for fill in fills:
            occurred_at = parse_utc(str(fill["occurred_at"]))
            mids = self._mid_history.get(str(fill["token_id"]), [])
            for horizon in _FILL_MARKOUT_HORIZONS:
                key = (str(fill["fill_id"]), horizon)
                if key in existing:
                    continue
                target = occurred_at + timedelta(seconds=horizon)
                if now < target:
                    continue
                deadline = target + timedelta(seconds=max(2.0, horizon * 0.25))
                future = next(((at, mid) for at, mid in mids if target <= at <= deadline), None)
                if future is not None:
                    observed_at, reference_mid = future
                    self.store.record_fill_markout(
                        str(fill["fill_id"]),
                        horizon_seconds=horizon,
                        observed_at=observed_at,
                        reference_mid=reference_mid,
                        feed_complete=True,
                        projector_version=_FILL_MARKOUT_PROJECTOR,
                    )
                    existing.add(key)
                elif now > deadline:
                    self.store.record_fill_markout(
                        str(fill["fill_id"]),
                        horizon_seconds=horizon,
                        observed_at=now,
                        reference_mid=None,
                        feed_complete=False,
                        censored_reason="healthy two-sided mid is unavailable at the markout horizon",
                        projector_version=_FILL_MARKOUT_PROJECTOR,
                    )
                    existing.add(key)
        self._refresh_fill_markout_cache(
            now - timedelta(days=_MARKOUT_MODEL_WINDOW_DAYS),
        )

    def _refresh_fill_markout_cache(self, since: datetime) -> None:
        artifact_id = self.config.maker_markout_model_artifact_id.strip()
        if artifact_id:
            manifest, rows = self.store.load_markout_model_artifact(artifact_id)
            if (
                str(manifest["source_mode"]) != ExecutionMode.SHADOW.value
                or str(manifest["strategy_version"]) != self.config.maker_strategy_version
                or str(manifest["data_quality_version"])
                != self.config.maker_markout_model_evidence_version
                or str(manifest["model_schema"])
                != "side-price-decile-hierarchical-v1"
            ):
                raise RuntimeError("configured markout model artifact identity mismatch")
        else:
            rows = self.store.recent_fill_markouts(
                self.config.mode,
                strategy_version=self.config.maker_strategy_version,
                data_quality_version=self.config.maker_evidence_version,
                since=since,
            )
        cache: dict[str, dict[str, dict[int, list[tuple[float, float]]]]] = {}
        strata: dict[tuple[object, ...], dict[int, list[tuple[float, float]]]] = {}
        for row in rows:
            if not int(row["feed_complete"]) or row["signed_markout"] is None:
                continue
            side = str(row["side"]).upper()
            horizon = int(row["horizon_seconds"])
            sample = (float(row["signed_markout"]), float(row["fill_price"]))
            cache.setdefault(str(row["token_id"]), {}).setdefault(
                side, {},
            ).setdefault(horizon, []).append(sample)
            price_decile = self._markout_price_decile(float(row["fill_price"]))
            category = str(row.get("category") or "unknown").lower()
            phase = str(row.get("market_phase") or "unknown").upper()
            keys = (
                (
                    "full", side, category, phase, price_decile,
                    self._spread_bucket(float(row.get("spread_cents") or 0.0)),
                    self._magnitude_bucket(float(row.get("queue_ahead_shares") or 0.0)),
                    self._magnitude_bucket(float(row.get("book_depth_usdc") or 0.0)),
                ),
                ("phase_price", side, phase, price_decile),
                ("price", side, price_decile),
            )
            for key in keys:
                strata.setdefault(key, {}).setdefault(horizon, []).append(sample)
        self._fill_markout_cache = cache
        self._fill_markout_strata = strata

    @staticmethod
    def _forward_evidence_complete(economics, statistics: MakerMarketStatistics) -> bool:
        missing = set(economics.missing_fields)
        return bool(
            statistics.trade_arrival_rate_per_minute is not None
            and statistics.trade_arrival_rate_per_minute > 0
            and economics.evidence_ratio >= _MIN_FORWARD_EVIDENCE_RATIO
            and missing.issubset(_OPTIONAL_FORWARD_FIELDS)
        )

    def _buy_score_allowed(self, economics, statistics: MakerMarketStatistics) -> bool:
        complete_forward_evidence = self._forward_evidence_complete(economics, statistics)
        production_allowed = bool(
            economics.economically_eligible
            and complete_forward_evidence
            and bool(getattr(economics, "expected_value_eligible", False))
        )
        if self.config.mode is ExecutionMode.LIVE:
            return production_allowed
        research_allowed = bool(
            self.config.mode is ExecutionMode.SHADOW
            and self.config.maker_research_enabled
            and (
                complete_forward_evidence
                or self._shadow_bootstrap_evidence_complete(economics, statistics)
            )
            and economics.score >= self.config.maker_min_research_score
        )
        research_cold_start = bool(
            self.config.mode is ExecutionMode.SHADOW
            and self.config.maker_research_enabled
            and self.config.research_ticket_usdc > 0
            and economics.evidence_ratio < _MIN_FORWARD_EVIDENCE_RATIO
        )
        return production_allowed or research_allowed or research_cold_start

    @staticmethod
    def _shadow_bootstrap_evidence_complete(
        economics,
        statistics: MakerMarketStatistics,
    ) -> bool:
        """Break the actual-Fill markout cold-start loop in Shadow only."""
        missing = set(economics.missing_fields)
        return bool(
            statistics.trade_arrival_rate_per_minute is not None
            and statistics.trade_arrival_rate_per_minute > 0
            and missing
            and missing.issubset(_BOOTSTRAP_MISSING_FIELDS)
        )

    def _queue_at_price(self, book: OrderBook, side: str, price: float) -> float:
        levels = book.bids if side == "BUY" else book.asks
        return sum(level.size for level in levels if abs(level.price - price) <= book.tick_size / 2) * self.config.maker_shadow_queue_fraction

    @staticmethod
    def _aligned_price(value: float, tick: float, *, upward: bool = False) -> float:
        ticks = math.ceil((value - 1e-12) / tick) if upward else math.floor((value + 1e-12) / tick)
        return round(ticks * tick, 12)

    def _quote_intent(
        self,
        *,
        market: TargetMarket,
        token_id: str,
        complement: str,
        side: str,
        price: float,
        size: float,
        maximum_notional_usdc: float | None,
        purpose: str,
        expected_ev_lcb: float | None,
        production_evidence_complete: bool,
        phase: MarketPhase,
        condition_risk_permitted: bool,
        portfolio_risk_permitted: bool,
        health: BookHealth,
        book: OrderBook,
        inventory_shares: float,
        now: datetime,
    ) -> QuoteIntent:
        """Translate a condition plan into a durable price/size mandate."""

        tick = book.tick_size
        preferred = self._aligned_price(price, tick)
        incentive_width = max(0.0, float(market.max_incentive_spread)) / 100.0
        allowed_width = max(
            tick,
            min(book.spread(), incentive_width if incentive_width > 0 else tick),
        )
        if side == "BUY":
            minimum = max(tick, self._aligned_price(preferred - allowed_width, tick, upward=True))
            best_ask = book.best_ask()
            post_only_ceiling = (
                self._aligned_price(best_ask.price - tick, tick)
                if best_ask is not None else preferred
            )
            maximum = min(1.0 - tick, max(preferred, post_only_ceiling))
            maximum_size = max(size, self.config.maker_order_size_usdc / minimum)
        else:
            best_bid = book.best_bid()
            post_only_floor = (
                self._aligned_price(best_bid.price + tick, tick, upward=True)
                if best_bid is not None else preferred
            )
            minimum = max(tick, min(preferred, post_only_floor))
            maximum = min(1.0 - tick, self._aligned_price(preferred + allowed_width, tick))
            maximum_size = max(size, inventory_shares)
        minimum = round(minimum, 12)
        maximum = round(max(minimum, maximum), 12)

        if side == "SELL":
            quote_purpose = QuotePurpose.EXIT
        elif phase is MarketPhase.REDUCE_ONLY or purpose == "risk_reduce_pair":
            quote_purpose = QuotePurpose.RISK_REDUCING_BUY
        elif production_evidence_complete:
            quote_purpose = QuotePurpose.ENTRY
        else:
            if not self.config.maker_research_enabled:
                raise ValueError(
                    "research authorization is disabled for this evidence generation"
                )
            quote_purpose = QuotePurpose.RESEARCH_ENTRY

        candidates: list[datetime] = []
        for raw in (market.risk_cutoff, market.end_date):
            if not raw:
                continue
            try:
                candidate = parse_utc(raw)
            except ValueError:
                continue
            if candidate > now:
                candidates.append(candidate)
        authorization_horizon = now + timedelta(
            seconds=max(
                self.config.maker_book_stale_seconds,
                self.config.maker_requote_interval_seconds * 3,
            )
        )
        valid_until = min([authorization_horizon, *candidates])
        watermark_identity = stable_id("maker_quote_watermark", {
            "token_id": token_id,
            "connection_epoch": health.connection_epoch,
            "data_quality_version": self.config.maker_evidence_version,
        })
        return QuoteIntent(
            market_id=market.market_id,
            event_id=market.event_id or market.market_id,
            token_id=token_id,
            complement_token_id=complement,
            side=side,
            purpose=quote_purpose,
            price_range=PriceTickRange(minimum, maximum, tick),
            minimum_remaining_size=min(
                size,
                max(1.0, self.config.clob_min_order_usdc / preferred),
            ),
            target_remaining_size=size,
            maximum_remaining_size=maximum_size,
            expected_net_ev_lcb_usdc=float(expected_ev_lcb or 0.0),
            condition_risk_permitted=condition_risk_permitted,
            portfolio_risk_permitted=portfolio_risk_permitted,
            market_phase=phase,
            issued_at=now,
            valid_until=valid_until,
            strategy_version=self.config.maker_strategy_version,
            evidence_version=self.config.maker_evidence_version,
            watermark_identity=watermark_identity,
            placement_price=preferred,
            maximum_notional_usdc=(
                maximum_notional_usdc if side == "BUY" else None
            ),
        )

    def _queue_flow_evidence(
        self,
        token_id: str,
        *,
        side: str,
        price: float,
        tick: float,
        now: datetime,
        connection_epoch: str = "",
    ) -> QueueFlowEvidence:
        block_seconds = 60.0
        minimum_blocks = 12
        requested_start = now - timedelta(seconds=block_seconds * minimum_blocks)
        try:
            epoch = parse_utc(connection_epoch) if connection_epoch else now
        except ValueError:
            epoch = now
        observation_start = max(requested_start, epoch)
        completed_blocks = min(
            minimum_blocks,
            max(0, int((now - observation_start).total_seconds() // block_seconds)),
        )
        start = now - timedelta(seconds=block_seconds * completed_blocks)
        same_price = [0.0 for _ in range(completed_blocks)]
        strictly_through = 0
        for trade_price, taker_side, shares, occurred_at in self._trade_history.get(token_id, ()):
            if occurred_at < start or occurred_at > now:
                continue
            compatible_side = (
                side == "BUY" and taker_side == "SELL"
            ) or (
                side == "SELL" and taker_side == "BUY"
            )
            if not compatible_side:
                continue
            if not same_price:
                continue
            index = min(
                completed_blocks - 1,
                max(0, int((occurred_at - start).total_seconds() // block_seconds)),
            )
            if abs(trade_price - price) <= tick / 2.0:
                same_price[index] += shares
            elif (side == "BUY" and trade_price < price) or (
                side == "SELL" and trade_price > price
            ):
                strictly_through += 1
        observed_seconds = block_seconds * completed_blocks
        # A one-sided normal approximation intentionally collapses sparse
        # through-flow to zero.  The point MLE is never treated as a lower
        # confidence bound.
        through_lcb_count = max(
            0.0,
            strictly_through - self.config.one_sided_z * math.sqrt(strictly_through),
        )
        return QueueFlowEvidence(
            same_price_volume_blocks=tuple(same_price),
            block_seconds=block_seconds,
            strictly_through_rate_per_second=(
                through_lcb_count / observed_seconds if observed_seconds > 0 else 0.0
            ),
            minimum_blocks=minimum_blocks,
        )

    def _order_value_inputs(
        self,
        *,
        token_id: str,
        side: str,
        price: float,
        remaining_size: float,
        queue_ahead: float,
        book: OrderBook,
        statistics: MakerMarketStatistics,
        now: datetime,
        connection_epoch: str = "",
        inventory_risk_delta_usdc: float = 0.0,
        capital_cost_usdc_per_second: float = 0.0,
    ) -> OrderValueInputs:
        queue = max(0.0, float(queue_ahead))
        queue_interval = (
            QueueEstimate(queue, queue)
            if self.config.mode is ExecutionMode.SHADOW
            else QueueEstimate(0.0, queue)
        )
        # BUY value includes the future cost of unwinding acquired inventory.
        # SELL is the unwind itself and must not pay that cost a second time.
        exit_cost = (
            max(0.0, float(statistics.exit_half_spread_cents or 0.0)) / 100.0
            if side == "BUY" else 0.0
        )
        markout_rows = self._markout_rows(
            token_id, maker_side=side, horizon=60, candidate_price=price,
        )
        # Markout is already a side-normalized *relative* move from the fill.
        # Historical absolute probability levels are not portable fair values;
        # adding historical_fill-candidate would create fictitious mean
        # reversion, especially across tokens.
        adjusted_markouts = [signed for signed, _historical_price in markout_rows]
        markout_mean = (
            sum(adjusted_markouts) / len(adjusted_markouts)
            if adjusted_markouts else 0.0
        )
        if len(adjusted_markouts) >= 2:
            sample_variance = sum(
                (value - markout_mean) ** 2 for value in adjusted_markouts
            ) / (len(adjusted_markouts) - 1)
            markout_stderr = math.sqrt(sample_variance / len(adjusted_markouts))
        else:
            markout_stderr = 0.0
        return OrderValueInputs(
            price=price,
            remaining_shares=remaining_size,
            queue=queue_interval,
            horizon_seconds=float(_MARKET_TRADE_WINDOW_SECONDS),
            gross_edge_per_share=-exit_cost,
            markout_mean_per_share=markout_mean,
            markout_stderr_per_share=markout_stderr,
            markout_sample_count=len(adjusted_markouts),
            inventory_risk_delta_usdc=inventory_risk_delta_usdc,
            capital_cost_usdc_per_second=capital_cost_usdc_per_second,
            flow=self._queue_flow_evidence(
                token_id, side=side, price=price, tick=book.tick_size, now=now,
                connection_epoch=connection_epoch,
            ),
            minimum_markout_samples=self._economics.policy.min_ev_samples,
            one_sided_z=self.config.one_sided_z,
        )

    def _reconcile_quote_intents(
        self,
        *,
        market: TargetMarket,
        token_id: str,
        intents: Sequence[QuoteIntent],
        book: OrderBook,
        statistics: MakerMarketStatistics,
        health: BookHealth,
        now: datetime,
        risk_delta_by_side: Mapping[str, float] | None = None,
        capital_cost_usdc_per_second: float = 0.0,
        allow_pinned_buy_intent: bool = False,
    ) -> tuple[set[str], dict[str, str], int, int, list[dict[str, Any]]]:
        """Apply the single queue-aware lifecycle authority for one token."""

        by_side = {intent.side: intent for intent in intents}
        side_risk = dict(risk_delta_by_side or {})
        kept: set[str] = set()
        add: dict[str, str] = {}
        canceled = errors = 0
        diagnostics: list[dict[str, Any]] = []
        seen: set[str] = set()
        for order in self._active_orders(token_id):
            side = str(order["side"])
            intent = by_side.get(side)
            try:
                order_metadata = json.loads(str(order.get("metadata_json") or "{}"))
            except (TypeError, json.JSONDecodeError):
                order_metadata = {}
            pinned_watermark = str(order_metadata.get("quote_intent_watermark") or "unavailable")
            current_watermark = stable_id("maker_quote_watermark", {
                "token_id": token_id,
                "connection_epoch": health.connection_epoch,
                "data_quality_version": self.config.maker_evidence_version,
            })
            if (
                self.config.mode is ExecutionMode.SHADOW
                and pinned_watermark != current_watermark
            ):
                ok = self._cancel_one(order, reason="token market feed gap")
                canceled += int(ok)
                errors += int(not ok)
                seen.add(side)
                diagnostics.append({
                    "order_id": str(order["order_id"]),
                    "side": side,
                    "action": LifecycleAction.CANCEL.value,
                    "reason": "token market feed gap",
                })
                continue
            if intent is None and side == "BUY" and allow_pinned_buy_intent:
                pinned_revision = str(order_metadata.get("quote_intent_revision_id") or "")
                if pinned_revision:
                    intent = self.control_store.quote_intent(pinned_revision)
            remaining = max(0.0, float(order["size"]) - float(order["filled_size"]))
            if remaining <= 0:
                continue
            candidate_values = None
            if intent is not None:
                candidate_values = self._order_value_inputs(
                    token_id=token_id,
                    side=side,
                    price=float(intent.placement_price),
                    remaining_size=intent.target_remaining_size,
                    queue_ahead=self._queue_at_price(
                        book,
                        side,
                        float(intent.placement_price),
                    ),
                    book=book,
                    statistics=statistics,
                    now=now,
                    connection_epoch=health.connection_epoch,
                    inventory_risk_delta_usdc=float(side_risk.get(side, 0.0)),
                    capital_cost_usdc_per_second=capital_cost_usdc_per_second,
                )
            keep_values = self._order_value_inputs(
                token_id=token_id,
                side=side,
                price=float(order["price"]),
                remaining_size=remaining,
                queue_ahead=float(order["queue_ahead"]),
                book=book,
                statistics=statistics,
                now=now,
                connection_epoch=health.connection_epoch,
                inventory_risk_delta_usdc=float(side_risk.get(side, 0.0)),
                capital_cost_usdc_per_second=capital_cost_usdc_per_second,
            )
            if (
                intent is not None
                and intent.purpose is QuotePurpose.RESEARCH_ENTRY
                and parse_utc(str(order["created_at"]))
                <= now - timedelta(seconds=12 * 60)
            ):
                blocks = keep_values.flow.same_price_volume_blocks
                positive_rates = [value / keep_values.flow.block_seconds for value in blocks if value > 0]
                conservative_rate = min(positive_rates) if len(blocks) >= 12 and positive_rates else 0.0
                reach_seconds = (
                    float(order["queue_ahead"]) / conservative_rate
                    if conservative_rate > 0 else math.inf
                )
                lease_expired = (
                    parse_utc(str(order["created_at"]))
                    <= now - timedelta(seconds=_MARKET_TRADE_WINDOW_SECONDS)
                    or (
                        len(blocks) >= 12
                        and reach_seconds > _MARKET_TRADE_WINDOW_SECONDS
                    )
                )
                if lease_expired:
                    ok = self._cancel_one(
                        order,
                        reason="research exploration lease expired",
                        cancellation_details={
                            "research_suppression": {
                                "side": side,
                                "price": float(order["price"]),
                                "queue_ahead_shares": float(order["queue_ahead"]),
                                "same_price_rate_per_second": conservative_rate,
                            },
                        },
                    )
                    canceled += int(ok)
                    errors += int(not ok)
                    seen.add(side)
                    diagnostics.append({
                        "order_id": str(order["order_id"]),
                        "side": side,
                        "action": LifecycleAction.CANCEL.value,
                        "reason": "research exploration lease expired",
                        "queue_reach_seconds": (
                            reach_seconds if math.isfinite(reach_seconds) else None
                        ),
                    })
                    continue
            working_watermark = (
                intent.watermark_identity
                if self.config.mode is ExecutionMode.LIVE and intent is not None
                else pinned_watermark
            )
            working = WorkingMakerOrder(
                market_id=str(order["market_id"]),
                event_id=(intent.event_id if intent is not None else market.event_id or market.market_id),
                token_id=token_id,
                complement_token_id=str(order["complement_token_id"]),
                side=side,
                price=float(order["price"]),
                remaining_size=remaining,
                strategy_version=str(order["strategy_version"]),
                evidence_version=str(order.get("data_quality_version") or ""),
                watermark_identity=working_watermark,
            )
            signal_key = (token_id, side)
            candidate_identity = stable_id("maker_replacement_candidate", {
                "intent_id": intent.intent_id if intent is not None else "",
                "price": candidate_values.price if candidate_values is not None else None,
                "size": (
                    candidate_values.remaining_shares
                    if candidate_values is not None else None
                ),
            })
            result = MakerOrderController.decide(OrderControllerInput(
                observed_at=now,
                health=HealthState.HEALTHY,
                intent=intent,
                working_order=working,
                keep_value_inputs=keep_values,
                replacement_value_inputs=candidate_values,
                venue_state_known=str(order["status"]) != "ACK_UNKNOWN",
                condition_risk_permitted=bool(intent and intent.condition_risk_permitted),
                portfolio_risk_permitted=bool(intent and intent.portfolio_risk_permitted),
                replacement_signal_confirmed=(
                    self._replacement_signals.get(signal_key) == candidate_identity
                ),
                # Queue loss is already represented by keep UCB versus a fresh
                # replacement LCB.  No second fabricated one-tick penalty is
                # charged until measured dispatch-latency evidence exists.
                replacement_cost_usdc=0.0,
                research_allowed=self.config.mode is ExecutionMode.SHADOW,
                research_ticket_usdc=self.config.research_ticket_usdc,
            ))
            if (
                result.values.comparison is not None
                and result.values.comparison.replacement_dominates
            ):
                self._replacement_signals[signal_key] = candidate_identity
            else:
                self._replacement_signals.pop(signal_key, None)
            seen.add(side)
            diagnostics.append({
                "order_id": str(order["order_id"]),
                "side": side,
                "action": result.lifecycle.action.value,
                "reason": result.lifecycle.reason.value,
                "keep_value_lcb_usdc": result.lifecycle.keep_value_lcb,
                "replacement_advantage_lcb_usdc": result.lifecycle.replacement_advantage_lcb,
                "intent_revision_id": result.intent_revision_id,
            })
            if result.lifecycle.action in {LifecycleAction.KEEP, LifecycleAction.FREEZE}:
                kept.add(side)
                signature = (
                    result.lifecycle.action.value,
                    result.lifecycle.reason.value,
                )
                if self.control_store.latest_decision_signature(str(order["order_id"])) != signature:
                    intent_revision_id = None
                    if intent is not None:
                        intent_revision_id = self.control_store.record_quote_intent(
                            mode=self.config.mode,
                            intent=intent,
                            metadata={"source": "maker_worker", "purpose": "control_transition"},
                        )
                    self.control_store.record_decision(
                        mode=self.config.mode,
                        strategy_version=self.config.maker_strategy_version,
                        evidence_version=self.config.maker_evidence_version,
                        state=result.lifecycle_state,
                        decision=result.lifecycle,
                        observed_at=now,
                        intent_revision_id=intent_revision_id,
                        order_id=str(order["order_id"]),
                        details={"controller": "maker-order-controller-v1", "transition_only": True},
                    )
                continue
            if result.lifecycle.action is LifecycleAction.RECONCILE_UNKNOWN:
                kept.add(side)
                errors += 1
                continue
            if result.lifecycle.action is LifecycleAction.ADD:
                # A residual below the venue-executable minimum cannot occupy
                # the lane forever.  Cancel it; the next cycle may add one full
                # executable order without pyramiding exposure.
                ok = self._cancel_one(
                    order, reason="risk: residual size below executable minimum",
                )
                canceled += int(ok)
                errors += int(not ok)
                continue
            result_reason = result.lifecycle.reason.value
            intent_revision_id = None
            if intent is not None:
                intent_revision_id = self.control_store.record_quote_intent(
                    mode=self.config.mode,
                    intent=intent,
                    metadata={"source": "maker_worker", "purpose": "execution_decision"},
                )
            decision_id = self.control_store.record_decision(
                mode=self.config.mode,
                strategy_version=self.config.maker_strategy_version,
                evidence_version=self.config.maker_evidence_version,
                state=result.lifecycle_state,
                decision=result.lifecycle,
                observed_at=now,
                intent_revision_id=intent_revision_id,
                order_id=str(order["order_id"]),
                details={"controller": "maker-order-controller-v1"},
            )
            command_id = self.control_store.create_command(
                decision_id=decision_id,
                command_type=ExecutionCommandType.CANCEL,
                idempotency_key=f"{decision_id}:cancel",
                order_id=str(order["order_id"]),
                payload={"reason": result.lifecycle.reason.value},
                now=now,
            )
            ok = self._cancel_one(
                order,
                reason=(
                    "token market feed gap"
                    if (
                        self.config.mode is ExecutionMode.SHADOW
                        and intent is not None
                        and pinned_watermark != intent.watermark_identity
                    )
                    else result_reason
                ),
                command_id=command_id,
            )
            canceled += int(ok)
            errors += int(not ok)

        for side, intent in by_side.items():
            if side in seen:
                continue
            candidate_price = float(intent.placement_price)
            candidate_values = self._order_value_inputs(
                token_id=token_id,
                side=side,
                price=candidate_price,
                remaining_size=intent.target_remaining_size,
                queue_ahead=self._queue_at_price(book, side, candidate_price),
                book=book,
                statistics=statistics,
                now=now,
                connection_epoch=health.connection_epoch,
                inventory_risk_delta_usdc=float(side_risk.get(side, 0.0)),
                capital_cost_usdc_per_second=capital_cost_usdc_per_second,
            )
            if (
                intent.purpose is QuotePurpose.RESEARCH_ENTRY
                and not self._research_reentry_allowed(
                    token_id,
                    side=side,
                    price=candidate_price,
                    tick=book.tick_size,
                    queue_ahead=candidate_values.queue.upper_shares,
                    flow=candidate_values.flow,
                )
            ):
                diagnostics.append({
                    "side": side,
                    "action": LifecycleAction.FREEZE.value,
                    "reason": "research exploration suppressed until material improvement",
                })
                continue
            live_add_allowed = True
            if self.config.mode is ExecutionMode.LIVE:
                live_add_allowed = self.gate.evaluate(
                    candidate_price * intent.target_remaining_size,
                ).allowed
            result = MakerOrderController.decide(OrderControllerInput(
                observed_at=now,
                health=HealthState.HEALTHY,
                intent=intent,
                working_order=None,
                replacement_value_inputs=candidate_values,
                condition_risk_permitted=intent.condition_risk_permitted,
                portfolio_risk_permitted=intent.portfolio_risk_permitted,
                research_allowed=self.config.mode is ExecutionMode.SHADOW,
                add_allowed=live_add_allowed,
                research_ticket_usdc=self.config.research_ticket_usdc,
            ))
            diagnostics.append({
                "side": side,
                "action": result.lifecycle.action.value,
                "reason": result.lifecycle.reason.value,
                "replacement_value_lcb_usdc": result.lifecycle.replacement_value_lcb,
                "intent_revision_id": result.intent_revision_id,
            })
            if result.lifecycle.action is LifecycleAction.ADD:
                intent_revision_id = self.control_store.record_quote_intent(
                    mode=self.config.mode,
                    intent=intent,
                    metadata={"source": "maker_worker", "purpose": "execution_decision"},
                )
                decision_id = self.control_store.record_decision(
                    mode=self.config.mode,
                    strategy_version=self.config.maker_strategy_version,
                    evidence_version=self.config.maker_evidence_version,
                    state=result.lifecycle_state,
                    decision=result.lifecycle,
                    observed_at=now,
                    intent_revision_id=intent_revision_id,
                    details={"controller": "maker-order-controller-v1"},
                )
                # The immutable SUBMIT command is created only after a prepared
                # maker_order exists, inside _submit.  Returning the decision
                # id keeps the command/order relationship exact and prevents a
                # PENDING command from blocking itself at the Live gate.
                add[side] = decision_id
        return kept, add, canceled, errors, diagnostics

    def _cancel_orders(self, token_id: str, *, reason: str = "requote requested") -> tuple[int, int]:
        canceled = errors = 0
        for order in self._active_orders(token_id):
            ok = self._cancel_one(order, reason=reason)
            canceled += int(ok)
            errors += int(not ok)
        return canceled, errors

    def _cancel_one(
        self,
        order: Mapping[str, Any],
        *,
        reason: str = "requote requested",
        command_id: str = "",
        cancellation_details: Mapping[str, Any] | None = None,
    ) -> bool:
        if not command_id:
            normalized = reason.lower()
            state = OrderLifecycleState(
                health=(
                    HealthState.UNRECOVERABLE
                    if "feed gap" in normalized else HealthState.HEALTHY
                ),
                has_working_order=True,
                venue_state_known=str(order["status"]) != "ACK_UNKNOWN",
                intent=None,
                order_price=float(order["price"]),
                remaining_size=max(
                    1e-12,
                    float(order["size"]) - float(order["filled_size"]),
                ),
                emergency_stop=(
                    "kill switch" in normalized
                    or "shutdown" in normalized
                    or "catalog" in normalized
                ),
                strategy_compatible="version changed" not in normalized,
                evidence_compatible="version changed" not in normalized,
                risk_limit_breached=any(
                    marker in normalized
                    for marker in ("exposure", "risk", "valuation unavailable")
                ),
            )
            decision = decide_order_lifecycle(state)
            order_mode = ExecutionMode(str(order["mode"]))
            decision_id = self.control_store.record_decision(
                mode=order_mode,
                strategy_version=str(order["strategy_version"]),
                evidence_version=str(
                    order.get("data_quality_version") or "legacy-unversioned"
                ),
                state=state,
                decision=decision,
                observed_at=utc_now(),
                order_id=str(order["order_id"]),
                details={"requested_reason": reason, "controller": "hard-safety-adapter-v1"},
            )
            command_type = (
                ExecutionCommandType.RECONCILE
                if decision.action is LifecycleAction.RECONCILE_UNKNOWN
                else ExecutionCommandType.CANCEL
            )
            command_id = self.control_store.create_command(
                decision_id=decision_id,
                command_type=command_type,
                idempotency_key=f"{decision_id}:{command_type.value.lower()}",
                order_id=str(order["order_id"]),
                payload={"reason": reason, "token_id": str(order["token_id"])},
            )
        try:
            if command_id:
                self.control_store.transition_command(
                    command_id, ExecutionCommandStatus.DISPATCHING,
                )
            self.store.transition(
                str(order["order_id"]), "CANCEL_PENDING", reason,
                details=dict(cancellation_details or {}),
            )
            exchange_order_id = str(order.get("exchange_order_id") or "")
            if not exchange_order_id:
                raise RuntimeError(
                    "exact cancel requires exchange_order_id; client id cannot prove venue absence"
                )
            target_order_id = exchange_order_id
            response = self.venue.cancel_order(target_order_id)
            if not self._cancel_is_confirmed(
                response=response,
                target_order_id=target_order_id,
                token_id=str(order["token_id"]),
            ):
                raise RuntimeError("venue did not confirm cancel and order remains open")
            self.store.transition(
                str(order["order_id"]), "CANCELED", reason, details=dict(response)
            )
            if command_id:
                self.control_store.transition_command(
                    command_id, ExecutionCommandStatus.ACKED, response=dict(response),
                )
            return True
        except Exception as exc:
            if command_id:
                try:
                    self.control_store.transition_command(
                        command_id, ExecutionCommandStatus.UNKNOWN, error=str(exc),
                    )
                except Exception:
                    pass
            try:
                self.store.transition(str(order["order_id"]), "ACK_UNKNOWN", "cancel outcome unknown", error=str(exc))
            except Exception:
                pass
            return False

    def _order_evidence_matches(self, order: Mapping[str, Any]) -> bool:
        if str(order["strategy_version"]) != self.config.maker_strategy_version:
            return False
        if str(order.get("data_quality_version") or "") != self.config.maker_evidence_version:
            return False
        try:
            metadata = json.loads(str(order.get("metadata_json") or "{}"))
        except (TypeError, json.JSONDecodeError):
            return False
        return str(metadata.get("evidence_version") or "") == self.config.maker_evidence_version

    def _cancel_stale_strategy_orders(self) -> tuple[int, int]:
        canceled = errors = 0
        for order in self._active_orders():
            if self._order_evidence_matches(order):
                continue
            ok = self._cancel_one(order, reason="strategy or data-quality version changed")
            canceled += int(ok)
            errors += int(not ok)
        return canceled, errors

    def _cancel_orphan_orders(self, allowed_tokens: set[str]) -> tuple[int, int]:
        canceled = errors = 0
        for order in self._active_orders():
            if str(order["token_id"]) in allowed_tokens:
                continue
            one, failed = self._cancel_orders(str(order["token_id"]))
            canceled += one
            errors += failed
        return canceled, errors

    @staticmethod
    def _order_risk(order: Mapping[str, Any]) -> float:
        remaining = max(0.0, float(order["size"]) - float(order["filled_size"]))
        price = float(order["price"])
        # Worker SELL orders are inventory-covered.  They reduce exposure and
        # must never consume the risk budget that is needed to unwind.
        return price * remaining if str(order["side"]) == "BUY" else 0.0

    def _trim_order_exposure(
        self,
        token_priority: Sequence[str],
        *,
        max_order_risk: float | None = None,
    ) -> tuple[float, int, int]:
        priority = {token: index for index, token in enumerate(token_priority)}
        budget = (
            self.config.maker_max_total_exposure_usdc
            if max_order_risk is None
            else max(0.0, float(max_order_risk))
        )
        orders = sorted(
            self._active_orders(),
            key=lambda row: (priority.get(str(row["token_id"]), len(priority)), str(row["side"])),
        )
        kept_risk = 0.0
        canceled = errors = 0
        for order in orders:
            risk = self._order_risk(order)
            if kept_risk + risk <= budget + 1e-9:
                kept_risk += risk
                continue
            ok = self._cancel_one(order)
            canceled += int(ok)
            errors += int(not ok)
            if not ok:
                # A failed cancel is still live exposure.  Keep it reserved so
                # the same cycle cannot allocate its capital to another order.
                kept_risk += risk
        return kept_risk, canceled, errors

    def _global_portfolio_risk_baseline(
        self,
        *,
        inventories: Sequence[Any] | None = None,
        active_orders: Sequence[Mapping[str, Any]] | None = None,
    ) -> GlobalPortfolioRiskBaseline:
        """Reconstruct terminal risk without using health or target filters."""

        inventory_rows = list(inventories) if inventories is not None else self.store.inventories(
            self.config.mode,
            strategy_version=self.config.maker_strategy_version,
            data_quality_version=self.config.maker_evidence_version,
        )
        order_rows = list(active_orders) if active_orders is not None else self._active_orders()
        condition_tokens = self.lifecycle.condition_tokens()
        identity_errors: list[str] = []
        for order in order_rows:
            market_id = str(order["market_id"])
            pair = (str(order["token_id"]), str(order["complement_token_id"]))
            existing = condition_tokens.get(market_id)
            if (
                not market_id
                or not pair[0]
                or not pair[1]
                or pair[0] == pair[1]
                or (existing is not None and set(existing) != set(pair))
            ):
                identity_errors.append(f"active order identity conflict for {market_id or 'unknown'}")
            else:
                condition_tokens[market_id] = pair

        token_market: dict[str, str] = {}
        for market_id, market_tokens in condition_tokens.items():
            if len(market_tokens) != 2 or market_tokens[0] == market_tokens[1]:
                continue
            for token_id in market_tokens:
                previous = token_market.get(token_id)
                if previous is not None and previous != market_id:
                    identity_errors.append(f"token {token_id} maps to multiple conditions")
                else:
                    token_market[token_id] = market_id

        inventory_by_token = {row.token_id: row for row in inventory_rows}
        incumbent_buy_notional: dict[str, float] = {}
        incumbent_buy_shares: dict[str, float] = {}
        for order in order_rows:
            if str(order["side"]) != "BUY":
                continue
            token_id = str(order["token_id"])
            incumbent_buy_notional[token_id] = (
                incumbent_buy_notional.get(token_id, 0.0) + self._order_risk(order)
            )
            incumbent_buy_shares[token_id] = (
                incumbent_buy_shares.get(token_id, 0.0)
                + max(0.0, float(order["size"]) - float(order["filled_size"]))
            )
        risk_tokens = {
            row.token_id
            for row in inventory_rows
            if row.shares > 1e-9 or row.cost_basis_usdc > 1e-9
        } | set(incumbent_buy_notional)
        for token_id in sorted(risk_tokens):
            if token_id not in token_market:
                identity_errors.append(
                    f"risk token {token_id} lacks a durable binary condition identity"
                )

        intents_by_market: dict[str, tuple[ConditionOrderIntent, ...]] = {}
        risk_by_market: dict[str, float] = {}
        risk_reducing_buy_markets: set[str] = set()
        relevant_market_ids = {
            token_market[token_id]
            for token_id in risk_tokens
            if token_id in token_market
        }
        for market_id in sorted(relevant_market_ids):
            market_tokens = condition_tokens.get(market_id, ())
            if len(market_tokens) != 2 or market_tokens[0] == market_tokens[1]:
                identity_errors.append(f"condition {market_id} is not a durable binary condition")
                continue
            states: list[ConditionTokenState] = []
            intents: list[ConditionOrderIntent] = []
            for index, token_id in enumerate(market_tokens):
                complement = market_tokens[1 - index]
                inventory = inventory_by_token.get(token_id)
                states.append(ConditionTokenState(
                    token_id=token_id,
                    complement_token_id=complement,
                    inventory_shares=inventory.shares if inventory is not None else 0.0,
                    inventory_cost_usdc=(
                        inventory.cost_basis_usdc if inventory is not None else 0.0
                    ),
                    bid_price=0.5,
                    bid_size=0.0,
                    ask_price=0.5,
                    ask_size=0.0,
                    buy_allowed=False,
                    sell_allowed=False,
                ))
                shares = incumbent_buy_shares.get(token_id, 0.0)
                notional = incumbent_buy_notional.get(token_id, 0.0)
                if shares > 1e-12 and notional > 0:
                    intents.append(ConditionOrderIntent(
                        token_id=token_id,
                        complement_token_id=complement,
                        side="BUY",
                        price=notional / shares,
                        size=shares,
                        purpose="incumbent_reservation",
                        maximum_notional_usdc=notional,
                    ))
            intents_by_market[market_id] = tuple(intents)
            inventory_risk = ConditionPlanner.risk(market_id, states)
            pending_risk = ConditionPlanner.risk(
                market_id,
                states,
                intents,
            )
            risk_by_market[market_id] = pending_risk.worst_case_loss_usdc
            if intents:
                full_fill_risk = ConditionPlanner._risk_for_filled_subset(
                    market_id,
                    states,
                    intents,
                )
                if (
                    pending_risk.worst_case_loss_usdc
                    <= inventory_risk.worst_case_loss_usdc + 1e-9
                    and full_fill_risk.worst_case_loss_usdc + 1e-9
                    < inventory_risk.worst_case_loss_usdc
                ):
                    risk_reducing_buy_markets.add(market_id)
        return GlobalPortfolioRiskBaseline(
            incumbent_intents_by_market=intents_by_market,
            condition_worst_loss_usdc=risk_by_market,
            total_worst_loss_usdc=sum(risk_by_market.values()),
            identity_errors=tuple(sorted(set(identity_errors))),
            risk_reducing_buy_markets=frozenset(risk_reducing_buy_markets),
        )

    def _apply_global_terminal_risk_guard(
        self,
        *,
        reason: str,
    ) -> tuple[GlobalPortfolioRiskBaseline, int, int, list[dict[str, Any]]]:
        baseline = self._global_portfolio_risk_baseline()
        incomplete = not baseline.complete
        over_limit = (
            baseline.total_worst_loss_usdc
            > self.config.maker_max_portfolio_worst_loss_usdc + 1e-9
        )
        if not incomplete and not over_limit:
            return baseline, 0, 0, []
        details = [{
            "reason": reason,
            "baseline_complete": baseline.complete,
            "portfolio_worst_case_loss_usdc": baseline.total_worst_loss_usdc,
            "portfolio_limit_usdc": self.config.maker_max_portfolio_worst_loss_usdc,
            "identity_errors": list(baseline.identity_errors),
            "risk_reducing_buy_markets": sorted(baseline.risk_reducing_buy_markets),
        }]
        canceled = errors = 0
        for order in self._active_orders():
            if str(order["side"]) != "BUY":
                continue
            if (
                not incomplete
                and str(order["market_id"]) in baseline.risk_reducing_buy_markets
            ):
                continue
            ok = self._cancel_one(order, reason=f"risk: {reason}")
            canceled += int(ok)
            errors += int(not ok)
        return baseline, canceled, errors, details

    def _submission_contract_error(
        self,
        market: TargetMarket,
        intent: QuoteIntent,
        book: OrderBook,
        *,
        price: float,
        size: float,
        observed_at: datetime,
    ) -> str:
        """Validate the complete immutable mandate immediately before mutation."""

        if not intent.issued_at <= observed_at < intent.valid_until:
            return "quote intent is not currently active"
        if not intent.risk_permitted:
            return "quote intent risk permission is absent"
        if intent.strategy_version != self.config.maker_strategy_version:
            return "quote intent strategy version mismatch"
        if intent.evidence_version != self.config.maker_evidence_version:
            return "quote intent evidence version mismatch"
        if market.market_id != intent.market_id:
            return "quote intent market identity mismatch"
        if (market.event_id or market.market_id) != intent.event_id:
            return "quote intent event identity mismatch"
        if (
            intent.token_id not in market.token_ids
            or intent.complement_token_id not in market.token_ids
            or intent.token_id == intent.complement_token_id
        ):
            return "quote intent token identity mismatch"
        if book.token_id != intent.token_id:
            return "order book token identity mismatch"
        if Decimal(str(book.tick_size)) != Decimal(str(intent.price_range.tick_size)):
            return "quote intent and order book tick sizes differ"
        if not intent.price_range.contains(price):
            return "quote intent placement price is invalid"
        if not (
            intent.minimum_remaining_size
            <= size
            <= intent.maximum_remaining_size
        ):
            return "quote intent placement size is invalid"
        notional = price * size
        if size < 1.0 or notional + 1e-9 < self.config.clob_min_order_usdc:
            return "quote intent placement is below the venue minimum"
        if (
            intent.side == "BUY"
            and (
                intent.maximum_notional_usdc is None
                or notional > intent.maximum_notional_usdc + 1e-9
            )
        ):
            return "quote intent BUY notional limit exceeded"
        best_bid = book.best_bid()
        best_ask = book.best_ask()
        if best_bid is None or best_ask is None:
            return "two-sided order book is required for post-only submission"
        candidate = Decimal(str(price))
        if intent.side == "BUY" and candidate >= Decimal(str(best_ask.price)):
            return "post-only BUY would cross the best ask"
        if intent.side == "SELL" and candidate <= Decimal(str(best_bid.price)):
            return "post-only SELL would cross the best bid"
        return ""

    def _submit(
        self,
        market: TargetMarket,
        intent: QuoteIntent,
        book: OrderBook,
        *,
        diagnostics: Mapping[str, Any] | None = None,
        decision_id: str = "",
    ) -> tuple[bool, str]:
        # QuoteIntent is the sole execution authority.  Derive every economic
        # primitive from this exact immutable revision before any order,
        # outbox, reservation, or venue side effect can occur.
        token_id = intent.token_id
        complement = intent.complement_token_id
        side = intent.side
        price = float(intent.placement_price)
        size = intent.placement_size
        contract_error = self._submission_contract_error(
            market, intent, book, price=price, size=size, observed_at=utc_now(),
        )
        if contract_error:
            return False, contract_error

        supplied_diagnostics = dict(diagnostics or {})
        canonical_identity: dict[str, Any] = {
            "quote_intent_id": intent.intent_id,
            "quote_intent_revision_id": intent.revision_id,
            "quote_intent_purpose": intent.purpose.value,
            "quote_intent_price_range": dict(intent.price_range.identity_payload()),
            "quote_intent_watermark": intent.watermark_identity,
        }
        for key, expected in canonical_identity.items():
            if key in supplied_diagnostics and supplied_diagnostics[key] != expected:
                return False, f"quote diagnostics {key} conflicts with immutable intent"
        diagnostics_payload = {**supplied_diagnostics, **canonical_identity}

        # An execution decision is an immutable authorization, not a log line.
        # Verify that this exact ADD decision and evidence partition exist
        # before preparing an order or an outbox command.
        if not decision_id:
            return False, "maker ADD decision is required"
        conn = self.db.connect_read_only()
        try:
            decision_row = conn.execute(
                "SELECT * FROM maker_order_decision WHERE decision_id=?",
                (decision_id,),
            ).fetchone()
            submit_count = int(conn.execute(
                """SELECT COUNT(*) FROM maker_execution_command
                     WHERE decision_id=? AND command_type='SUBMIT'""",
                (decision_id,),
            ).fetchone()[0])
        finally:
            conn.close()
        if decision_row is None:
            return False, "maker ADD decision is missing"
        if (
            str(decision_row["action"]) != LifecycleAction.ADD.value
            or str(decision_row["intent_revision_id"] or "") != intent.revision_id
            or str(decision_row["mode"]) != self.config.mode.value
            or str(decision_row["strategy_version"]) != self.config.maker_strategy_version
            or str(decision_row["evidence_version"]) != self.config.maker_evidence_version
            or str(decision_row["order_id"] or "")
            or submit_count != 0
        ):
            return False, "maker ADD decision does not authorize this quote intent"

        notional = price * size
        arm_id = ""
        if self.config.mode is ExecutionMode.LIVE:
            inventory = self.store.inventory(
                ExecutionMode.LIVE,
                token_id,
                strategy_version=self.config.maker_strategy_version,
                data_quality_version=self.config.maker_evidence_version,
            )
            if side == "SELL":
                size = min(size, max(0.0, inventory.shares))
                notional = price * size
                if (
                    size < intent.minimum_remaining_size
                    or size < 1.0
                    or notional < self.config.clob_min_order_usdc
                ):
                    return False, "insufficient confirmed maker inventory"
            contract_error = self._submission_contract_error(
                market, intent, book, price=price, size=size, observed_at=utc_now(),
            )
            if contract_error:
                return False, contract_error
            decision = self.gate.evaluate(notional)
            if not decision.allowed:
                return False, decision.reason
            arm_id = decision.arm_id
        contract_error = self._submission_contract_error(
            market, intent, book, price=price, size=size, observed_at=utc_now(),
        )
        if contract_error:
            return False, contract_error
        try:
            prepared = self.control_store.prepare_submit(
                decision_id=decision_id,
                mode=self.config.mode,
                intent=intent,
                size=size,
                queue_ahead=self._queue_at_price(book, side, price),
                arm_id=arm_id,
                diagnostics=diagnostics_payload,
            )
        except Exception as exc:
            return False, str(exc)
        order_id = str(prepared["order_id"])
        command_id = str(prepared["command_id"])
        client_order_id = str(prepared["client_order_id"])
        if bool(prepared["replayed"]):
            return False, "maker ADD decision was already prepared"
        dispatch_error = self._submission_contract_error(
            market, intent, book, price=price, size=size, observed_at=utc_now(),
        )
        if dispatch_error:
            self.store.transition(
                order_id,
                "REJECTED",
                "prepared maker order failed final dispatch validation",
                error=dispatch_error,
            )
            self.control_store.transition_command(
                command_id,
                ExecutionCommandStatus.FAILED,
                error=dispatch_error,
            )
            return False, dispatch_error
        reservation_id = ""
        dispatched = False
        try:
            if arm_id:
                reservation_id = self.gate.reserve(arm_id, order_id, notional)
            if command_id:
                self.control_store.transition_command(
                    command_id, ExecutionCommandStatus.DISPATCHING,
                )
            dispatched = True
            response = self.venue.submit_limit(
                token_id=token_id, side=side, price=price, size=size,
                post_only=True, attempt_id=client_order_id,
            )
            exchange_id = str(response.get("order_id") or response.get("orderID") or response.get("id") or "")
            raw = str(response.get("status") or "").upper()
            if raw in {"LIVE", "RESTING"} and exchange_id:
                self.store.transition(order_id, "RESTING", "venue accepted post-only order", exchange_order_id=exchange_id, details=dict(response))
                if reservation_id:
                    self.gate.finalize_reservation(reservation_id)
                if command_id:
                    self.control_store.transition_command(
                        command_id, ExecutionCommandStatus.ACKED, response=dict(response),
                    )
                return True, "ok"
            if reservation_id:
                self.gate.release_reservation(
                    reservation_id=reservation_id,
                    reason="venue rejected prepared maker order",
                )
            self.store.transition(order_id, "REJECTED", "venue rejected order", error=str(response), details=dict(response))
            if command_id:
                self.control_store.transition_command(
                    command_id, ExecutionCommandStatus.ACKED, response=dict(response),
                )
            return False, str(response.get("errorMsg") or raw or "rejected")
        except Exception as exc:
            current_order = next((
                row for row in self._active_orders(token_id)
                if str(row["order_id"]) == order_id
            ), None)
            if current_order is not None:
                target_status = "ACK_UNKNOWN" if dispatched else "REJECTED"
                self.store.transition(
                    order_id,
                    target_status,
                    "submission outcome unknown" if dispatched else "submission pre-dispatch failed",
                    error=str(exc),
                )
            if command_id:
                try:
                    command = self.control_store.command(command_id)
                    if command is not None and str(command["status"]) not in {
                        ExecutionCommandStatus.ACKED.value,
                        ExecutionCommandStatus.FAILED.value,
                    }:
                        self.control_store.transition_command(
                            command_id,
                            (
                                ExecutionCommandStatus.UNKNOWN
                                if dispatched else ExecutionCommandStatus.FAILED
                            ),
                            error=str(exc),
                        )
                except Exception:
                    pass
            if reservation_id and not dispatched:
                try:
                    self.gate.release_reservation(
                        reservation_id=reservation_id,
                        reason="submission failed before venue dispatch",
                    )
                except Exception:
                    LOGGER.exception("failed to release undispatched Live arm reservation")
            return False, str(exc)

    def _kill_switch(self, reason: str) -> None:
        orders = self._active_orders()
        failures: list[str] = []
        for order in orders:
            try:
                if not self._cancel_one(order, reason=f"kill switch: {reason}"):
                    failures.append(str(order["order_id"]))
            except Exception as exc:
                LOGGER.exception("partition-scoped kill-switch cancel failed")
                failures.append(f"{order['order_id']}:{exc}")
        if failures:
            raise RuntimeError(
                "kill switch left unresolved partition orders: " + ",".join(failures)
            )

    def _record_evidence_state(
        self,
        state: str,
        *,
        complete: bool,
        details: Mapping[str, Any] | None = None,
        now: datetime | None = None,
    ) -> None:
        self.store.record_evidence_observation(
            self.config.mode,
            strategy_version=self.config.maker_strategy_version,
            data_quality_version=self.config.maker_evidence_version,
            state=state,
            complete=complete,
            payload=dict(details or {}),
            now=now,
        )

    def _safe_lifetime_metrics(
        self,
        valuation_prices: Mapping[str, float],
        *,
        terminal_prices: Mapping[str, float],
        now: datetime,
    ) -> dict[str, Any]:
        """Keep historical display gaps outside the current evidence gate."""
        try:
            return self.store.lifetime_metrics(
                self.config.mode,
                valuation_prices,
                terminal_prices=terminal_prices,
            )
        except IncompleteMakerValuationError as exc:
            self._record_evidence_state(
                "historical_lifetime_valuation_incomplete",
                complete=False,
                details={"missing_tokens": list(exc.token_ids)},
                now=now,
            )
            return {}

    def run_once(self) -> MakerCycleResult:
        now = utc_now()
        command_details, command_blocked = self._reconcile_unresolved_execution_commands()
        if command_blocked:
            self._record_evidence_state(
                "execution_reconciliation_blocked",
                complete=False,
                details={"commands": command_details},
                now=now,
            )
            return MakerCycleResult(
                iso_utc(now), 0, 0, 0, len(self._active_orders()),
                1, 0.0, command_details, gate_status="blocked",
            )
        _, initial_risk_canceled, initial_risk_errors, initial_risk_details = (
            self._apply_global_terminal_risk_guard(
                reason="global terminal-risk guard ran after command reconciliation and before cycle early returns",
            )
        )
        lifecycle_details, lifecycle_blocked = self._project_market_lifecycle(now)
        lifecycle_details = [*command_details, *initial_risk_details, *lifecycle_details]
        if lifecycle_blocked:
            try:
                self._kill_switch("market lifecycle evidence conflict")
            except Exception:
                pass
            self._record_evidence_state(
                "market_lifecycle_blocked",
                complete=False,
                details={"events": lifecycle_details},
                now=now,
            )
            return MakerCycleResult(
                iso_utc(now), 0, 0, initial_risk_canceled, len(self._active_orders()),
                initial_risk_errors + 1, 0.0,
                lifecycle_details, gate_status="blocked",
            )
        version_canceled, version_errors = self._cancel_stale_strategy_orders()
        version_canceled += initial_risk_canceled
        version_errors += initial_risk_errors
        targets = self._load_targets()
        tokens = [token for market in targets for token in market.token_ids]
        if not targets:
            canceled, errors = version_canceled, version_errors
            for token in {str(row["token_id"]) for row in self._active_orders()}:
                one, failed = self._cancel_orders(token)
                canceled += one
                errors += failed
            self._record_evidence_state(
                "catalog_blocked", complete=False,
                details={"reason": "market catalog missing or no eligible markets"}, now=now,
            )
            return MakerCycleResult(
                iso_utc(now), 0, 0, canceled, len(self._active_orders()),
                errors + 1, 0.0,
                lifecycle_details + [{"reason": "market catalog missing or no eligible markets; all known orders canceled"}],
                gate_status="blocked",
            )
        if len(targets) < self.config.maker_min_markets:
            canceled, failed = self._cancel_orphan_orders(set())
            canceled += version_canceled
            failed += version_errors
            self._record_evidence_state(
                "catalog_under_minimum", complete=False,
                details={"catalog_markets": len(targets)}, now=now,
            )
            return MakerCycleResult(
                iso_utc(now), len(tokens), 0, canceled, len(self._active_orders()),
                failed + 1, 0.0,
                lifecycle_details + [{"reason": f"catalog markets {len(targets)} < required {self.config.maker_min_markets}; all orders canceled"}],
                gate_status="blocked",
            )
        selected_target_count = len(targets)
        self._hydrate_recent_events(set(tokens))
        self._refresh_book_states(set(tokens))
        self._reconcile_books(tokens)
        fills = self._consume_market_events(set(tokens))
        # Project only observations generated by this exact strategy/evidence
        # generation.  Public trades are not substitutes for our fill quality.
        self._project_fill_markouts(now)

        _, pre_risk_canceled, pre_risk_errors, pre_risk_details = (
            self._apply_global_terminal_risk_guard(
                reason="global terminal-risk guard ran before health and target selection",
            )
        )

        token_health = self._token_feed_health(tokens)
        gap_canceled, gap_errors = self._sweep_shadow_gap_orders(token_health)
        ready_targets: list[TargetMarket] = []
        affected_tokens: set[str] = set()
        suspect_tokens: set[str] = set()
        unrecoverable_tokens: set[str] = set()
        health_details: list[dict[str, Any]] = [*lifecycle_details, *pre_risk_details]
        for market in targets:
            unhealthy = [token_health[token] for token in market.token_ids if not token_health[token].ready]
            if not unhealthy:
                ready_targets.append(market)
                continue
            # A binary market is one economic unit.  If either outcome token is
            # unsafe, stop and cancel both sides of that market, not unrelated
            # markets sharing neither token nor shard.
            affected_tokens.update(market.token_ids)
            market_health_states = [
                self._health_state(health, now=now) for health in unhealthy
            ]
            if any(state is HealthState.UNRECOVERABLE for state in market_health_states):
                # A binary condition is one risk unit.  Losing either outcome
                # feed invalidates both quote lanes; never leave a healthy
                # complement exposed as an unprotected half-condition.
                unrecoverable_tokens.update(market.token_ids)
                suspect_tokens.difference_update(market.token_ids)
            else:
                suspect_tokens.update(market.token_ids)
            health_details.append({
                "market_id": market.market_id,
                "reason": "market feed not ready",
                "tokens": [
                    {
                        "token_id": health.token_id,
                        "reason": health.reason,
                        "connection_epoch": health.connection_epoch,
                        "snapshot_at": health.snapshot_at,
                        "gap_open": health.gap_open,
                        "lifecycle_health": self._health_state(health, now=now).value,
                        "rest_reconcile": self._rest_failure_reason.get(health.token_id, ""),
                    }
                    for health in unhealthy
                ],
            })

        canceled = version_canceled + gap_canceled + pre_risk_canceled
        failed = version_errors + gap_errors + pre_risk_errors
        for token_id in sorted(unrecoverable_tokens):
            one, errors = self._cancel_orders(token_id, reason="token market feed gap")
            canceled += one
            failed += errors
        if not ready_targets:
            self._record_evidence_state(
                "feed_blocked", complete=False,
                details={
                    "affected_tokens": sorted(affected_tokens),
                    "frozen_tokens": sorted(suspect_tokens),
                    "canceled_tokens": sorted(unrecoverable_tokens),
                }, now=now,
            )
            return MakerCycleResult(
                iso_utc(now), len(tokens), 0, canceled, len(self._active_orders()),
                failed + 1, 0.0,
                health_details or [{"reason": "no market has a current token snapshot and healthy feed"}],
                fills_recorded=fills,
                gate_status="degraded" if suspect_tokens else "blocked",
            )
        feed_ready_targets = [
            market for market in ready_targets
            if all(self._book_eligible(self.book_manager.book(token)) for token in market.token_ids)
        ]
        quote_plans: dict[tuple[str, str], dict[str, Any]] = {}
        # Existing queue positions are incumbents, not disposable by-products
        # of a score sort.  Inventory remains first priority; among otherwise
        # eligible markets an incumbent keeps its slot until its own economics
        # or safety mandate fails.  This prevents harmless rank jitter from
        # continuously donating queue priority to the venue.
        incumbent_market_ids = {
            str(order["market_id"])
            for order in self._active_orders()
            if self._order_evidence_matches(order)
        }
        ranked_targets: list[tuple[int, float, int, str, TargetMarket]] = []
        for market in feed_ready_targets:
            token_scores = []
            token_evidence: list[dict[str, Any]] = []
            has_inventory = False
            for token_id in market.token_ids:
                book = self.book_manager.book(token_id)
                if book is None:
                    continue
                inventory = self.store.inventory(
                    self.config.mode,
                    token_id,
                    strategy_version=self.config.maker_strategy_version,
                    data_quality_version=self.config.maker_evidence_version,
                )
                has_inventory = has_inventory or inventory.shares > 1e-9
                prices, toxicity, arrival_sensitivity = self._market_state(token_id)
                sigma = estimate_sigma(prices)
                markout_60s = self._cached_markout_60s(token_id)
                markout_60s_buy = self._cached_markout_60s_by_side(token_id, "BUY")
                markout_60s_sell = self._cached_markout_60s_by_side(token_id, "SELL")
                exit_half_spread = max(0.0, book.mid_price() - book.best_bid().price) if book.best_bid() else 0.0
                exit_half_spread_ask = max(0.0, book.best_ask().price - book.mid_price()) if book.best_ask() else 0.0
                quote = self.strategy.quote(
                    book, inventory_shares=inventory.shares,
                    inventory_cost_usdc=inventory.cost_basis_usdc, sigma=sigma,
                    horizon_seconds=self.config.maker_requote_interval_seconds,
                    k=arrival_sensitivity, toxicity=toxicity,
                    markout_60s=markout_60s,
                    exit_half_spread=exit_half_spread,
                    markout_60s_buy=markout_60s_buy,
                    markout_60s_sell=markout_60s_sell,
                    exit_half_spread_buy=exit_half_spread,
                    exit_half_spread_sell=exit_half_spread_ask,
                )
                if quote is None:
                    continue
                statistics = self._market_statistics(
                    market, token_id, book, bid_price=quote.bid_price,
                    bid_size=quote.bid_size,
                )
                economics = self._economics.score(
                    market,
                    statistics,
                    observed_at=now,
                )
                quote_plans[(market.market_id, token_id)] = {
                    "book": book, "inventory": inventory, "quote": quote,
                    "sigma": sigma, "toxicity": toxicity, "economics": economics,
                    "statistics": statistics,
                }
                token_scores.append(economics.score)
                token_evidence.append({
                    "token_id": token_id,
                    "score": economics.score,
                    "economically_eligible": economics.economically_eligible,
                    "forward_evidence_complete": self._forward_evidence_complete(economics, statistics),
                    "buy_allowed": self._buy_score_allowed(economics, statistics),
                    "evidence_ratio": economics.evidence_ratio,
                    "fill_probability": economics.fill_probability,
                    "expected_net_ev_usdc": economics.expected_net_ev_usdc,
                    "expected_net_ev_lcb_usdc": economics.expected_net_ev_lcb_usdc,
                    "expected_value_eligible": economics.expected_value_eligible,
                    "missing_fields": list(economics.missing_fields),
                    "component_scores": dict(economics.component_scores),
                    "reasons": list(economics.reasons),
                })
            if token_scores and (
                has_inventory
                or market.market_id in incumbent_market_ids
                or any(
                    self._buy_score_allowed(
                        quote_plans[(market.market_id, token)]["economics"],
                        quote_plans[(market.market_id, token)]["statistics"],
                    )
                    for token in market.token_ids
                    if (market.market_id, token) in quote_plans
                )
            ):
                incumbent_bonus = 0.0
                if market.market_id in incumbent_market_ids:
                    incumbent_bonus = max(
                        (
                            100.0 * float(plan["book"].tick_size)
                            / max(0.01, float(plan["book"].mid_price()))
                        )
                        for (candidate_market, _token), plan in quote_plans.items()
                        if candidate_market == market.market_id
                    )
                ranked_targets.append((
                    0 if has_inventory else 1,
                    -(max(token_scores) + incumbent_bonus),
                    0 if market.market_id in incumbent_market_ids else 1,
                    market.market_id,
                    market,
                ))
            elif token_scores:
                health_details.append({
                    "market_id": market.market_id,
                    "reason": "market economics below forward-evidence threshold",
                    "scores": [round(value, 3) for value in token_scores],
                    "token_evidence": token_evidence,
                })
        ranked_targets.sort(key=lambda row: row[:4])
        targets = [row[4] for row in ranked_targets[: self.config.maker_max_markets]]
        selected_market_ids = {market.market_id for market in targets}
        excluded_positive_ev = [
            float(plan["economics"].expected_net_ev_lcb_usdc)
            for (market_id, _token), plan in quote_plans.items()
            if market_id not in selected_market_ids
            and plan["economics"].expected_net_ev_lcb_usdc is not None
            and float(plan["economics"].expected_net_ev_lcb_usdc) > 0
        ]
        # Capital opportunity cost is endogenous: the best positive LCB that
        # could not receive a market slot, amortized over this value horizon.
        # No challenger means no fabricated capital charge.
        capital_opportunity_cost_rate = (
            max(excluded_positive_ev) / _MARKET_TRADE_WINDOW_SECONDS
            if excluded_positive_ev else 0.0
        )
        eligible_tokens = {
            token for market in targets for token in market.token_ids
        } | suspect_tokens
        if not targets:
            # Healthy markets with no deployable mandate are canceled, while
            # temporarily suspect orders remain frozen pending reconciliation.
            orphan_canceled, orphan_failed = self._cancel_orphan_orders(suspect_tokens)
            canceled += orphan_canceled
            failed += orphan_failed
            valuation_bids = {
                token: book.best_bid().price
                for token in tokens
                if token_health[token].ready
                and (book := self.book_manager.book(token)) is not None
                and book.best_bid() is not None
            }
            terminal_prices = {
                token: payout.payout_rate for token, payout in self._terminal_payouts.items()
            }
            try:
                metrics = self.store.snapshot_metrics(
                    self.config.mode,
                    valuation_bids,
                    terminal_prices=terminal_prices,
                    strategy_version=self.config.maker_strategy_version,
                    data_quality_version=self.config.maker_evidence_version,
                )
            except IncompleteMakerValuationError as exc:
                self._record_evidence_state(
                    "economic_abstain_valuation_incomplete", complete=False,
                    details={"missing_tokens": list(exc.token_ids)}, now=now,
                )
                metrics = {}
            lifetime_metrics = self._safe_lifetime_metrics(
                valuation_bids, terminal_prices=terminal_prices, now=now,
            )
            return MakerCycleResult(
                iso_utc(now), len(tokens), 0, canceled, len(self._active_orders()),
                failed, 0.0,
                health_details + [{"reason": "no market currently has deployable positive-economics evidence"}],
                fills_recorded=fills,
                gate_status="economic_abstain" if metrics else "blocked",
                metrics=metrics,
                lifetime_metrics=lifetime_metrics,
            )
        submitted = 0
        errors = failed
        orphan_canceled, orphan_errors = self._cancel_orphan_orders(eligible_tokens)
        canceled += orphan_canceled
        errors += orphan_errors
        details: list[dict[str, Any]] = list(health_details)
        # Long inventory is marked at the executable bid, not at a midpoint
        # that cannot necessarily be realized.  Missing valuations are kept
        # local to their condition and never trigger a global kill switch.
        valuation_bids = {
            token: book.best_bid().price
            for token in tokens
            if token_health[token].ready
            and (book := self.book_manager.book(token)) is not None
            and book.best_bid() is not None
        }
        terminal_prices = {
            token: payout.payout_rate for token, payout in self._terminal_payouts.items()
        }
        valuation_prices = {**valuation_bids, **terminal_prices}
        strategy_inventories = self.store.inventories(
            self.config.mode,
            strategy_version=self.config.maker_strategy_version,
            data_quality_version=self.config.maker_evidence_version,
        )
        missing_inventory_prices = [
            inventory.token_id
            for inventory in strategy_inventories
            if inventory.token_id not in valuation_prices
            or (
                inventory.token_id not in terminal_prices
                and not 0 < float(valuation_prices[inventory.token_id]) < 1
            )
            or (
                inventory.token_id in terminal_prices
                and not 0 <= float(valuation_prices[inventory.token_id]) <= 1
            )
        ]
        if missing_inventory_prices:
            for token_id in sorted(missing_inventory_prices):
                one, failed_one = self._cancel_orders(
                    token_id, reason="local inventory valuation unavailable",
                )
                canceled += one
                errors += failed_one
            self._record_evidence_state(
                "inventory_valuation_incomplete", complete=False,
                details={"missing_tokens": sorted(missing_inventory_prices)}, now=now,
            )
            details.append({
                "reason": "strategy inventory lacks a current executable valuation; only affected tokens are quarantined",
                "tokens": sorted(missing_inventory_prices),
            })
        quarantined_markets = {
            market.market_id
            for market in targets
            if set(market.token_ids).intersection(missing_inventory_prices)
        }
        inventory_total = sum(
            max(0.0, inventory.cost_basis_usdc)
            for inventory in strategy_inventories
        )
        committed_notional, trimmed, trim_errors = self._trim_order_exposure(
            [token for market in targets for token in market.token_ids],
            max_order_risk=self.config.maker_max_total_exposure_usdc - inventory_total,
        )
        canceled += trimmed
        errors += trim_errors
        # Existing BUYs already own their lane reservation.  Re-authorizing a
        # compliant incumbent must not consume the same portfolio capacity a
        # second time; only the positive increase over this amount is new risk.
        incumbent_buy_notional: dict[str, float] = {}
        incumbent_buy_shares: dict[str, float] = {}
        for order in self._active_orders():
            if str(order["side"]) != "BUY":
                continue
            token_id = str(order["token_id"])
            incumbent_buy_notional[token_id] = (
                incumbent_buy_notional.get(token_id, 0.0) + self._order_risk(order)
            )
            incumbent_buy_shares[token_id] = (
                incumbent_buy_shares.get(token_id, 0.0)
                + max(0.0, float(order["size"]) - float(order["filled_size"]))
            )
        committed_notional = sum(incumbent_buy_notional.values())
        degraded = bool(
            missing_inventory_prices
            or len(ready_targets) < selected_target_count
            or len(targets) < self.config.maker_min_markets
        )
        if len(targets) < self.config.maker_min_markets:
            details.append({
                "reason": "healthy markets below configured diversification target; unaffected markets remain active",
                "healthy_markets": len(targets),
                "target_markets": self.config.maker_min_markets,
            })
        # Portfolio terminal risk is reconstructed from the complete strategy
        # partition, independent of feed health, economics ranking and target
        # selection.  SUSPECT/ACK_UNKNOWN orders and inactive inventory remain
        # real exposure even when no current quote plan exists.
        active_partition_orders = self._active_orders()
        global_baseline = self._global_portfolio_risk_baseline(
            inventories=strategy_inventories,
            active_orders=active_partition_orders,
        )
        incumbent_intents_by_market = global_baseline.incumbent_intents_by_market
        incumbent_risk_by_market = global_baseline.condition_worst_loss_usdc
        portfolio_worst_case_loss = global_baseline.total_worst_loss_usdc
        portfolio_baseline_incomplete = not global_baseline.complete
        portfolio_operational_restricted = orphan_errors > 0
        portfolio_baseline_over_limit = (
            portfolio_worst_case_loss
            > self.config.maker_max_portfolio_worst_loss_usdc + 1e-9
        )
        portfolio_risk_restricted = (
            portfolio_baseline_incomplete
            or portfolio_baseline_over_limit
            or portfolio_operational_restricted
        )
        if portfolio_risk_restricted:
            details.append({
                "reason": "global terminal-risk baseline is incomplete or over limit; risk-increasing BUY authority revoked",
                "portfolio_worst_case_loss_usdc": portfolio_worst_case_loss,
                "portfolio_limit_usdc": self.config.maker_max_portfolio_worst_loss_usdc,
                "identity_errors": list(global_baseline.identity_errors),
                "orphan_cancel_errors": orphan_errors,
                "risk_reducing_buy_markets": sorted(
                    global_baseline.risk_reducing_buy_markets
                ),
            })
            if portfolio_baseline_incomplete or portfolio_baseline_over_limit:
                for order in active_partition_orders:
                    if str(order["side"]) != "BUY":
                        continue
                    if (
                        not portfolio_baseline_incomplete
                        and str(order["market_id"])
                        in global_baseline.risk_reducing_buy_markets
                    ):
                        continue
                    ok = self._cancel_one(
                        order,
                        reason="risk: global terminal-risk baseline incomplete or over limit",
                    )
                    canceled += int(ok)
                    errors += int(not ok)
        for market in targets:
            state_rows: list[ConditionTokenState] = []
            executability_by_token: dict[str, Any] = {}
            for index, token_id in enumerate(market.token_ids):
                complement = market.token_ids[1 - index]
                plan = quote_plans.get((market.market_id, token_id))
                if plan is None:
                    continue
                book = plan["book"]
                inventory = plan["inventory"]
                quote = plan["quote"]
                sigma = float(plan["sigma"])
                toxicity = float(plan["toxicity"])
                economics = plan["economics"]
                statistics = plan["statistics"]
                free_risk_budget = max(
                    0.0,
                    self.config.maker_max_total_exposure_usdc - inventory_total - committed_notional,
                )
                lane_notional = incumbent_buy_notional.get(token_id, 0.0)
                lane_budget = min(
                    self.config.maker_order_size_usdc,
                    lane_notional + free_risk_budget,
                )
                executable = self._executability.evaluate_two_sided(
                    token_id=token_id,
                    bid_price=quote.bid_price,
                    bid_size=quote.bid_size,
                    ask_price=quote.ask_price,
                    ask_size=quote.ask_size,
                    availability=MakerInventoryAvailability(
                        cash_usdc=lane_budget,
                        token_shares={token_id: max(0.0, inventory.shares)},
                    ),
                    minimum_order_shares=1.0,
                    minimum_order_notional_usdc=self.config.clob_min_order_usdc,
                )
                executability_by_token[token_id] = executable
                state_rows.append(ConditionTokenState(
                    token_id=token_id,
                    complement_token_id=complement,
                    inventory_shares=inventory.shares,
                    inventory_cost_usdc=inventory.cost_basis_usdc,
                    bid_price=quote.bid_price,
                    bid_size=executable.buy.executable_size,
                    ask_price=quote.ask_price,
                    ask_size=executable.sell.executable_size,
                    buy_allowed=(
                        executable.buy.allowed
                        and market.market_id not in quarantined_markets
                        and self._buy_score_allowed(economics, statistics)
                    ),
                    sell_allowed=executable.sell.allowed,
                    expected_net_ev_lcb_usdc=economics.expected_net_ev_lcb_usdc,
                    economics_score=economics.score,
                    buy_notional_budget_usdc=min(
                        self.config.maker_order_size_usdc,
                        lane_budget,
                    ),
                ))
            if len(state_rows) != 2 or market.phase_decision is None:
                for token_id in market.token_ids:
                    one, failed_one = self._cancel_orders(
                        token_id, reason="incomplete condition-level quote plan",
                    )
                    canceled += one
                    errors += failed_one
                details.append({
                    "market_id": market.market_id,
                    "reason": "condition-level quote plan is incomplete",
                })
                degraded = True
                continue
            condition_bootstrap = any(
                (quote_plans[(market.market_id, token)]["statistics"].markout_sample_count or 0)
                < self._economics.policy.min_ev_samples
                for token in market.token_ids
            )
            condition_planner = (
                self.bootstrap_condition_planner
                if self.config.mode is ExecutionMode.SHADOW and condition_bootstrap
                else self.condition_planner
            )
            incumbent_condition_risk = incumbent_risk_by_market.get(market.market_id, 0.0)
            condition_baseline_over_limit = (
                incumbent_condition_risk
                > condition_planner.max_condition_loss_usdc + 1e-9
            )
            planning_phase = market.phase_decision
            if (
                (
                    portfolio_baseline_over_limit
                    or condition_baseline_over_limit
                    or portfolio_operational_restricted
                )
                and planning_phase.phase is MarketPhase.NORMAL
            ):
                planning_phase = replace(
                    planning_phase,
                    phase=MarketPhase.REDUCE_ONLY,
                    reasons=(*planning_phase.reasons, "terminal-risk recovery only"),
                )
            condition_plan = condition_planner.plan(
                market_id=market.market_id,
                event_id=market.event_id,
                phase=planning_phase,
                token_states=state_rows,
                neg_risk=market.neg_risk,
            )
            if portfolio_baseline_incomplete:
                condition_plan = condition_planner.plan(
                    market_id=market.market_id,
                    event_id=market.event_id,
                    phase=planning_phase,
                    token_states=[replace(state, buy_allowed=False) for state in state_rows],
                    neg_risk=market.neg_risk,
                )
            condition_incremental_buy_notional = sum(
                max(
                    0.0,
                    float(intent.maximum_notional_usdc or intent.price * intent.size)
                    - incumbent_buy_notional.get(intent.token_id, 0.0),
                )
                for intent in condition_plan.intents
                if intent.side == "BUY"
            )
            if (
                inventory_total + committed_notional + condition_incremental_buy_notional
                > self.config.maker_max_total_exposure_usdc + 1e-9
            ):
                condition_plan = condition_planner.plan(
                    market_id=market.market_id,
                    event_id=market.event_id,
                    phase=planning_phase,
                    token_states=[replace(state, buy_allowed=False) for state in state_rows],
                    neg_risk=market.neg_risk,
                )
                details.append({
                    "market_id": market.market_id,
                    "reason": "gross capital limit suppressed the whole condition BUY plan",
                    "gross_capital_limit_usdc": self.config.maker_max_total_exposure_usdc,
                })

            incumbent_condition_intents = incumbent_intents_by_market.get(
                market.market_id, (),
            )

            def effective_condition_risk(plan: Any) -> Any:
                planned_buys = tuple(
                    intent for intent in plan.intents if intent.side == "BUY"
                )
                planned_tokens = {intent.token_id for intent in planned_buys}
                effective_buys = (
                    *planned_buys,
                    *(
                        intent for intent in incumbent_condition_intents
                        if intent.token_id not in planned_tokens
                    ),
                )
                return ConditionPlanner.risk(
                    market.market_id,
                    state_rows,
                    effective_buys,
                )

            projected_condition_risk = effective_condition_risk(condition_plan)
            if (
                projected_condition_risk.worst_case_loss_usdc
                > condition_planner.max_condition_loss_usdc + 1e-9
                and projected_condition_risk.worst_case_loss_usdc
                > incumbent_condition_risk + 1e-9
            ):
                condition_plan = condition_planner.plan(
                    market_id=market.market_id,
                    event_id=market.event_id,
                    phase=planning_phase,
                    token_states=[replace(state, buy_allowed=False) for state in state_rows],
                    neg_risk=market.neg_risk,
                )
                projected_condition_risk = effective_condition_risk(condition_plan)
                details.append({
                    "market_id": market.market_id,
                    "reason": "condition terminal risk including incumbent BUYs suppressed new BUY risk",
                    "condition_limit_usdc": condition_planner.max_condition_loss_usdc,
                })
            incremental_portfolio_risk = max(
                0.0,
                projected_condition_risk.worst_case_loss_usdc - incumbent_condition_risk,
            )
            if (
                portfolio_baseline_incomplete
                or (
                    incremental_portfolio_risk > 1e-9
                    and (
                        portfolio_operational_restricted
                        or portfolio_worst_case_loss + incremental_portfolio_risk
                        > self.config.maker_max_portfolio_worst_loss_usdc + 1e-9
                    )
                )
            ):
                condition_plan = condition_planner.plan(
                    market_id=market.market_id,
                    event_id=market.event_id,
                    phase=planning_phase,
                    token_states=[replace(state, buy_allowed=False) for state in state_rows],
                    neg_risk=market.neg_risk,
                )
                details.append({
                    "market_id": market.market_id,
                    "reason": "portfolio terminal worst-case loss limit suppressed new BUY risk",
                    "portfolio_limit_usdc": self.config.maker_max_portfolio_worst_loss_usdc,
                })
                projected_condition_risk = effective_condition_risk(condition_plan)
                incremental_portfolio_risk = max(
                    0.0,
                    projected_condition_risk.worst_case_loss_usdc - incumbent_condition_risk,
                )
            portfolio_worst_case_loss += incremental_portfolio_risk
            condition_risk_delta = (
                projected_condition_risk.worst_case_loss_usdc
                - incumbent_condition_risk
            )
            allow_pinned_buy_intent = (
                not portfolio_baseline_incomplete
                and market.market_id not in quarantined_markets
                and (
                    (
                        not portfolio_baseline_over_limit
                        and not condition_baseline_over_limit
                        and market.phase_decision.phase is MarketPhase.NORMAL
                    )
                    or market.market_id in global_baseline.risk_reducing_buy_markets
                )
            )
            buy_notional_total = sum(
                float(intent.maximum_notional_usdc or intent.price * intent.size)
                for intent in condition_plan.intents
                if intent.side == "BUY"
            )
            intents_by_token: dict[str, list[Any]] = {token: [] for token in market.token_ids}
            for intent in condition_plan.intents:
                intents_by_token[intent.token_id].append(intent)

            for token_id in market.token_ids:
                plan = quote_plans[(market.market_id, token_id)]
                book = plan["book"]
                inventory = plan["inventory"]
                quote = plan["quote"]
                sigma = float(plan["sigma"])
                toxicity = float(plan["toxicity"])
                economics = plan["economics"]
                statistics = plan["statistics"]
                executable = executability_by_token[token_id]
                complement = next(token for token in market.token_ids if token != token_id)
                quote_intents = [
                    self._quote_intent(
                        market=market,
                        token_id=token_id,
                        complement=complement,
                        side=intent.side,
                        price=intent.price,
                        size=intent.size,
                        maximum_notional_usdc=intent.maximum_notional_usdc,
                        purpose=intent.purpose,
                        expected_ev_lcb=economics.expected_net_ev_lcb_usdc,
                        production_evidence_complete=(
                            self._forward_evidence_complete(economics, statistics)
                            and bool(economics.expected_value_eligible)
                            and int(statistics.markout_sample_count or 0)
                            >= self._economics.policy.min_ev_samples
                        ),
                        phase=condition_plan.phase,
                        condition_risk_permitted=(
                            intent.side == "SELL"
                            or projected_condition_risk.worst_case_loss_usdc
                            <= condition_planner.max_condition_loss_usdc + 1e-9
                            or (
                                condition_plan.phase is MarketPhase.REDUCE_ONLY
                                and projected_condition_risk.worst_case_loss_usdc
                                <= incumbent_condition_risk + 1e-9
                            )
                        ),
                        portfolio_risk_permitted=(
                            intent.side == "SELL"
                            or (
                                not portfolio_baseline_incomplete
                                and (
                                    portfolio_worst_case_loss
                                    <= self.config.maker_max_portfolio_worst_loss_usdc + 1e-9
                                    or incremental_portfolio_risk <= 1e-9
                                )
                            )
                        ),
                        health=token_health[token_id],
                        book=book,
                        inventory_shares=inventory.shares,
                        now=now,
                    )
                    for intent in intents_by_token[token_id]
                ]
                risk_delta_by_side: dict[str, float] = {}
                token_buy_notional = sum(
                    float(intent.maximum_notional_usdc or intent.price * intent.size)
                    for intent in intents_by_token[token_id]
                    if intent.side == "BUY"
                )
                if token_buy_notional > 0 and buy_notional_total > 0:
                    risk_delta_by_side["BUY"] = (
                        condition_risk_delta * token_buy_notional / buy_notional_total
                    )
                token_sell_size = sum(
                    intent.size
                    for intent in intents_by_token[token_id]
                    if intent.side == "SELL"
                )
                if token_sell_size > 0 and inventory.shares > 1e-12:
                    risk_delta_by_side["SELL"] = -min(
                        inventory.cost_basis_usdc,
                        inventory.cost_basis_usdc / inventory.shares * token_sell_size,
                    )
                kept, add_sides, old_canceled, old_errors, lifecycle_decisions = (
                    self._reconcile_quote_intents(
                        market=market,
                        token_id=token_id,
                        intents=quote_intents,
                        book=book,
                        statistics=statistics,
                        health=token_health[token_id],
                        now=now,
                        risk_delta_by_side=risk_delta_by_side,
                        capital_cost_usdc_per_second=capital_opportunity_cost_rate,
                        allow_pinned_buy_intent=allow_pinned_buy_intent,
                    )
                )
                canceled += old_canceled
                errors += old_errors
                for active_intent in quote_intents:
                    side = active_intent.side
                    price = active_intent.placement_price
                    size = active_intent.placement_size
                    if size <= 0:
                        continue
                    if side in kept or side not in add_sides:
                        continue
                    proposed_notional = (
                        float(active_intent.maximum_notional_usdc or price * size)
                        if side == "BUY"
                        else 0.0
                    )
                    incremental_risk = max(
                        0.0,
                        proposed_notional - incumbent_buy_notional.get(token_id, 0.0),
                    )
                    if inventory_total + committed_notional + incremental_risk > self.config.maker_max_total_exposure_usdc:
                        continue
                    best_bid = book.best_bid()
                    best_ask = book.best_ask()
                    ok, reason = self._submit(
                        market, active_intent, book,
                        decision_id=add_sides[side],
                        diagnostics={
                            "best_bid": best_bid.price if best_bid else None,
                            "best_ask": best_ask.price if best_ask else None,
                            "mid": book.mid_price(),
                            "quote_distance_ticks": round(
                                abs(book.mid_price() - price) / book.tick_size, 6,
                            ),
                            "queue_ahead_shares": self._queue_at_price(book, side, price),
                            "book_depth_usdc": min(
                                book.depth_usdc("BUY"), book.depth_usdc("SELL"),
                            ),
                            "category": market.category or "unknown",
                            "sports_market_type": market.sports_market_type or "",
                            "arrival_rate_per_minute": statistics.trade_arrival_rate_per_minute,
                            "maker_markout_1s": statistics.maker_markout_1s,
                            "maker_markout_10s": statistics.maker_markout_10s,
                            "maker_markout_60s": statistics.maker_markout_60s,
                            "markout_sample_count": statistics.markout_sample_count,
                            "maker_markout_stderr": statistics.maker_markout_stderr,
                            "economics_score": economics.score,
                            "fill_probability": economics.fill_probability,
                            "expected_net_ev_usdc": economics.expected_net_ev_usdc,
                            "expected_net_ev_lcb_usdc": economics.expected_net_ev_lcb_usdc,
                            "expected_value_eligible": economics.expected_value_eligible,
                            "market_phase": condition_plan.phase.value,
                            "condition_worst_case_loss_usdc": projected_condition_risk.worst_case_loss_usdc,
                            "quote_intent_id": active_intent.intent_id,
                            "quote_intent_revision_id": active_intent.revision_id,
                            "quote_intent_purpose": active_intent.purpose.value,
                            "quote_intent_price_range": dict(
                                active_intent.price_range.identity_payload()
                            ),
                            "quote_intent_watermark": active_intent.watermark_identity,
                        },
                    )
                    submitted += int(ok)
                    if ok:
                        committed_notional += incremental_risk
                        if side == "BUY":
                            incumbent_buy_notional[token_id] = max(
                                incumbent_buy_notional.get(token_id, 0.0),
                                proposed_notional,
                            )
                    errors += int(not ok and reason not in {"insufficient confirmed maker inventory"})
                details.append({
                    "market_id": market.market_id, "token_id": token_id,
                    "bid": quote.bid_price, "ask": quote.ask_price,
                    "spread": quote.spread, "sigma": sigma,
                    "toxicity": toxicity,
                    "inventory_shares": inventory.shares,
                    "best_bid": book.best_bid().price if book.best_bid() else None,
                    "best_ask": book.best_ask().price if book.best_ask() else None,
                    "queue_ahead_buy_shares": self._queue_at_price(book, "BUY", quote.bid_price),
                    "quote_distance_from_mid_cents": statistics.quote_distance_from_mid_cents,
                    "trade_arrival_rate_per_minute": statistics.trade_arrival_rate_per_minute,
                    "maker_markout_1s": statistics.maker_markout_1s,
                    "maker_markout_10s": statistics.maker_markout_10s,
                    "maker_markout_60s": statistics.maker_markout_60s,
                    "markout_sample_count": statistics.markout_sample_count,
                    "maker_markout_stderr": statistics.maker_markout_stderr,
                    "economics_score": economics.score,
                    "economically_eligible": economics.economically_eligible,
                    "fill_probability": economics.fill_probability,
                    "expected_net_ev_usdc": economics.expected_net_ev_usdc,
                    "expected_net_ev_lcb_usdc": economics.expected_net_ev_lcb_usdc,
                    "expected_value_eligible": economics.expected_value_eligible,
                    "research_eligible": self._buy_score_allowed(economics, statistics),
                    "forward_evidence_complete": self._forward_evidence_complete(economics, statistics),
                    "evidence_ratio": economics.evidence_ratio,
                    "missing_fields": list(economics.missing_fields),
                    "economics_components": dict(economics.component_scores),
                    "economics_reasons": list(economics.reasons),
                    "buy_executability": executable.buy.reason,
                    "sell_executability": executable.sell.reason,
                    "market_phase": condition_plan.phase.value,
                    "phase_policy_version": market.phase_decision.policy_version,
                    "safe_cutoff": market.risk_cutoff,
                    "condition_risk_before": incumbent_condition_risk,
                    "condition_risk_after": projected_condition_risk.worst_case_loss_usdc,
                    "complete_set_bid_edge": condition_plan.complete_set_bid_edge,
                    "condition_plan_reasons": list(condition_plan.reasons),
                    "shadow_bootstrap": bool(
                        self.config.mode is ExecutionMode.SHADOW and condition_bootstrap
                    ),
                    "condition_loss_limit_usdc": condition_planner.max_condition_loss_usdc,
                    "order_purposes": [intent.purpose for intent in intents_by_token[token_id]],
                    "order_lifecycle_decisions": lifecycle_decisions,
                })
        resting = len(self._active_orders())
        gate_status = "degraded" if degraded else "shadow"
        if self.config.mode is ExecutionMode.LIVE:
            live_reason = self.gate.evaluate(self.config.maker_order_size_usdc).reason
            gate_status = f"degraded: {live_reason}" if degraded else live_reason
        try:
            metrics = self.store.snapshot_metrics(
                self.config.mode,
                valuation_bids,
                terminal_prices=terminal_prices,
                strategy_version=self.config.maker_strategy_version,
                data_quality_version=self.config.maker_evidence_version,
            )
        except IncompleteMakerValuationError as exc:
            self._record_evidence_state(
                "metric_valuation_incomplete", complete=False,
                details={"missing_tokens": list(exc.token_ids)}, now=now,
            )
            return MakerCycleResult(
                iso_utc(now), len(tokens), submitted, canceled,
                len(self._active_orders()), errors, inventory_total,
                details[:19] + [{"reason": str(exc)}], fills, "degraded", {},
            )
        lifetime_metrics = self._safe_lifetime_metrics(
            valuation_bids, terminal_prices=terminal_prices, now=now,
        )
        return MakerCycleResult(
            iso_utc(now), len(tokens), submitted, canceled, resting, errors,
            inventory_total, details[:20], fills, gate_status, metrics, lifetime_metrics,
        )

    def _write_state(self, result: MakerCycleResult) -> None:
        payload = {
            "running": self._running, "last_cycle": result.timestamp,
            "strategy_version": self.config.maker_strategy_version,
            "data_quality_version": self.config.maker_data_quality_version,
            "evidence_version": self.config.maker_evidence_version,
            "evidence_generation": self.config.maker_evidence_generation,
            "research_enabled": self.config.maker_research_enabled,
            "markout_model_evidence_version": (
                self.config.maker_markout_model_evidence_version
            ),
            "markout_model_artifact_id": self.config.maker_markout_model_artifact_id,
            "evidence_profile": self.config.maker_evidence_profile,
            "mode": self.config.mode.value, "tokens_evaluated": result.tokens_evaluated,
            "orders_submitted": result.orders_submitted, "orders_canceled": result.orders_canceled,
            "resting_count": result.resting_count, "fills_recorded": result.fills_recorded,
            "errors": result.errors, "inventory_total_usdc": result.inventory_total_usdc,
            "gate_status": result.gate_status, "details": result.details,
            "metrics": result.metrics or {},
            "lifetime_metrics": result.lifetime_metrics or {},
        }
        self._state_file.parent.mkdir(parents=True, exist_ok=True)
        temporary = self._state_file.with_suffix(".tmp")
        temporary.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(temporary, self._state_file)

    def run_loop(self, *, interval_seconds: int | None = None) -> None:
        interval = interval_seconds or self.config.maker_requote_interval_seconds
        self._running = True
        stop_requested = False

        def request_stop(_signum, _frame):
            nonlocal stop_requested
            stop_requested = True

        previous_term = signal.signal(signal.SIGTERM, request_stop)
        previous_int = signal.signal(signal.SIGINT, request_stop)
        try:
            while not stop_requested:
                started = time.monotonic()
                try:
                    result = self.run_once()
                    self._write_state(result)
                except Exception:
                    LOGGER.exception("maker cycle failed")
                    try:
                        self._kill_switch("cycle failure kill switch")
                    except Exception:
                        LOGGER.exception("maker kill-switch cancellation failed")
                time.sleep(max(self.config.maker_event_poll_seconds, interval - (time.monotonic() - started)))
        finally:
            self._running = False
            signal.signal(signal.SIGTERM, previous_term)
            signal.signal(signal.SIGINT, previous_int)
            try:
                self._kill_switch("worker shutdown")
            except Exception:
                pass
            self._rest_executor.shutdown(wait=False, cancel_futures=True)


def build_venue(config: CoreConfig) -> ShadowVenue | PyClobVenue:
    if config.mode is ExecutionMode.LIVE and config.live_enabled:
        from .client_builder import build_clob_client
        return PyClobVenue(build_clob_client())
    return ShadowVenue()
