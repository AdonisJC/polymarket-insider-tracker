"""One clean candidate -> signal -> risk -> intent -> execution path."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Iterable, Mapping, Sequence

from .causal_features import BookState, CausalFeatureBuilder
from .config import CoreConfig
from .contracts import (
    CanonicalEvent,
    ExecutionMode,
    Fill,
    IntentStatus,
    SignalDecision,
    TradeIntent,
    stable_id,
)
from .database import TradingCoreDB
from .decision_store import DecisionStore
from .event_store import CoverageWatermark, EventStore
from .execution import BookLevel, DoubleLiveGate, ExecutionService, IntentStore, OrderBookPreflight
from .feature_store import CoverageRequirement, FeatureStore
from .lifecycle import PositionLifecycleService
from .model import MarketFeatureLogisticModel
from .risk import PortfolioRiskService, RiskPolicy
from .signal_engine import NetEdgeConfig, NetEdgeSignalEngine


@dataclass(frozen=True, slots=True)
class Candidate:
    candidate_id: str
    market_id: str
    token_id: str
    outcome: str
    market_cohort: str
    event_cluster_id: str
    decision_at: datetime
    source_trade_price: float
    market_probability: float
    best_bid: float
    best_ask: float
    ask_levels: Sequence[BookLevel]
    events: Sequence[CanonicalEvent]
    coverage: Sequence[CoverageRequirement]
    fee_probability: float = 0.0
    latency_cost_probability: float = 0.0
    adverse_selection_probability: float = 0.0
    cost_standard_error: float = 0.0


@dataclass(frozen=True, slots=True)
class PipelineResult:
    action: str
    reason: str
    signal: SignalDecision | None = None
    intent: TradeIntent | None = None
    position_id: str = ""


class TradingCorePipeline:
    def __init__(
        self,
        *,
        db: TradingCoreDB,
        config: CoreConfig,
        model: MarketFeatureLogisticModel,
        venue,
    ):
        self.db = db
        self.config = config
        self.model = model
        self.events = EventStore(db)
        self.features = FeatureStore(db)
        self.decisions = DecisionStore(db)
        self.lifecycle = PositionLifecycleService(db)
        policy = RiskPolicy(
            version="risk-v1",
            max_position_loss_pct=config.max_single_risk_pct,
            max_event_cluster_loss_pct=config.max_event_risk_pct,
            max_total_open_loss_pct=config.max_total_open_risk_pct,
            max_book_fraction=config.max_visible_depth_fraction,
            min_order_usdc=config.clob_min_order_usdc,
            reservation_ttl_seconds=config.max_signal_age_seconds,
        )
        self.risk = PortfolioRiskService(db, policy)
        self.execution = ExecutionService(
            IntentStore(db),
            DoubleLiveGate(db, max_arm_ttl_seconds=config.live_arm_max_ttl_seconds),
            OrderBookPreflight(),
            venue,
        )
        self.signal_engine = NetEdgeSignalEngine(
            NetEdgeConfig(
                confidence=0.95,
                minimum_probability_positive=config.min_probability_edge_positive,
                minimum_net_edge=config.min_edge_lcb,
                minimum_expected_profit=config.min_economic_profit_usdc,
            )
        )

    def evaluate(self, candidate: Candidate) -> PipelineResult:
        if not candidate.coverage:
            return self._candidate_only(candidate, "ABSTAIN", "source coverage requirements are missing")
        self.events.append_many(candidate.events)
        visible_depth = sum(level.price * level.shares for level in candidate.ask_levels if level.price > 0 and level.shares > 0)
        book = BookState(candidate.best_bid, candidate.best_ask, visible_depth, candidate.decision_at)
        try:
            feature_values = CausalFeatureBuilder().build(
                events=candidate.events,
                decision_at=candidate.decision_at,
                book=book,
                source_trade_price=candidate.source_trade_price,
            )
            snapshot_id = self.features.create_snapshot(
                as_of=candidate.decision_at,
                market_id=candidate.market_id,
                token_id=candidate.token_id,
                feature_version=self.config.feature_version,
                event_ids=[event.event_id for event in candidate.events],
                features=feature_values,
                coverage=candidate.coverage,
            )
        except Exception as exc:
            return self._candidate_only(candidate, "ABSTAIN", f"causal feature gate: {exc}")

        estimate = self.model.predict(candidate.market_probability, candidate.market_cohort, feature_values)
        capacity = visible_depth * self.config.max_visible_depth_fraction
        signal = self.signal_engine.evaluate_estimate(
            estimate,
            executable_price=candidate.best_ask,
            fee=candidate.fee_probability,
            latency_cost=candidate.latency_cost_probability,
            other_cost=candidate.adverse_selection_probability,
            cost_standard_error=candidate.cost_standard_error,
            size=min(self.config.research_ticket_usdc, capacity),
            feature_snapshot_id=snapshot_id,
            model_version=self.config.model_version,
            market_id=candidate.market_id,
            token_id=candidate.token_id,
            outcome=candidate.outcome,
            as_of=candidate.decision_at,
            expires_at=candidate.decision_at + timedelta(seconds=self.config.max_signal_age_seconds),
            event_cluster_id=candidate.event_cluster_id,
            metadata={"market_cohort": candidate.market_cohort, "features": feature_values},
        )
        self.decisions.record_signal(signal, self.config.mode)
        self.decisions.record_candidate(
            candidate_id=candidate.candidate_id,
            signal_id=signal.signal_id,
            mode=self.config.mode,
            outcome=signal.decision,
            reason="; ".join(signal.reasons),
            occurred_at=candidate.decision_at,
            payload={"market_id": candidate.market_id, "token_id": candidate.token_id},
        )
        if signal.decision != "TRADE":
            return PipelineResult("ABSTAIN", "; ".join(signal.reasons), signal=signal)

        try:
            truth = self._fresh_account_truth(candidate.decision_at)
        except Exception as exc:
            return PipelineResult("ABSTAIN", f"account truth gate: {exc}", signal=signal)
        amount = min(
            self.config.research_ticket_usdc,
            capacity,
            truth["equity_usdc"] * self.config.max_single_risk_pct,
        )
        if amount + 1e-9 < self.config.clob_min_order_usdc:
            return PipelineResult("ABSTAIN", "risk-sized order is below the exchange minimum", signal=signal)
        try:
            reservation = self.risk.reserve(
                signal,
                amount_usdc=amount,
                max_loss_usdc=amount,
                account_equity_usdc=truth["equity_usdc"],
                available_cash_usdc=truth["cash_usdc"],
                executable_book_capacity_usdc=visible_depth,
                now=candidate.decision_at,
            )
        except Exception as exc:
            return PipelineResult("ABSTAIN", f"risk gate: {exc}", signal=signal)

        intent_id = stable_id("intent", {"signal_id": signal.signal_id, "reservation_id": reservation.reservation_id})
        intent = TradeIntent(
            intent_id=intent_id,
            signal_id=signal.signal_id,
            risk_reservation_id=reservation.reservation_id,
            idempotency_key=intent_id,
            mode=self.config.mode,
            market_id=candidate.market_id,
            token_id=candidate.token_id,
            outcome=candidate.outcome,
            side="BUY",
            amount_usdc=amount,
            max_price=min(1.0, candidate.best_ask * (1 + self.config.max_slippage_bps / 10_000)),
            max_slippage_bps=self.config.max_slippage_bps,
            max_loss_usdc=amount,
            created_at=candidate.decision_at,
            expires_at=signal.expires_at,
            model_version=self.config.model_version,
            decision_snapshot_id=snapshot_id,
            event_cluster_id=candidate.event_cluster_id,
            metadata={"market_cohort": candidate.market_cohort},
        )
        executed = self.execution.submit(intent, candidate.ask_levels, candidate.decision_at)
        if executed.status is not IntentStatus.FILLED or self.config.mode is ExecutionMode.LIVE:
            return PipelineResult(executed.status.value, "execution state recorded", signal, executed)

        preflight = OrderBookPreflight().evaluate(executed, candidate.ask_levels)
        fill = Fill(
            fill_id=stable_id("fill", {"intent_id": executed.intent_id, "mode": self.config.mode.value}),
            intent_id=executed.intent_id,
            order_attempt_id=stable_id("attempt", {"intent_id": executed.intent_id, "idempotency_key": executed.idempotency_key}),
            exchange_order_id=stable_id("shadow_order", {"intent_id": executed.intent_id}),
            market_id=executed.market_id,
            token_id=executed.token_id,
            side=executed.side,
            shares=preflight.executable_shares,
            price=preflight.vwap,
            fee_usdc=0.0,
            occurred_at=candidate.decision_at,
            external_ref=executed.intent_id,
        )
        position = self.lifecycle.apply_fill(
            fill,
            strategy_version=self.config.model_version,
            mode=self.config.mode,
            event_cluster_id=candidate.event_cluster_id,
        )
        return PipelineResult("FILLED", "shadow fill projected", signal, executed, position.root_position_id)

    def _fresh_account_truth(self, as_of: datetime) -> Mapping[str, float]:
        conn = self.db.connect()
        try:
            row = conn.execute(
                "SELECT * FROM account_snapshot WHERE observed_at <= ? ORDER BY observed_at DESC LIMIT 1",
                (as_of.isoformat().replace("+00:00", "Z"),),
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            raise RuntimeError("fresh external account truth is required")
        observed = datetime.fromisoformat(str(row["observed_at"]).replace("Z", "+00:00"))
        if (as_of - observed).total_seconds() > 300:
            raise RuntimeError("external account truth is stale")
        return {"cash_usdc": float(row["cash_usdc"]), "equity_usdc": float(row["equity_usdc"])}

    def _candidate_only(self, candidate: Candidate, outcome: str, reason: str) -> PipelineResult:
        self.decisions.record_candidate(
            candidate_id=candidate.candidate_id,
            mode=self.config.mode,
            outcome=outcome,
            reason=reason,
            occurred_at=candidate.decision_at,
        )
        return PipelineResult("ABSTAIN", reason)
