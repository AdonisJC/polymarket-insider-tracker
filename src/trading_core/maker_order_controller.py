"""Single pure orchestration boundary for maker order lifecycle decisions.

The controller adapts a versioned :class:`QuoteIntent`, a normalized working
order, and the queue-aware value model into the existing lifecycle state
machine.  Callers receive the lifecycle decision and every value diagnostic in
one immutable result; they never construct replacement confidence bounds by
hand.  The module performs no I/O and issues no venue commands.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import math

from .contracts import require_aware
from .maker_order_lifecycle import (
    HealthState,
    OrderLifecycleDecision,
    OrderLifecycleState,
    QuoteIntentEnvelope,
    decide_order_lifecycle,
)
from .maker_order_value import (
    OrderValueEstimate,
    OrderValueInputs,
    ReplacementValueEstimate,
    compare_keep_and_replace,
    estimate_order_value,
)
from .maker_quote_intent import QuoteIntent, QuotePurpose


def _required_text(value: object, name: str) -> str:
    text = str(value or "").strip()
    if not text:
        raise ValueError(f"{name} is required")
    return text


@dataclass(frozen=True, slots=True)
class WorkingMakerOrder:
    """Normalized identity and remaining exposure of one working order."""

    market_id: str
    event_id: str
    token_id: str
    complement_token_id: str
    side: str
    price: float
    remaining_size: float
    strategy_version: str
    evidence_version: str
    watermark_identity: str

    def __post_init__(self) -> None:
        for field_name in (
            "market_id", "event_id", "token_id", "complement_token_id",
            "strategy_version", "evidence_version", "watermark_identity",
        ):
            object.__setattr__(
                self, field_name, _required_text(getattr(self, field_name), field_name),
            )
        if self.token_id == self.complement_token_id:
            raise ValueError("token and complement token must be distinct")
        side = _required_text(self.side, "side").upper()
        if side not in {"BUY", "SELL"}:
            raise ValueError("side must be BUY or SELL")
        object.__setattr__(self, "side", side)
        for name in ("price", "remaining_size"):
            value = float(getattr(self, name))
            if not math.isfinite(value):
                raise ValueError(f"{name} must be finite")
            object.__setattr__(self, name, value)
        if not 0 < self.price < 1:
            raise ValueError("price must be strictly between zero and one")
        if self.remaining_size <= 0:
            raise ValueError("remaining_size must be positive")

    def identity_matches(self, intent: QuoteIntent) -> bool:
        return (
            self.market_id == intent.market_id
            and self.event_id == intent.event_id
            and self.token_id == intent.token_id
            and self.complement_token_id == intent.complement_token_id
            and self.side == intent.side
        )


@dataclass(frozen=True, slots=True)
class OrderControllerInput:
    """The controller's only input contract for one logical quote lane."""

    observed_at: datetime
    health: HealthState
    intent: QuoteIntent | None
    working_order: WorkingMakerOrder | None
    keep_value_inputs: OrderValueInputs | None = None
    replacement_value_inputs: OrderValueInputs | None = None
    venue_state_known: bool = True
    emergency_stop: bool = False
    market_terminal: bool = False
    condition_risk_permitted: bool = True
    portfolio_risk_permitted: bool = True
    replacement_signal_confirmed: bool = False
    replacement_cost_usdc: float = 0.0
    add_allowed: bool = True
    replacement_allowed: bool = True
    research_allowed: bool = False
    research_ticket_usdc: float = 0.0

    def __post_init__(self) -> None:
        if not isinstance(self.observed_at, datetime):
            raise ValueError("observed_at must be a datetime")
        object.__setattr__(
            self, "observed_at", require_aware(self.observed_at, "observed_at"),
        )
        try:
            health = self.health if isinstance(self.health, HealthState) else HealthState(str(self.health))
        except ValueError as exc:
            raise ValueError("health is invalid") from exc
        object.__setattr__(self, "health", health)
        if self.intent is not None and not isinstance(self.intent, QuoteIntent):
            raise ValueError("intent must be a QuoteIntent")
        if self.working_order is not None and not isinstance(self.working_order, WorkingMakerOrder):
            raise ValueError("working_order must be a WorkingMakerOrder")
        if self.keep_value_inputs is not None and not isinstance(self.keep_value_inputs, OrderValueInputs):
            raise ValueError("keep_value_inputs must be OrderValueInputs")
        if self.replacement_value_inputs is not None and not isinstance(
            self.replacement_value_inputs, OrderValueInputs,
        ):
            raise ValueError("replacement_value_inputs must be OrderValueInputs")
        for field_name in (
            "venue_state_known", "emergency_stop", "market_terminal",
            "condition_risk_permitted", "portfolio_risk_permitted",
            "replacement_signal_confirmed", "add_allowed", "replacement_allowed",
            "research_allowed",
        ):
            if not isinstance(getattr(self, field_name), bool):
                raise ValueError(f"{field_name} must be boolean")
        cost = float(self.replacement_cost_usdc)
        if not math.isfinite(cost) or cost < 0:
            raise ValueError("replacement_cost_usdc must be finite and non-negative")
        object.__setattr__(self, "replacement_cost_usdc", cost)
        ticket = float(self.research_ticket_usdc)
        if not math.isfinite(ticket) or ticket < 0:
            raise ValueError("research_ticket_usdc must be finite and non-negative")
        object.__setattr__(self, "research_ticket_usdc", ticket)
        if self.working_order is None and self.keep_value_inputs is not None:
            raise ValueError("keep value inputs require a working order")
        if self.working_order is not None and self.keep_value_inputs is not None:
            if not math.isclose(
                self.working_order.price,
                self.keep_value_inputs.price,
                rel_tol=0.0,
                abs_tol=1e-12,
            ):
                raise ValueError("keep valuation price does not match the working order")
            if not math.isclose(
                self.working_order.remaining_size,
                self.keep_value_inputs.remaining_shares,
                rel_tol=0.0,
                abs_tol=1e-12,
            ):
                raise ValueError("keep valuation size does not match the working order")
        if self.replacement_value_inputs is not None:
            if self.intent is None:
                raise ValueError("replacement value inputs require an active intent")
            candidate = self.replacement_value_inputs
            if not math.isclose(
                candidate.price,
                float(self.intent.placement_price),
                rel_tol=0.0,
                abs_tol=1e-12,
            ):
                raise ValueError(
                    "replacement valuation price must equal QuoteIntent placement_price"
                )
            if not self.intent.price_range.contains(candidate.price):
                raise ValueError("replacement valuation price is outside the QuoteIntent")
            if not (
                self.intent.minimum_remaining_size
                <= candidate.remaining_shares
                <= self.intent.maximum_remaining_size
            ):
                raise ValueError("replacement valuation size is outside the QuoteIntent")


@dataclass(frozen=True, slots=True)
class OrderValueDiagnostics:
    keep: OrderValueEstimate | None
    replacement: OrderValueEstimate | None
    comparison: ReplacementValueEstimate | None
    intent_active: bool
    working_identity_matches_intent: bool | None
    strategy_compatible: bool
    evidence_compatible: bool
    risk_permitted: bool


@dataclass(frozen=True, slots=True)
class OrderControllerResult:
    """One lifecycle decision with the exact diagnostics that produced it."""

    lifecycle: OrderLifecycleDecision
    values: OrderValueDiagnostics
    intent_id: str | None
    intent_revision_id: str | None
    lifecycle_state: OrderLifecycleState


def _active_intent(state: OrderControllerInput) -> QuoteIntent | None:
    intent = state.intent
    if intent is None:
        return None
    if not intent.issued_at <= state.observed_at < intent.valid_until:
        return None
    return intent


def _lifecycle_envelope(
    intent: QuoteIntent,
    replacement_inputs: OrderValueInputs | None,
) -> QuoteIntentEnvelope:
    # This is a private adapter to the existing lifecycle state machine, not a
    # second public intent contract.  QuoteIntent remains the controller input.
    preferred_price = (
        replacement_inputs.price
        if replacement_inputs is not None
        else intent.placement_price
    )
    return QuoteIntentEnvelope(
        min_price=intent.price_range.minimum,
        preferred_price=preferred_price,
        max_price=intent.price_range.maximum,
        min_remaining_size=intent.minimum_remaining_size,
        preferred_size=intent.target_remaining_size,
        max_remaining_size=intent.maximum_remaining_size,
        tick_size=intent.price_range.tick_size,
    )


def control_maker_order(state: OrderControllerInput) -> OrderControllerResult:
    """Produce a deterministic lifecycle decision and complete value audit."""

    intent = _active_intent(state)
    order = state.working_order
    identity_matches = (
        order.identity_matches(intent)
        if order is not None and intent is not None
        else None
    )
    strategy_compatible = bool(
        order is None
        or intent is None
        or order.strategy_version == intent.strategy_version
    )
    evidence_compatible = bool(
        order is None
        or intent is None
        or (
            order.evidence_version == intent.evidence_version
            and order.watermark_identity == intent.watermark_identity
        )
    )
    incumbent_notional_permitted = bool(
        order is None
        or intent is None
        or order.side != "BUY"
        or (
            intent.maximum_notional_usdc is not None
            and order.price * order.remaining_size
            <= intent.maximum_notional_usdc + 1e-9
        )
    )
    risk_permitted = bool(
        state.condition_risk_permitted
        and state.portfolio_risk_permitted
        and (intent is None or intent.risk_permitted)
        and incumbent_notional_permitted
    )

    keep_estimate = (
        estimate_order_value(state.keep_value_inputs)
        if state.keep_value_inputs is not None
        else None
    )
    replacement_estimate = (
        estimate_order_value(state.replacement_value_inputs)
        if state.replacement_value_inputs is not None
        else None
    )
    comparison = (
        compare_keep_and_replace(
            state.keep_value_inputs,
            state.replacement_value_inputs,
            replacement_cost_usdc=state.replacement_cost_usdc,
        )
        if state.keep_value_inputs is not None
        and state.replacement_value_inputs is not None
        else None
    )

    # Incomplete evidence may describe a candidate for diagnostics, but it can
    # never authorize an ADD or a soft CANCEL_THEN_REPLACE.
    replacement_evidence_complete = bool(
        replacement_estimate is not None
        and replacement_estimate.evidence_complete
        and (comparison is None or comparison.evidence_complete)
    )
    replacement_positive = bool(
        replacement_evidence_complete
        and replacement_estimate is not None
        and replacement_estimate.net_value_lcb_usdc > 0
    )
    exit_authorized = bool(
        intent is not None
        and intent.purpose in {QuotePurpose.EXIT, QuotePurpose.RISK_REDUCING_BUY}
    )
    research_authorized = bool(
        intent is not None
        and intent.purpose is QuotePurpose.RESEARCH_ENTRY
        and state.research_allowed
    )
    may_add = bool(
        state.add_allowed
        and (
            replacement_evidence_complete
            and replacement_positive
            and intent is not None
            and intent.purpose is not QuotePurpose.RESEARCH_ENTRY
            or exit_authorized
            or research_authorized
        )
    )
    may_soft_replace = bool(
        state.replacement_allowed
        and replacement_positive
        and comparison is not None
        and comparison.replacement_dominates
    )

    # A RESEARCH_ENTRY lane exists to gather fill evidence precisely because
    # the keep-value model has no complete markout/flow evidence yet.  Applying
    # the same evidence-complete gate that blocks an ENTRY order would freeze
    # every research probe at its placement price, so it could never track the
    # market, never be traded through, and never produce the first markout
    # sample.  That is a self-referential cold-start deadlock.  Break it with a
    # conservative bounded-loss prior: the worst a single research ticket can
    # lose is ``research_ticket_usdc``, and the best it can gain is the same.
    # The lifecycle therefore no longer FREEZES on missing evidence; instead the
    # order is KEPT while it stays inside the intent envelope, and the normal
    # PRICE_OUTSIDE_INTENT path cancels and re-adds it as the market moves.  No
    # positive-EV fiction is introduced, ENTRY gates are untouched, and the
    # bound is exactly the configured research budget.
    research_prior = (
        (-state.research_ticket_usdc, state.research_ticket_usdc)
        if research_authorized and state.research_ticket_usdc > 0
        else None
    )
    keep_evidence_complete = bool(
        keep_estimate is not None and keep_estimate.evidence_complete
    )
    if keep_evidence_complete and keep_estimate is not None:
        keep_value_lcb = keep_estimate.net_value_lcb_usdc
        keep_value_ucb = keep_estimate.net_value_ucb_usdc
    elif research_prior is not None:
        keep_value_lcb, keep_value_ucb = research_prior
    else:
        keep_value_lcb = None
        keep_value_ucb = None

    lifecycle_intent = (
        _lifecycle_envelope(intent, state.replacement_value_inputs)
        if intent is not None and (order is None or identity_matches)
        else None
    )
    lifecycle_state = OrderLifecycleState(
        health=state.health,
        has_working_order=order is not None,
        venue_state_known=state.venue_state_known,
        intent=lifecycle_intent,
        order_price=order.price if order is not None else None,
        remaining_size=order.remaining_size if order is not None else 0.0,
        emergency_stop=state.emergency_stop,
        market_terminal=state.market_terminal,
        strategy_compatible=strategy_compatible,
        evidence_compatible=evidence_compatible,
        risk_limit_breached=not risk_permitted,
        keep_value_lcb=keep_value_lcb,
        keep_value_ucb=keep_value_ucb,
        replacement_value_lcb=(
            replacement_estimate.net_value_lcb_usdc
            if replacement_evidence_complete and replacement_estimate is not None
            else None
        ),
        replacement_advantage_lcb=(
            comparison.incremental_value_lcb_usdc
            if comparison is not None and comparison.evidence_complete
            else None
        ),
        minimum_replacement_advantage=0.0,
        replacement_signal_confirmed=state.replacement_signal_confirmed,
        replacement_allowed=may_soft_replace,
        add_allowed=may_add,
    )
    lifecycle = decide_order_lifecycle(lifecycle_state)
    diagnostics = OrderValueDiagnostics(
        keep=keep_estimate,
        replacement=replacement_estimate,
        comparison=comparison,
        intent_active=intent is not None,
        working_identity_matches_intent=identity_matches,
        strategy_compatible=strategy_compatible,
        evidence_compatible=evidence_compatible,
        risk_permitted=risk_permitted,
    )
    return OrderControllerResult(
        lifecycle=lifecycle,
        values=diagnostics,
        intent_id=intent.intent_id if intent is not None else None,
        intent_revision_id=intent.revision_id if intent is not None else None,
        lifecycle_state=lifecycle_state,
    )


class MakerOrderController:
    """Small facade for dependency injection without adding mutable state."""

    @staticmethod
    def decide(state: OrderControllerInput) -> OrderControllerResult:
        return control_maker_order(state)
