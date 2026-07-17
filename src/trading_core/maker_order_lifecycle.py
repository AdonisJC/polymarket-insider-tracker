"""Pure, auditable lifecycle decisions for persistent maker quotes.

The strategy planner describes an admissible quote envelope.  This module
decides whether an already-working order should remain in the queue.  It has
no database or venue dependencies so that Shadow and Live execution can use
the exact same decision policy.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from enum import Enum
import math


class HealthState(str, Enum):
    HEALTHY = "healthy"
    SUSPECT = "suspect"
    UNRECOVERABLE = "unrecoverable"


class LifecycleAction(str, Enum):
    KEEP = "keep"
    FREEZE = "freeze"
    ADD = "add"
    CANCEL = "cancel"
    CANCEL_THEN_REPLACE = "cancel_then_replace"
    RECONCILE_UNKNOWN = "reconcile_unknown"


class DecisionReason(str, Enum):
    VENUE_STATE_UNKNOWN = "venue_state_unknown"
    EMERGENCY_STOP = "emergency_stop"
    MARKET_TERMINAL = "market_terminal"
    STRATEGY_VERSION_CHANGED = "strategy_version_changed"
    EVIDENCE_VERSION_CHANGED = "evidence_version_changed"
    RISK_LIMIT_BREACH = "risk_limit_breach"
    DATA_UNRECOVERABLE = "data_unrecoverable"
    DATA_SUSPECT = "data_suspect"
    NO_ACTIVE_INTENT = "no_active_intent"
    NO_WORKING_ORDER = "no_working_order"
    PRICE_OUTSIDE_INTENT = "price_outside_intent"
    SIZE_ABOVE_INTENT = "size_above_intent"
    SIZE_BELOW_INTENT = "size_below_intent"
    VALUATION_UNAVAILABLE = "valuation_unavailable"
    CONTINUATION_VALUE_NEGATIVE = "continuation_value_negative"
    REPLACEMENT_ADVANTAGE = "replacement_advantage"
    REPLACEMENT_NOT_CONFIRMED = "replacement_not_confirmed"
    INTENT_ENVELOPE_HOLDS = "intent_envelope_holds"


@dataclass(frozen=True, slots=True)
class QuoteIntentEnvelope:
    """A range of economically and risk-admissible working quotes.

    ``preferred_*`` values are diagnostics, not equality targets.  Moving a
    preferred value inside this envelope must not destroy queue priority.
    """

    min_price: float
    preferred_price: float
    max_price: float
    min_remaining_size: float
    preferred_size: float
    max_remaining_size: float
    tick_size: float = 0.01

    def __post_init__(self) -> None:
        prices = (self.min_price, self.preferred_price, self.max_price)
        sizes = (
            self.min_remaining_size,
            self.preferred_size,
            self.max_remaining_size,
        )
        if not all(math.isfinite(value) for value in prices + sizes + (self.tick_size,)):
            raise ValueError("quote intent values must be finite")
        if not 0 < self.min_price <= self.preferred_price <= self.max_price < 1:
            raise ValueError("invalid quote intent price envelope")
        if not 0 <= self.min_remaining_size <= self.preferred_size <= self.max_remaining_size:
            raise ValueError("invalid quote intent size envelope")
        if self.max_remaining_size <= 0:
            raise ValueError("quote intent must permit a positive size")
        tick = Decimal(str(self.tick_size))
        if tick <= 0 or tick >= 1:
            raise ValueError("quote intent tick size must be within (0,1)")
        if any(Decimal(str(value)) % tick != 0 for value in prices):
            raise ValueError("quote intent prices must align to the tick size")

    def accepts_price(self, price: float) -> bool:
        if isinstance(price, bool) or not isinstance(price, (int, float)) or not math.isfinite(price):
            return False
        try:
            candidate = Decimal(str(price))
            tick = Decimal(str(self.tick_size))
        except InvalidOperation:
            return False
        return (
            Decimal(str(self.min_price))
            <= candidate
            <= Decimal(str(self.max_price))
            and candidate % tick == 0
        )

    def accepts_size(self, remaining_size: float) -> bool:
        return self.min_remaining_size <= remaining_size <= self.max_remaining_size


@dataclass(frozen=True, slots=True)
class OrderLifecycleState:
    """Complete normalized input for one logical token/side quote.

    ``replacement_advantage_lcb`` is supplied by the caller because the lower
    confidence bound of a difference cannot generally be recovered by
    subtracting two independently-computed lower bounds.
    """

    health: HealthState
    has_working_order: bool
    venue_state_known: bool = True
    intent: QuoteIntentEnvelope | None = None
    order_price: float | None = None
    remaining_size: float = 0.0
    emergency_stop: bool = False
    market_terminal: bool = False
    strategy_compatible: bool = True
    evidence_compatible: bool = True
    risk_limit_breached: bool = False
    keep_value_lcb: float | None = None
    keep_value_ucb: float | None = None
    replacement_value_lcb: float | None = None
    replacement_advantage_lcb: float | None = None
    minimum_replacement_advantage: float = 0.0
    replacement_signal_confirmed: bool = False
    replacement_allowed: bool = True
    add_allowed: bool = True

    def __post_init__(self) -> None:
        if self.has_working_order:
            if (
                self.order_price is None
                or not math.isfinite(self.order_price)
                or not 0 < self.order_price < 1
            ):
                raise ValueError("a working order requires a valid price")
            if not math.isfinite(self.remaining_size) or self.remaining_size <= 0:
                raise ValueError("a working order requires a positive remaining size")
        elif self.order_price is not None or self.remaining_size != 0:
            raise ValueError("an absent order cannot have price or remaining size")
        for value in (
            self.keep_value_lcb,
            self.keep_value_ucb,
            self.replacement_value_lcb,
            self.replacement_advantage_lcb,
        ):
            if value is not None and not math.isfinite(value):
                raise ValueError("lifecycle valuations must be finite")
        if (
            not math.isfinite(self.minimum_replacement_advantage)
            or self.minimum_replacement_advantage < 0
        ):
            raise ValueError("minimum replacement advantage must be finite and non-negative")


@dataclass(frozen=True, slots=True)
class OrderLifecycleDecision:
    action: LifecycleAction
    reason: DecisionReason
    price_within_intent: bool | None
    size_within_intent: bool | None
    keep_value_lcb: float | None
    replacement_value_lcb: float | None
    replacement_advantage_lcb: float | None


def decide_order_lifecycle(state: OrderLifecycleState) -> OrderLifecycleDecision:
    """Return one deterministic action; hard safety always wins.

    The function intentionally does not implement timers or mutate confirmation
    counters.  A durable supervisor supplies ``replacement_signal_confirmed``
    after its configured evidence window has elapsed.
    """

    price_within = (
        state.intent.accepts_price(float(state.order_price))
        if state.has_working_order and state.intent is not None
        else None
    )
    size_within = (
        state.intent.accepts_size(state.remaining_size)
        if state.has_working_order and state.intent is not None
        else None
    )

    def decision(action: LifecycleAction, reason: DecisionReason) -> OrderLifecycleDecision:
        return OrderLifecycleDecision(
            action=action,
            reason=reason,
            price_within_intent=price_within,
            size_within_intent=size_within,
            keep_value_lcb=state.keep_value_lcb,
            replacement_value_lcb=state.replacement_value_lcb,
            replacement_advantage_lcb=state.replacement_advantage_lcb,
        )

    # An unknown venue result must be reconciled before another command can be
    # issued, including a replacement that could duplicate exposure.
    if not state.venue_state_known:
        return decision(LifecycleAction.RECONCILE_UNKNOWN, DecisionReason.VENUE_STATE_UNKNOWN)

    hard_reason = next(
        (
            reason
            for active, reason in (
                (state.emergency_stop, DecisionReason.EMERGENCY_STOP),
                (state.market_terminal, DecisionReason.MARKET_TERMINAL),
                (not state.strategy_compatible, DecisionReason.STRATEGY_VERSION_CHANGED),
                (not state.evidence_compatible, DecisionReason.EVIDENCE_VERSION_CHANGED),
                (state.risk_limit_breached, DecisionReason.RISK_LIMIT_BREACH),
                (state.health is HealthState.UNRECOVERABLE, DecisionReason.DATA_UNRECOVERABLE),
            )
            if active
        ),
        None,
    )
    if hard_reason is not None:
        action = LifecycleAction.CANCEL if state.has_working_order else LifecycleAction.FREEZE
        return decision(action, hard_reason)

    # A transient data-quality problem freezes mutation.  It never fabricates
    # a new queue position and never overrides the hard-safety branch above.
    if state.health is HealthState.SUSPECT:
        return decision(LifecycleAction.FREEZE, DecisionReason.DATA_SUSPECT)

    if state.intent is None:
        action = LifecycleAction.CANCEL if state.has_working_order else LifecycleAction.FREEZE
        return decision(action, DecisionReason.NO_ACTIVE_INTENT)

    if not state.has_working_order:
        action = LifecycleAction.ADD if state.add_allowed else LifecycleAction.FREEZE
        return decision(action, DecisionReason.NO_WORKING_ORDER)

    assert price_within is not None and size_within is not None
    if not price_within:
        can_replace = (
            state.replacement_allowed
            and state.replacement_value_lcb is not None
            and state.replacement_value_lcb > 0
        )
        action = LifecycleAction.CANCEL_THEN_REPLACE if can_replace else LifecycleAction.CANCEL
        return decision(action, DecisionReason.PRICE_OUTSIDE_INTENT)

    if state.remaining_size > state.intent.max_remaining_size:
        can_replace = (
            state.replacement_allowed
            and state.replacement_value_lcb is not None
            and state.replacement_value_lcb > 0
        )
        action = LifecycleAction.CANCEL_THEN_REPLACE if can_replace else LifecycleAction.CANCEL
        return decision(action, DecisionReason.SIZE_ABOVE_INTENT)

    if state.remaining_size < state.intent.min_remaining_size:
        action = LifecycleAction.ADD if state.add_allowed else LifecycleAction.KEEP
        return decision(action, DecisionReason.SIZE_BELOW_INTENT)

    if state.keep_value_lcb is None:
        return decision(LifecycleAction.FREEZE, DecisionReason.VALUATION_UNAVAILABLE)

    replacement_is_better = (
        state.replacement_allowed
        and state.replacement_value_lcb is not None
        and state.replacement_value_lcb > 0
        and state.replacement_advantage_lcb is not None
        and state.replacement_advantage_lcb > state.minimum_replacement_advantage
    )
    # An incumbent is economically harmful only when even its optimistic
    # continuation bound is negative.  LCB<0 with UCB>=0 is uncertainty, not
    # proof that destroying queue priority is beneficial.
    if state.keep_value_ucb is not None and state.keep_value_ucb < 0:
        if replacement_is_better and state.replacement_signal_confirmed:
            return decision(
                LifecycleAction.CANCEL_THEN_REPLACE,
                DecisionReason.REPLACEMENT_ADVANTAGE,
            )
        return decision(LifecycleAction.CANCEL, DecisionReason.CONTINUATION_VALUE_NEGATIVE)

    if replacement_is_better:
        if state.replacement_signal_confirmed:
            return decision(
                LifecycleAction.CANCEL_THEN_REPLACE,
                DecisionReason.REPLACEMENT_ADVANTAGE,
            )
        return decision(LifecycleAction.KEEP, DecisionReason.REPLACEMENT_NOT_CONFIRMED)

    return decision(LifecycleAction.KEEP, DecisionReason.INTENT_ENVELOPE_HOLDS)


class MakerOrderLifecyclePolicy:
    """Small object facade for dependency injection by the worker supervisor."""

    @staticmethod
    def decide(state: OrderLifecycleState) -> OrderLifecycleDecision:
        return decide_order_lifecycle(state)
