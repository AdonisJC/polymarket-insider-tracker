"""Deterministic offline comparison of v4 and persistent v5 quote lifecycles.

The replay owns no clocks, database handles, configuration, or venue clients.
It models one token/side quote lane at a time and applies the same conservative
Shadow rule as :meth:`MakerStore.apply_shadow_trade`: a same-price public
trade consumes queue before it can fill, while a strict trade-through fills
the remaining order.  A canceled order's queue progress is never inherited.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
import math
from typing import Sequence, TypeAlias

from .maker_quote_intent import QuoteIntent


_EPSILON = 1e-12


def _aware_utc(value: datetime, name: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value.astimezone(timezone.utc)


def _finite(value: float, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError(f"{name} must be finite")
    return float(value)


class ReplayPolicy(str, Enum):
    V4_EXACT_TARGET = "v4_exact_target"
    V5_PERSISTENT_INTENT = "v5_persistent_intent"


class ReplayHealth(str, Enum):
    HEALTHY = "healthy"
    SUSPECT = "suspect"
    UNRECOVERABLE = "unrecoverable"


@dataclass(frozen=True, slots=True)
class QuoteTargetEvent:
    """One planner refresh for a single logical quote lane."""

    occurred_at: datetime
    target_price: float
    target_size: float
    queue_ahead: float
    intent: QuoteIntent

    def __post_init__(self) -> None:
        object.__setattr__(self, "occurred_at", _aware_utc(self.occurred_at, "occurred_at"))
        price = _finite(self.target_price, "target price")
        size = _finite(self.target_size, "target size")
        queue = _finite(self.queue_ahead, "queue ahead")
        if not 0 < price < 1 or size <= 0 or queue < 0:
            raise ValueError("target quote economics are invalid")
        if not isinstance(self.intent, QuoteIntent):
            raise ValueError("target quote requires a QuoteIntent")
        if not self.intent.contains_existing_order(
            side=self.intent.side,
            price=price,
            remaining_size=size,
            observed_at=self.occurred_at,
            strategy_version=self.intent.strategy_version,
            evidence_version=self.intent.evidence_version,
            watermark_identity=self.intent.watermark_identity,
        ):
            raise ValueError("target quote must be inside its intent")


@dataclass(frozen=True, slots=True)
class MarketTradeEvent:
    """A deduplicated public CLOB trade observation."""

    event_id: str
    occurred_at: datetime
    price: float
    shares: float
    economic_side: str = ""

    def __post_init__(self) -> None:
        event_id = str(self.event_id or "").strip()
        if not event_id:
            raise ValueError("trade event_id is required")
        object.__setattr__(self, "event_id", event_id)
        object.__setattr__(self, "occurred_at", _aware_utc(self.occurred_at, "occurred_at"))
        price = _finite(self.price, "trade price")
        shares = _finite(self.shares, "trade shares")
        if not 0 <= price <= 1 or shares <= 0:
            raise ValueError("market trade economics are invalid")
        side = str(self.economic_side or "").strip().upper()
        if side not in {"", "BUY", "SELL"}:
            raise ValueError("economic_side must be BUY, SELL, or empty")
        object.__setattr__(self, "economic_side", side)


@dataclass(frozen=True, slots=True)
class HealthStateEvent:
    """Feed and hard-safety state, durable until the next health event."""

    occurred_at: datetime
    health: ReplayHealth
    emergency_stop: bool = False
    market_terminal: bool = False
    risk_limit_breached: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(self, "occurred_at", _aware_utc(self.occurred_at, "occurred_at"))
        try:
            health = self.health if isinstance(self.health, ReplayHealth) else ReplayHealth(str(self.health))
        except ValueError as exc:
            raise ValueError("health state is invalid") from exc
        object.__setattr__(self, "health", health)
        for name in ("emergency_stop", "market_terminal", "risk_limit_breached"):
            if not isinstance(getattr(self, name), bool):
                raise ValueError(f"{name} must be boolean")

    @property
    def hard_cancel(self) -> bool:
        return (
            self.health is ReplayHealth.UNRECOVERABLE
            or self.emergency_stop
            or self.market_terminal
            or self.risk_limit_breached
        )


ReplayEvent: TypeAlias = QuoteTargetEvent | MarketTradeEvent | HealthStateEvent


@dataclass(frozen=True, slots=True)
class EndingOrder:
    side: str
    price: float
    original_size: float
    remaining_size: float
    initial_queue_ahead: float
    queue_ahead: float
    created_at: datetime
    intent_id: str
    intent_revision_id: str


@dataclass(frozen=True, slots=True)
class LifecycleReplayResult:
    policy: ReplayPolicy
    placement_count: int
    cancellation_count: int
    replacement_count: int
    keep_count: int
    freeze_count: int
    hard_safety_cancellation_count: int
    queue_consumed_shares: float
    queue_progress_lost_shares: float
    replacement_queue_ahead_shares: float
    simulated_fill_count: int
    simulated_fill_shares: float
    duplicate_trade_count: int
    ending_order: EndingOrder | None


@dataclass(frozen=True, slots=True)
class LifecycleReplayComparison:
    v4: LifecycleReplayResult
    v5: LifecycleReplayResult

    @property
    def avoided_cancellations(self) -> int:
        return self.v4.cancellation_count - self.v5.cancellation_count

    @property
    def preserved_queue_progress_shares(self) -> float:
        return self.v4.queue_progress_lost_shares - self.v5.queue_progress_lost_shares


@dataclass(slots=True)
class _WorkingOrder:
    side: str
    price: float
    original_size: float
    remaining_size: float
    initial_queue_ahead: float
    queue_ahead: float
    created_at: datetime
    intent: QuoteIntent

    def snapshot(self) -> EndingOrder:
        return EndingOrder(
            side=self.side,
            price=self.price,
            original_size=self.original_size,
            remaining_size=self.remaining_size,
            initial_queue_ahead=self.initial_queue_ahead,
            queue_ahead=self.queue_ahead,
            created_at=self.created_at,
            intent_id=self.intent.intent_id,
            intent_revision_id=self.intent.revision_id,
        )


@dataclass(slots=True)
class _Counters:
    placements: int = 0
    cancellations: int = 0
    replacements: int = 0
    keeps: int = 0
    freezes: int = 0
    hard_safety_cancellations: int = 0
    queue_consumed: float = 0.0
    queue_progress_lost: float = 0.0
    replacement_queue_ahead: float = 0.0
    fills: int = 0
    fill_shares: float = 0.0
    duplicate_trades: int = 0


def _place(event: QuoteTargetEvent) -> _WorkingOrder:
    return _WorkingOrder(
        side=event.intent.side,
        price=float(event.target_price),
        original_size=float(event.target_size),
        remaining_size=float(event.target_size),
        initial_queue_ahead=float(event.queue_ahead),
        queue_ahead=float(event.queue_ahead),
        created_at=event.occurred_at,
        intent=event.intent,
    )


def _cancel(order: _WorkingOrder, counters: _Counters, *, hard_safety: bool = False) -> None:
    counters.cancellations += 1
    counters.queue_progress_lost += max(0.0, order.initial_queue_ahead - order.queue_ahead)
    counters.hard_safety_cancellations += int(hard_safety)


def _v4_unchanged(order: _WorkingOrder, event: QuoteTargetEvent) -> bool:
    tick = event.intent.price_range.tick_size
    return (
        order.side == event.intent.side
        and order.intent.strategy_version == event.intent.strategy_version
        and order.intent.evidence_version == event.intent.evidence_version
        and abs(order.price - event.target_price) <= tick / 2
        and abs(order.original_size - event.target_size)
        <= max(0.01, event.target_size * 0.001)
    )


def _v5_contains(order: _WorkingOrder, event: QuoteTargetEvent) -> bool:
    intent = event.intent
    return intent.contains_existing_order(
        side=order.side,
        price=order.price,
        remaining_size=order.remaining_size,
        observed_at=event.occurred_at,
        strategy_version=order.intent.strategy_version,
        evidence_version=order.intent.evidence_version,
        watermark_identity=order.intent.watermark_identity,
    )


def _apply_trade(order: _WorkingOrder, event: MarketTradeEvent, counters: _Counters) -> _WorkingOrder | None:
    # Mirrors MakerWorker: a trade at the exact creation time cannot fill a
    # quote that was not publicly resting before that event.
    if order.created_at >= event.occurred_at:
        return order
    compatible = (
        order.side == "BUY"
        and event.economic_side in {"", "SELL"}
        and event.price <= order.price + _EPSILON
    ) or (
        order.side == "SELL"
        and event.economic_side in {"", "BUY"}
        and event.price >= order.price - _EPSILON
    )
    if not compatible:
        return order

    strictly_through = (
        order.side == "BUY" and event.price < order.price
    ) or (
        order.side == "SELL" and event.price > order.price
    )
    if strictly_through:
        requested_fill = order.remaining_size
    else:
        consumed = min(order.queue_ahead, event.shares)
        order.queue_ahead = max(0.0, order.queue_ahead - consumed)
        counters.queue_consumed += consumed
        requested_fill = max(0.0, event.shares - consumed)
    actual_fill = min(requested_fill, order.remaining_size)
    if actual_fill <= _EPSILON:
        return order
    counters.fills += 1
    counters.fill_shares += actual_fill
    order.remaining_size = max(0.0, order.remaining_size - actual_fill)
    return None if order.remaining_size <= _EPSILON else order


def replay_lifecycle(
    events: Sequence[ReplayEvent],
    *,
    policy: ReplayPolicy,
) -> LifecycleReplayResult:
    """Replay one quote lane with deterministic, input-order tie breaking."""

    try:
        selected_policy = policy if isinstance(policy, ReplayPolicy) else ReplayPolicy(str(policy))
    except ValueError as exc:
        raise ValueError("replay policy is invalid") from exc
    previous_at: datetime | None = None
    for event in events:
        if not isinstance(event, (QuoteTargetEvent, MarketTradeEvent, HealthStateEvent)):
            raise ValueError("unsupported lifecycle replay event")
        if previous_at is not None and event.occurred_at < previous_at:
            raise ValueError("lifecycle replay events must be chronological")
        previous_at = event.occurred_at

    counters = _Counters()
    order: _WorkingOrder | None = None
    safety = HealthStateEvent(
        occurred_at=(events[0].occurred_at if events else datetime(1970, 1, 1, tzinfo=timezone.utc)),
        health=ReplayHealth.HEALTHY,
    )
    seen_trade_ids: set[str] = set()

    for event in events:
        if isinstance(event, HealthStateEvent):
            safety = event
            if order is not None and event.hard_cancel:
                _cancel(order, counters, hard_safety=True)
                order = None
            elif order is not None and event.health is ReplayHealth.SUSPECT:
                if selected_policy is ReplayPolicy.V4_EXACT_TARGET:
                    _cancel(order, counters)
                    order = None
                else:
                    counters.freezes += 1
            continue

        if isinstance(event, MarketTradeEvent):
            if event.event_id in seen_trade_ids:
                counters.duplicate_trades += 1
                continue
            seen_trade_ids.add(event.event_id)
            if order is not None and safety.health is not ReplayHealth.SUSPECT and not safety.hard_cancel:
                order = _apply_trade(order, event, counters)
            continue

        assert isinstance(event, QuoteTargetEvent)
        if safety.hard_cancel or safety.health is ReplayHealth.SUSPECT:
            counters.freezes += 1
            continue
        if order is None:
            order = _place(event)
            counters.placements += 1
            continue

        keep = (
            _v4_unchanged(order, event)
            if selected_policy is ReplayPolicy.V4_EXACT_TARGET
            else _v5_contains(order, event)
        )
        if keep:
            counters.keeps += 1
            # The mandate may be revised while the same exchange order and
            # its queue position remain intact.
            if selected_policy is ReplayPolicy.V5_PERSISTENT_INTENT:
                order.intent = event.intent
            continue

        _cancel(order, counters)
        counters.replacements += 1
        counters.replacement_queue_ahead += event.queue_ahead
        order = _place(event)
        counters.placements += 1

    return LifecycleReplayResult(
        policy=selected_policy,
        placement_count=counters.placements,
        cancellation_count=counters.cancellations,
        replacement_count=counters.replacements,
        keep_count=counters.keeps,
        freeze_count=counters.freezes,
        hard_safety_cancellation_count=counters.hard_safety_cancellations,
        queue_consumed_shares=counters.queue_consumed,
        queue_progress_lost_shares=counters.queue_progress_lost,
        replacement_queue_ahead_shares=counters.replacement_queue_ahead,
        simulated_fill_count=counters.fills,
        simulated_fill_shares=counters.fill_shares,
        duplicate_trade_count=counters.duplicate_trades,
        ending_order=order.snapshot() if order is not None else None,
    )


def compare_lifecycle_replays(events: Sequence[ReplayEvent]) -> LifecycleReplayComparison:
    """Apply the exact same evidence stream to both lifecycle policies."""

    immutable_events = tuple(events)
    return LifecycleReplayComparison(
        v4=replay_lifecycle(immutable_events, policy=ReplayPolicy.V4_EXACT_TARGET),
        v5=replay_lifecycle(immutable_events, policy=ReplayPolicy.V5_PERSISTENT_INTENT),
    )
