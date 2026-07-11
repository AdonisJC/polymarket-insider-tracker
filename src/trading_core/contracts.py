"""Versioned contracts shared by the new trading core.

Facts are immutable.  Mutable operational state is represented by append-only
transitions that refer back to these immutable identifiers.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from hashlib import sha256
import json
from typing import Any, Mapping, Sequence


SCHEMA_VERSION = 1


class ContractError(ValueError):
    """Raised when an object would violate an invariant at its boundary."""


class ExecutionMode(str, Enum):
    DRY_RUN = "dry_run"
    SHADOW = "shadow"
    LIVE = "live"


class IntentStatus(str, Enum):
    PROPOSED = "PROPOSED"
    RISK_RESERVED = "RISK_RESERVED"
    PREFLIGHT_OK = "PREFLIGHT_OK"
    SUBMITTING = "SUBMITTING"
    RESTING = "RESTING"
    ACKNOWLEDGED = "ACKNOWLEDGED"
    ACK_UNKNOWN = "ACK_UNKNOWN"
    PARTIAL = "PARTIAL"
    FILLED = "FILLED"
    REJECTED = "REJECTED"
    CANCELED = "CANCELED"
    EXPIRED = "EXPIRED"
    RECONCILED = "RECONCILED"


class PositionStatus(str, Enum):
    OPEN = "OPEN"
    EXIT_PLANNED = "EXIT_PLANNED"
    EXIT_SUBMITTING = "EXIT_SUBMITTING"
    CLOSED = "CLOSED"
    REDEEMABLE = "REDEEMABLE"
    REDEEMING = "REDEEMING"
    SETTLED = "SETTLED"
    CENSORED = "CENSORED"
    EXTERNAL_UNLINKED = "EXTERNAL_UNLINKED"
    QUARANTINED_EXIT_ONLY = "QUARANTINED_EXIT_ONLY"
    RECONCILE_REQUIRED = "RECONCILE_REQUIRED"


LIVE_BLOCKING_POSITION_STATUSES = frozenset(
    {
        PositionStatus.EXTERNAL_UNLINKED,
        PositionStatus.QUARANTINED_EXIT_ONLY,
        PositionStatus.REDEEMABLE,
        PositionStatus.REDEEMING,
        PositionStatus.RECONCILE_REQUIRED,
    }
)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def require_aware(value: datetime, name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ContractError(f"{name} must be timezone-aware")
    return value.astimezone(timezone.utc)


def iso_utc(value: datetime) -> str:
    return require_aware(value, "datetime").isoformat().replace("+00:00", "Z")


def parse_utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return require_aware(parsed, "datetime")


def stable_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def stable_id(namespace: str, payload: Mapping[str, Any]) -> str:
    digest = sha256(f"{namespace}:{stable_json(payload)}".encode("utf-8")).hexdigest()
    return f"{namespace}_{digest}"


@dataclass(frozen=True, slots=True)
class CanonicalEvent:
    event_id: str
    source: str
    source_id: str
    event_time: datetime
    available_at: datetime
    ingested_at: datetime
    event_type: str
    market_id: str = ""
    token_id: str = ""
    actor: str = ""
    actor_role: str = "unknown"
    economic_side: str = ""
    shares: float = 0.0
    notional_usdc: float = 0.0
    price: float | None = None
    block_number: int | None = None
    tx_hash: str = ""
    log_index: int | None = None
    normalizer_version: str = "v1"
    quality: str = "complete"
    payload: Mapping[str, Any] = field(default_factory=dict)
    schema_version: int = SCHEMA_VERSION

    def __post_init__(self) -> None:
        for name in ("event_id", "source", "source_id", "event_type"):
            if not getattr(self, name):
                raise ContractError(f"{name} is required")
        require_aware(self.event_time, "event_time")
        require_aware(self.available_at, "available_at")
        require_aware(self.ingested_at, "ingested_at")
        if self.available_at < self.event_time:
            raise ContractError("available_at cannot precede event_time")
        if self.ingested_at < self.available_at:
            raise ContractError("ingested_at cannot precede available_at")
        if self.price is not None and not 0.0 <= self.price <= 1.0:
            raise ContractError("price must be in [0, 1]")
        if self.shares < 0 or self.notional_usdc < 0:
            raise ContractError("shares and notional_usdc must be non-negative")


@dataclass(frozen=True, slots=True)
class SignalDecision:
    signal_id: str
    feature_snapshot_id: str
    model_version: str
    market_id: str
    token_id: str
    outcome: str
    as_of: datetime
    expires_at: datetime
    market_probability: float
    model_probability: float
    probability_std: float
    executable_price: float
    estimated_cost: float
    net_edge_mean: float
    net_edge_lcb: float
    probability_edge_positive: float
    max_executable_usdc: float
    decision: str
    reasons: Sequence[str] = field(default_factory=tuple)
    event_cluster_id: str = ""
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        require_aware(self.as_of, "as_of")
        require_aware(self.expires_at, "expires_at")
        for name in ("market_probability", "model_probability", "executable_price"):
            value = getattr(self, name)
            if not 0.0 <= value <= 1.0:
                raise ContractError(f"{name} must be in [0, 1]")
        if self.probability_std < 0 or self.estimated_cost < 0 or self.max_executable_usdc < 0:
            raise ContractError("uncertainty, cost, and capacity must be non-negative")
        if self.decision not in {"TRADE", "ABSTAIN"}:
            raise ContractError("decision must be TRADE or ABSTAIN")


@dataclass(frozen=True, slots=True)
class TradeIntent:
    intent_id: str
    signal_id: str
    risk_reservation_id: str
    idempotency_key: str
    mode: ExecutionMode
    market_id: str
    token_id: str
    outcome: str
    side: str
    amount_usdc: float
    max_price: float
    max_slippage_bps: int
    max_loss_usdc: float
    created_at: datetime
    expires_at: datetime
    model_version: str
    decision_snapshot_id: str
    status: IntentStatus = IntentStatus.PROPOSED
    event_cluster_id: str = ""
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        require_aware(self.created_at, "created_at")
        require_aware(self.expires_at, "expires_at")
        if self.expires_at <= self.created_at:
            raise ContractError("intent must expire after creation")
        if self.side not in {"BUY", "SELL"}:
            raise ContractError("side must be BUY or SELL")
        if self.amount_usdc <= 0 or self.max_loss_usdc <= 0:
            raise ContractError("amount and maximum loss must be positive")
        if not 0.0 < self.max_price <= 1.0:
            raise ContractError("max_price must be in (0, 1]")
        if self.max_slippage_bps < 0:
            raise ContractError("max_slippage_bps must be non-negative")


@dataclass(frozen=True, slots=True)
class Fill:
    fill_id: str
    intent_id: str
    order_attempt_id: str
    exchange_order_id: str
    market_id: str
    token_id: str
    side: str
    shares: float
    price: float
    fee_usdc: float
    occurred_at: datetime
    tx_hash: str = ""
    external_ref: str = ""

    def __post_init__(self) -> None:
        require_aware(self.occurred_at, "occurred_at")
        if self.side not in {"BUY", "SELL"}:
            raise ContractError("side must be BUY or SELL")
        if self.shares <= 0 or not 0.0 <= self.price <= 1.0 or self.fee_usdc < 0:
            raise ContractError("invalid fill economics")

    @property
    def notional_usdc(self) -> float:
        return self.shares * self.price


@dataclass(frozen=True, slots=True)
class LedgerLine:
    account: str
    asset: str
    debit: float = 0.0
    credit: float = 0.0
    valuation_usdc: float = 0.0
    memo: str = ""

    def __post_init__(self) -> None:
        if self.debit < 0 or self.credit < 0:
            raise ContractError("ledger amounts cannot be negative")
        if bool(self.debit) == bool(self.credit):
            raise ContractError("each ledger line must contain exactly one of debit or credit")


def assert_point_in_time(event: CanonicalEvent, decision_at: datetime) -> None:
    decision_at = require_aware(decision_at, "decision_at")
    if event.available_at > decision_at or event.ingested_at > decision_at:
        raise ContractError(f"event {event.event_id} was not available at decision time")
