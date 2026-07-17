"""Immutable quote mandates for queue-aware maker execution.

The strategy layer owns *which* prices and remaining sizes are acceptable.
An execution controller may then preserve an existing order while it remains
inside this mandate.  Keeping this contract independent from venue and store
code prevents queue-preservation policy from leaking into order persistence.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from enum import Enum
import math
from typing import Any, Mapping

from .contracts import iso_utc, require_aware, stable_id
from .maker_market_phase import MarketPhase


class QuotePurpose(str, Enum):
    ENTRY = "ENTRY"
    RESEARCH_ENTRY = "RESEARCH_ENTRY"
    RISK_REDUCING_BUY = "RISK_REDUCING_BUY"
    EXIT = "EXIT"


def _required_text(value: object, name: str) -> str:
    text = str(value or "").strip()
    if not text:
        raise ValueError(f"{name} is required")
    return text


def _decimal(value: float, name: str) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError(f"{name} must be finite")
    try:
        return Decimal(str(value))
    except InvalidOperation as exc:  # pragma: no cover - guarded by finite numeric validation
        raise ValueError(f"{name} must be finite") from exc


def _canonical_number(value: float) -> str:
    normalized = _decimal(value, "number").normalize()
    rendered = format(normalized, "f")
    return "0" if rendered in {"-0", ""} else rendered


def _aware(value: datetime, name: str) -> datetime:
    if not isinstance(value, datetime):
        raise ValueError(f"{name} must be a datetime")
    return require_aware(value, name)


@dataclass(frozen=True, slots=True)
class PriceTickRange:
    """A closed interval containing only venue-valid price ticks."""

    minimum: float
    maximum: float
    tick_size: float

    def __post_init__(self) -> None:
        minimum = _decimal(self.minimum, "minimum price")
        maximum = _decimal(self.maximum, "maximum price")
        tick = _decimal(self.tick_size, "tick size")
        if tick <= 0 or tick >= 1:
            raise ValueError("tick size must be within (0,1)")
        if minimum <= 0 or maximum >= 1 or minimum > maximum:
            raise ValueError("price range must be ordered and within (0,1)")
        if minimum % tick != 0 or maximum % tick != 0:
            raise ValueError("price range endpoints must align to the tick size")

    def contains(self, price: float) -> bool:
        try:
            candidate = _decimal(price, "price")
            minimum = Decimal(str(self.minimum))
            maximum = Decimal(str(self.maximum))
            tick = Decimal(str(self.tick_size))
        except ValueError:
            return False
        return minimum <= candidate <= maximum and candidate % tick == 0

    @property
    def ticks(self) -> tuple[float, ...]:
        minimum = Decimal(str(self.minimum))
        maximum = Decimal(str(self.maximum))
        tick = Decimal(str(self.tick_size))
        count = int((maximum - minimum) / tick)
        return tuple(float(minimum + tick * index) for index in range(count + 1))

    def identity_payload(self) -> Mapping[str, str]:
        return {
            "minimum": _canonical_number(self.minimum),
            "maximum": _canonical_number(self.maximum),
            "tick_size": _canonical_number(self.tick_size),
        }


@dataclass(frozen=True, slots=True)
class QuoteIntent:
    """A versioned, auditable authorization to keep or create one quote.

    ``intent_id`` identifies the logical quote lane and is stable across
    revisions.  ``revision_id`` commits to every safety-relevant input,
    including the source watermark and validity window.
    """

    market_id: str
    event_id: str
    token_id: str
    complement_token_id: str
    side: str
    purpose: QuotePurpose
    price_range: PriceTickRange
    minimum_remaining_size: float
    target_remaining_size: float
    maximum_remaining_size: float
    expected_net_ev_lcb_usdc: float
    condition_risk_permitted: bool
    portfolio_risk_permitted: bool
    market_phase: str
    issued_at: datetime
    valid_until: datetime
    strategy_version: str
    evidence_version: str
    watermark_identity: str
    placement_price: float | None = None
    maximum_notional_usdc: float | None = None

    def __post_init__(self) -> None:
        for field_name in (
            "market_id", "event_id", "token_id", "complement_token_id",
            "strategy_version", "evidence_version", "watermark_identity",
        ):
            object.__setattr__(self, field_name, _required_text(getattr(self, field_name), field_name))
        if self.token_id == self.complement_token_id:
            raise ValueError("token and complement token must be distinct")

        side = _required_text(self.side, "side").upper()
        if side not in {"BUY", "SELL"}:
            raise ValueError("side must be BUY or SELL")
        object.__setattr__(self, "side", side)

        try:
            purpose = self.purpose if isinstance(self.purpose, QuotePurpose) else QuotePurpose(str(self.purpose).upper())
        except ValueError as exc:
            raise ValueError(
                "purpose must be ENTRY, RESEARCH_ENTRY, RISK_REDUCING_BUY, or EXIT"
            ) from exc
        object.__setattr__(self, "purpose", purpose)
        if (
            purpose in {
                QuotePurpose.ENTRY,
                QuotePurpose.RESEARCH_ENTRY,
                QuotePurpose.RISK_REDUCING_BUY,
            }
            and side != "BUY"
        ) or (
            purpose is QuotePurpose.EXIT and side != "SELL"
        ):
            raise ValueError("entry intents must BUY and EXIT intents must SELL")

        if not isinstance(self.price_range, PriceTickRange):
            raise ValueError("price_range must be a PriceTickRange")
        placement_price = (
            self.price_range.maximum
            if self.placement_price is None and side == "BUY"
            else self.price_range.minimum
            if self.placement_price is None
            else float(self.placement_price)
        )
        if not self.price_range.contains(placement_price):
            raise ValueError("placement_price must be an authorized price tick")
        object.__setattr__(self, "placement_price", placement_price)
        minimum_size = _decimal(self.minimum_remaining_size, "minimum remaining size")
        target_size = _decimal(self.target_remaining_size, "target remaining size")
        maximum_size = _decimal(self.maximum_remaining_size, "maximum remaining size")
        if minimum_size < 0 or target_size <= 0 or maximum_size <= 0:
            raise ValueError("remaining sizes must be non-negative with a positive target and maximum")
        if not minimum_size <= target_size <= maximum_size:
            raise ValueError("remaining sizes must satisfy minimum <= target <= maximum")
        if side == "BUY":
            maximum_notional = (
                placement_price * float(target_size)
                if self.maximum_notional_usdc is None
                else float(self.maximum_notional_usdc)
            )
            if (
                not math.isfinite(maximum_notional)
                or maximum_notional <= 0
                or maximum_notional + 1e-9
                < placement_price * float(target_size)
            ):
                raise ValueError(
                    "BUY maximum_notional_usdc must cover the fresh placement"
                )
            object.__setattr__(self, "maximum_notional_usdc", maximum_notional)
        elif self.maximum_notional_usdc is not None:
            raise ValueError("SELL intents do not authorize new notional risk")

        ev_lcb = _decimal(self.expected_net_ev_lcb_usdc, "expected EV LCB")
        if purpose is QuotePurpose.ENTRY and ev_lcb <= 0:
            raise ValueError("ENTRY intent requires a positive expected EV lower bound")
        for field_name in ("condition_risk_permitted", "portfolio_risk_permitted"):
            if not isinstance(getattr(self, field_name), bool):
                raise ValueError(f"{field_name} must be boolean")
        if not self.risk_permitted:
            raise ValueError("quote intent requires condition and portfolio risk permission")

        phase_raw = self.market_phase.value if isinstance(self.market_phase, MarketPhase) else str(self.market_phase)
        try:
            phase = MarketPhase(phase_raw.strip().lower())
        except ValueError as exc:
            raise ValueError("market_phase is invalid") from exc
        object.__setattr__(self, "market_phase", phase.value)
        if phase is MarketPhase.TERMINAL:
            raise ValueError("terminal markets cannot authorize resting quotes")
        if purpose in {QuotePurpose.ENTRY, QuotePurpose.RESEARCH_ENTRY} and phase is not MarketPhase.NORMAL:
            raise ValueError("entry intents require the normal market phase")
        if purpose is QuotePurpose.RISK_REDUCING_BUY and phase not in {
            MarketPhase.NORMAL,
            MarketPhase.REDUCE_ONLY,
        }:
            raise ValueError("risk-reducing BUY intents require normal or reduce-only phase")

        issued = _aware(self.issued_at, "issued_at")
        valid_until = _aware(self.valid_until, "valid_until")
        if valid_until <= issued:
            raise ValueError("valid_until must be later than issued_at")
        object.__setattr__(self, "issued_at", issued)
        object.__setattr__(self, "valid_until", valid_until)

    @property
    def risk_permitted(self) -> bool:
        return self.condition_risk_permitted and self.portfolio_risk_permitted

    @property
    def placement_size(self) -> float:
        """Return the canonical remaining size authorized for a fresh order."""

        return self.target_remaining_size

    @property
    def intent_id(self) -> str:
        return stable_id("maker_quote_intent", self.intent_identity_payload())

    @property
    def revision_id(self) -> str:
        return stable_id("maker_quote_intent_revision", self.revision_payload())

    def intent_identity_payload(self) -> Mapping[str, Any]:
        return {
            "market_id": self.market_id,
            "event_id": self.event_id,
            "token_id": self.token_id,
            "complement_token_id": self.complement_token_id,
            "side": self.side,
            "purpose": self.purpose.value,
            "strategy_version": self.strategy_version,
            "evidence_version": self.evidence_version,
        }

    def revision_payload(self) -> Mapping[str, Any]:
        return {
            "intent_id": self.intent_id,
            "price_range": dict(self.price_range.identity_payload()),
            "placement_price": _canonical_number(float(self.placement_price)),
            "maximum_notional_usdc": (
                _canonical_number(float(self.maximum_notional_usdc))
                if self.maximum_notional_usdc is not None else None
            ),
            "minimum_remaining_size": _canonical_number(self.minimum_remaining_size),
            "target_remaining_size": _canonical_number(self.target_remaining_size),
            "maximum_remaining_size": _canonical_number(self.maximum_remaining_size),
            "expected_net_ev_lcb_usdc": _canonical_number(self.expected_net_ev_lcb_usdc),
            "condition_risk_permitted": self.condition_risk_permitted,
            "portfolio_risk_permitted": self.portfolio_risk_permitted,
            "market_phase": self.market_phase,
            "issued_at": iso_utc(self.issued_at),
            "valid_until": iso_utc(self.valid_until),
            "watermark_identity": self.watermark_identity,
        }

    def contains_existing_order(
        self,
        *,
        side: str,
        price: float,
        remaining_size: float,
        observed_at: datetime,
        strategy_version: str,
        evidence_version: str,
        watermark_identity: str,
    ) -> bool:
        """Return whether an order is still inside every mandate boundary."""

        try:
            now = _aware(observed_at, "observed_at")
            remaining = _decimal(remaining_size, "remaining size")
        except (ValueError, TypeError):
            return False
        if not self.issued_at <= now < self.valid_until or not self.risk_permitted:
            return False
        if str(side or "").strip().upper() != self.side:
            return False
        if str(strategy_version or "").strip() != self.strategy_version:
            return False
        if str(evidence_version or "").strip() != self.evidence_version:
            return False
        if str(watermark_identity or "").strip() != self.watermark_identity:
            return False
        if remaining <= 0 or not (
            Decimal(str(self.minimum_remaining_size))
            <= remaining
            <= Decimal(str(self.maximum_remaining_size))
        ):
            return False
        return self.price_range.contains(price)
