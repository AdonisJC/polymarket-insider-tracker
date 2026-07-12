"""Shared Shadow/Live quote executability policy.

The policy never creates inventory.  A SELL is executable only from confirmed
token inventory or from an explicitly pre-positioned full-set bucket.  The
bucket represents outcome tokens that have already been split before quoting;
it is not permission to perform an automatic on-chain split.

Keeping this module pure makes Shadow obey the same cash and inventory
constraints as Live while leaving chain operations behind a separate,
explicitly authorized boundary.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import math
from typing import Mapping


@dataclass(frozen=True, slots=True)
class MakerInventoryAvailability:
    """Net available balances after any external reservations.

    ``token_shares`` excludes shares assigned to ``prepositioned_full_sets``;
    this avoids double counting.  Each pre-positioned binary full set supplies
    one share of each outcome token and can therefore back a SELL of either
    token up to the stated amount.
    """

    cash_usdc: float
    token_shares: Mapping[str, float] = field(default_factory=dict)
    prepositioned_full_sets: float = 0.0
    full_set_token_ids: tuple[str, str] | None = None

    def __post_init__(self) -> None:
        if not math.isfinite(float(self.cash_usdc)) or float(self.cash_usdc) < 0:
            raise ValueError("cash_usdc must be finite and non-negative")
        if not math.isfinite(float(self.prepositioned_full_sets)) or float(self.prepositioned_full_sets) < 0:
            raise ValueError("prepositioned_full_sets must be finite and non-negative")
        if self.prepositioned_full_sets > 0:
            if self.full_set_token_ids is None or len(set(self.full_set_token_ids)) != 2:
                raise ValueError("pre-positioned full sets require two distinct outcome token ids")
            if not all(str(token_id) for token_id in self.full_set_token_ids):
                raise ValueError("full-set outcome token ids cannot be empty")
        for token_id, shares in self.token_shares.items():
            if not str(token_id):
                raise ValueError("token inventory requires a token id")
            if not math.isfinite(float(shares)) or float(shares) < 0:
                raise ValueError("token shares must be finite and non-negative")

    def sellable_shares(self, token_id: str) -> float:
        full_set_shares = (
            float(self.prepositioned_full_sets)
            if self.full_set_token_ids is not None and token_id in self.full_set_token_ids
            else 0.0
        )
        return max(0.0, float(self.token_shares.get(token_id, 0.0))) + full_set_shares


@dataclass(frozen=True, slots=True)
class MakerQuoteRequest:
    token_id: str
    side: str
    price: float
    requested_size: float
    minimum_order_shares: float = 1.0
    minimum_order_notional_usdc: float = 1.0

    def __post_init__(self) -> None:
        if not self.token_id:
            raise ValueError("token_id is required")
        if self.side.upper() not in {"BUY", "SELL"}:
            raise ValueError("side must be BUY or SELL")
        for name in ("price", "requested_size", "minimum_order_shares", "minimum_order_notional_usdc"):
            value = float(getattr(self, name))
            if not math.isfinite(value) or value < 0:
                raise ValueError(f"{name} must be finite and non-negative")
        if not 0 < float(self.price) < 1:
            raise ValueError("price must be within (0, 1)")


@dataclass(frozen=True, slots=True)
class ExecutableSideDecision:
    token_id: str
    side: str
    allowed: bool
    requested_size: float
    executable_size: float
    limiting_balance: str
    reason: str
    automatic_split_performed: bool = False


@dataclass(frozen=True, slots=True)
class ExecutableQuoteSides:
    buy: ExecutableSideDecision
    sell: ExecutableSideDecision


class ShadowLiveExecutabilityPolicy:
    """Compute executable quote size without mutating balances or splitting."""

    def evaluate(
        self,
        request: MakerQuoteRequest,
        availability: MakerInventoryAvailability,
    ) -> ExecutableSideDecision:
        side = request.side.upper()
        requested = float(request.requested_size)
        if side == "BUY":
            capacity = float(availability.cash_usdc) / float(request.price)
            limiting = "cash_usdc"
            reason = "BUY size is limited by confirmed available cash"
        else:
            capacity = availability.sellable_shares(request.token_id)
            limiting = "confirmed_token_inventory"
            reason = "SELL size is limited by confirmed token and pre-positioned full-set inventory"

        executable = min(requested, max(0.0, capacity))
        notional = executable * float(request.price)
        allowed = (
            executable + 1e-12 >= float(request.minimum_order_shares)
            and notional + 1e-12 >= float(request.minimum_order_notional_usdc)
        )
        if executable <= 1e-12 and side == "SELL":
            reason = "SELL blocked: no confirmed token or pre-positioned full-set inventory; naked SELL is forbidden"
        elif executable <= 1e-12:
            reason = "BUY blocked: no confirmed available cash"
        elif not allowed:
            reason = "available balance cannot satisfy the exchange minimum order"
        elif executable + 1e-12 < requested:
            reason += "; requested size was conservatively reduced"
        else:
            reason += "; requested size is fully executable"

        return ExecutableSideDecision(
            token_id=request.token_id,
            side=side,
            allowed=allowed,
            requested_size=requested,
            executable_size=executable if allowed else 0.0,
            limiting_balance=limiting,
            reason=reason,
            automatic_split_performed=False,
        )

    def evaluate_two_sided(
        self,
        *,
        token_id: str,
        bid_price: float,
        bid_size: float,
        ask_price: float,
        ask_size: float,
        availability: MakerInventoryAvailability,
        minimum_order_shares: float = 1.0,
        minimum_order_notional_usdc: float = 1.0,
    ) -> ExecutableQuoteSides:
        """Evaluate both quote sides against the same deployable balances."""

        buy = self.evaluate(MakerQuoteRequest(
            token_id=token_id,
            side="BUY",
            price=bid_price,
            requested_size=bid_size,
            minimum_order_shares=minimum_order_shares,
            minimum_order_notional_usdc=minimum_order_notional_usdc,
        ), availability)
        sell = self.evaluate(MakerQuoteRequest(
            token_id=token_id,
            side="SELL",
            price=ask_price,
            requested_size=ask_size,
            minimum_order_shares=minimum_order_shares,
            minimum_order_notional_usdc=minimum_order_notional_usdc,
        ), availability)
        return ExecutableQuoteSides(buy=buy, sell=sell)
