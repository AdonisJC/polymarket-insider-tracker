"""Avellaneda-Stoikov market-making strategy for Polymarket CLOB.

The strategy maintains two-sided quotes (bid + ask) around a reservation price
that shifts based on inventory.  In cold start (no training data), the model
defaults to quoting at the current best bid/ask with a minimum spread, which
means the maker earns the spread without needing to predict price direction.

Key formula (simplified Avellaneda-Stoikov):

    reservation_price = mid_price - gamma * inventory_shares
    half_spread = gamma * sigma^2 / 2 + (1 / gamma) * ln(1 + gamma / k)

Where:
    gamma  = risk aversion coefficient (higher = tighter inventory control)
    sigma  = recent price volatility (from CLOB_TRADE events)
    k      = order arrival intensity (estimated from fill frequency)
    inventory = net position in shares (positive = long, negative = short)

In practice for Polymarket with small capital, we simplify further:
    bid_price = max(best_bid, reservation_price - half_spread)
    ask_price = min(best_ask, reservation_price + half_spread)

POST_ONLY orders ensure we never cross the spread (never pay it, only earn it).
"""

from __future__ import annotations

from dataclasses import dataclass
import logging
import math
from typing import Any, Mapping

from .book_builder import OrderBook

LOGGER = logging.getLogger(__name__)

_MIN_SIGMA = 0.01
_DEFAULT_K = 25.0


@dataclass(frozen=True, slots=True)
class MakerQuote:
    token_id: str
    bid_price: float
    ask_price: float
    bid_size: float
    ask_size: float
    reservation_price: float
    half_spread: float
    mid_price: float
    spread: float
    inventory_shares: float
    sigma: float
    reason: str
    bid_half_spread: float = 0.0
    ask_half_spread: float = 0.0


class MarketMakerStrategy:
    """Compute two-sided quotes for a token given its live book and inventory.

    The strategy is stateless per quote: it reads the current book and
    inventory, then returns the optimal bid/ask.  The caller (maker_worker)
    is responsible for submitting, canceling, and tracking orders.
    """

    def __init__(
        self,
        *,
        gamma: float = 0.1,
        min_spread: float = 0.02,
        max_spread: float = 0.15,
        order_size_usdc: float = 5.0,
        max_inventory_usdc: float = 50.0,
    ):
        self.gamma = max(0.01, float(gamma))
        self.min_spread = max(0.0002, float(min_spread))
        self.max_spread = min(0.50, float(max_spread))
        self.order_size_usdc = max(1.0, float(order_size_usdc))
        self.max_inventory_usdc = max(1.0, float(max_inventory_usdc))

    def quote(
        self,
        book: OrderBook,
        *,
        inventory_shares: float = 0.0,
        inventory_cost_usdc: float = 0.0,
        sigma: float = 0.0,
        k: float = _DEFAULT_K,
        horizon_seconds: float = 5.0,
        toxicity: float = 0.0,
        markout_60s: float | None = None,
        exit_half_spread: float = 0.0,
        markout_60s_buy: float | None = None,
        markout_60s_sell: float | None = None,
        exit_half_spread_buy: float = 0.0,
        exit_half_spread_sell: float = 0.0,
    ) -> MakerQuote | None:
        if not book.is_two_sided():
            return None

        best_bid = book.best_bid()
        best_ask = book.best_ask()
        if best_bid is None or best_ask is None:
            return None

        mid = (best_bid.price + best_ask.price) / 2.0
        market_spread = best_ask.price - best_bid.price

        if sigma <= 0:
            sigma = max(_MIN_SIGMA, market_spread / 2.0)

        gamma = self.gamma
        inventory = inventory_shares

        if abs(inventory * mid) > self.max_inventory_usdc:
            side_to_reduce = "SELL" if inventory > 0 else "BUY"
            return self._skew_to_reduce(
                book, mid, market_spread, inventory, sigma, side_to_reduce
            )

        tick = max(0.0001, float(book.tick_size))
        tick_decimals = max(0, int(round(-math.log10(tick))))
        horizon = max(0.25, float(horizon_seconds))
        arrival_sensitivity = max(0.01, float(k))
        reservation = mid - gamma * inventory * sigma * sigma * horizon
        half_spread = (
            gamma * sigma * sigma * horizon / 2.0
            + (1.0 / gamma) * math.log(1.0 + gamma / arrival_sensitivity)
        )
        half_spread *= 1.0 + 2.0 * max(0.0, min(1.0, float(toxicity)))

        legacy_adverse = 0.0
        if markout_60s is not None:
            legacy_adverse = max(0.0, -float(markout_60s) + float(exit_half_spread))

        bid_adverse = legacy_adverse
        if markout_60s_buy is not None:
            bid_adverse = max(bid_adverse, -float(markout_60s_buy) + float(exit_half_spread_buy))

        ask_adverse = legacy_adverse
        if markout_60s_sell is not None:
            ask_adverse = max(ask_adverse, -float(markout_60s_sell) + float(exit_half_spread_sell))

        half_spread = max(half_spread, bid_adverse, ask_adverse)
        half_spread = max(max(self.min_spread, tick * 2) / 2.0, min(self.max_spread / 2.0, half_spread))

        bid_extra = max(0.0, bid_adverse - half_spread)
        ask_extra = max(0.0, ask_adverse - half_spread)

        bid_price = round(math.floor((reservation - half_spread - bid_extra) / tick + 1e-9) * tick, tick_decimals)
        ask_price = round(math.ceil((reservation + half_spread + ask_extra) / tick - 1e-9) * tick, tick_decimals)

        bid_price = min(bid_price, best_ask.price - tick)
        ask_price = max(ask_price, best_bid.price + tick)

        # Post-only clipping above consumes venue floats and may overwrite the
        # first quantization.  Re-quantize once at the strategy boundary so
        # economics, condition risk, QuoteIntent and the venue all see the same
        # discrete prices.
        bid_price = round(
            math.floor(bid_price / tick + 1e-9) * tick,
            tick_decimals,
        )
        ask_price = round(
            math.ceil(ask_price / tick - 1e-9) * tick,
            tick_decimals,
        )

        bid_price = max(0.01, min(0.99, bid_price))
        ask_price = max(0.01, min(0.99, ask_price))

        if ask_price <= bid_price:
            return None

        size = self.order_size_usdc
        bid_size = self._floor_size(size / bid_price) if bid_price > 0 else 0.0
        # A synthetic short's worst-case loss is (1-price) per share.  Sizing
        # sells by sale notional would create enormous tail exposure near zero.
        ask_size = self._floor_size(size / max(1.0 - ask_price, book.tick_size))

        if bid_size < 1.0 or ask_size < 1.0:
            return None

        return MakerQuote(
            token_id=book.token_id,
            bid_price=bid_price,
            ask_price=ask_price,
            bid_size=bid_size,
            ask_size=ask_size,
            reservation_price=reservation,
            half_spread=half_spread,
            mid_price=mid,
            spread=ask_price - bid_price,
            inventory_shares=inventory,
            sigma=sigma,
            reason="avellaneda_stoikov_inventory_aware_touch",
            bid_half_spread=half_spread + bid_extra,
            ask_half_spread=half_spread + ask_extra,
        )

    def _skew_to_reduce(
        self,
        book: OrderBook,
        mid: float,
        market_spread: float,
        inventory: float,
        sigma: float,
        side: str,
    ) -> MakerQuote:
        best_bid = book.best_bid()
        best_ask = book.best_ask()
        if best_bid is None or best_ask is None:
            return None

        if side == "SELL":
            ask_price = best_ask.price
            bid_price = round(max(0.01, best_bid.price - market_spread), 3)
            ask_size = self._floor_size(self.order_size_usdc / ask_price)
            bid_size = 0.0
        else:
            bid_price = best_bid.price
            ask_price = round(min(0.99, best_ask.price + market_spread), 3)
            bid_size = self._floor_size(self.order_size_usdc / bid_price)
            ask_size = 0.0

        return MakerQuote(
            token_id=book.token_id,
            bid_price=bid_price,
            ask_price=ask_price,
            bid_size=bid_size,
            ask_size=ask_size,
            reservation_price=mid,
            half_spread=market_spread / 2.0,
            mid_price=mid,
            spread=ask_price - bid_price,
            inventory_shares=inventory,
            sigma=sigma,
            reason=f"inventory_reduce_{side.lower()}",
        )

    @staticmethod
    def _floor_size(value: float) -> float:
        """Never round a requested risk budget upward at 2-share precision."""
        return math.floor(max(0.0, float(value)) * 100.0 + 1e-9) / 100.0


def estimate_sigma(
    recent_prices: list[float],
    window: int = 50,
    sample_interval_seconds: float = 1.0,
) -> float:
    """Estimate price volatility from a series of recent trade prices.

    Returns the standard deviation of log returns, annualized to seconds.
    For Polymarket, this is a rough estimate — we just need it to scale
    the spread, not for precise options pricing.
    """
    if len(recent_prices) < 3:
        return _MIN_SIGMA
    trimmed = recent_prices[-window:]
    returns: list[float] = []
    for i in range(1, len(trimmed)):
        prev = trimmed[i - 1]
        curr = trimmed[i]
        if 0 < prev < 1 and 0 < curr < 1:
            log_ret = math.log(curr / prev) if curr > 0 and prev > 0 else 0.0
            returns.append(log_ret)
    if len(returns) < 2:
        return _MIN_SIGMA
    mean = sum(returns) / len(returns)
    variance = sum((r - mean) ** 2 for r in returns) / len(returns)
    sigma = math.sqrt(max(variance, 0.0)) / math.sqrt(max(0.001, sample_interval_seconds))
    return max(_MIN_SIGMA, sigma)
