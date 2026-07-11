"""Small, causal feature set for the first market-anchored baseline."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import math
from typing import Iterable, Mapping

from .contracts import CanonicalEvent, ContractError, assert_point_in_time, require_aware
from .wallet_intelligence import WalletProfile, cluster_addresses


@dataclass(frozen=True, slots=True)
class BookState:
    best_bid: float
    best_ask: float
    visible_ask_depth_usdc: float
    observed_at: datetime

    def __post_init__(self) -> None:
        require_aware(self.observed_at, "observed_at")
        if not (0 <= self.best_bid <= self.best_ask <= 1):
            raise ContractError("invalid bid/ask")
        if self.visible_ask_depth_usdc < 0:
            raise ContractError("visible depth cannot be negative")


class CausalFeatureBuilder:
    """Build exactly the pre-registered V1 feature family.

    All events are checked against decision time.  The result contains no
    terminal outcome, future label, mutable score, or learned position size.
    """

    def build(
        self,
        *,
        events: Iterable[CanonicalEvent],
        decision_at: datetime,
        book: BookState,
        source_trade_price: float,
        wallet_profiles: Mapping[str, WalletProfile] | None = None,
        known_clusters: Mapping[str, str] | None = None,
    ) -> dict[str, float | int]:
        decision_at = require_aware(decision_at, "decision_at")
        if book.observed_at > decision_at:
            raise ContractError("book state is from the future")
        usable = []
        for event in events:
            assert_point_in_time(event, decision_at)
            if event.event_type in {"ORDER_FILLED", "CLOB_TRADE"} and event.economic_side in {"BUY", "SELL"}:
                usable.append(event)
        if not usable:
            raise ContractError("no causal directional fills")

        latest_time = max(event.event_time for event in usable)
        signal_age_seconds = max(0.0, (decision_at - latest_time).total_seconds())
        buy_notional = sum(event.notional_usdc for event in usable if event.economic_side == "BUY")
        sell_notional = sum(event.notional_usdc for event in usable if event.economic_side == "SELL")
        net_notional = buy_notional - sell_notional
        clusters = cluster_addresses([event.actor for event in usable], known_clusters)

        weighted_reliability = 0.0
        reliability_variance = 0.0
        total_weight = 0.0
        profiles = wallet_profiles or {}
        for cluster in clusters:
            profile = profiles.get(cluster)
            if not profile:
                continue
            weight = math.sqrt(max(1.0, profile.sample_count))
            weighted_reliability += profile.reliability_offset * weight
            reliability_variance += (profile.reliability_std * weight) ** 2
            total_weight += weight
        if total_weight:
            weighted_reliability /= total_weight
            reliability_std = math.sqrt(reliability_variance) / total_weight
        else:
            reliability_std = 0.5

        spread = book.best_ask - book.best_bid
        depth = max(book.visible_ask_depth_usdc, 1e-9)
        price_absorption = max(0.0, book.best_ask - source_trade_price)
        return {
            "flow_depth_ratio": net_notional / depth,
            "independent_cluster_count": len(clusters),
            "signal_age_seconds": signal_age_seconds,
            "spread": spread,
            "visible_depth_usdc": book.visible_ask_depth_usdc,
            "follow_delay_seconds": signal_age_seconds,
            "price_absorption": price_absorption,
            "wallet_reliability_offset": weighted_reliability,
            "wallet_reliability_std": reliability_std,
        }
