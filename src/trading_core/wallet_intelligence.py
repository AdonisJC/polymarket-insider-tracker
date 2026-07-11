"""Point-in-time wallet-cluster evidence and conservative role inference."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import math
from typing import Iterable, Mapping, Sequence

from .contracts import ContractError, require_aware


@dataclass(frozen=True, slots=True)
class WalletObservation:
    wallet_cluster_id: str
    market_id: str
    token_id: str
    direction: str
    trade_probability: float
    notional_usdc: float
    occurred_at: datetime
    available_at: datetime
    markout_5m: float | None = None
    markout_1h: float | None = None
    resolved_outcome: int | None = None

    def __post_init__(self) -> None:
        require_aware(self.occurred_at, "occurred_at")
        require_aware(self.available_at, "available_at")
        if not self.wallet_cluster_id:
            raise ContractError("wallet_cluster_id is required")
        if self.direction not in {"BUY", "SELL"}:
            raise ContractError("direction must be BUY or SELL")
        if not 0 <= self.trade_probability <= 1 or self.notional_usdc < 0:
            raise ContractError("invalid wallet observation economics")
        if self.resolved_outcome not in {None, 0, 1}:
            raise ContractError("resolved_outcome must be 0, 1, or None")


@dataclass(frozen=True, slots=True)
class WalletProfile:
    wallet_cluster_id: str
    role: str
    reliability_offset: float
    reliability_std: float
    sample_count: int
    independent_event_count: int
    two_sided_ratio: float
    concentration: float
    as_of: datetime


class WalletProfiler:
    """Builds a deliberately modest profile from data available at ``as_of``.

    ``reliability_offset`` measures directional excess over the price paid.  A
    Gaussian prior centered at zero shrinks small histories back to no edge.
    It is a research feature, never a direct permission to trade.
    """

    def __init__(self, prior_strength: float = 30.0):
        if prior_strength <= 0:
            raise ValueError("prior_strength must be positive")
        self.prior_strength = float(prior_strength)

    def profile(
        self,
        wallet_cluster_id: str,
        observations: Iterable[WalletObservation],
        *,
        as_of: datetime,
    ) -> WalletProfile:
        as_of = require_aware(as_of, "as_of")
        rows = [
            row
            for row in observations
            if row.wallet_cluster_id == wallet_cluster_id and row.available_at <= as_of
        ]
        resolved = [row for row in rows if row.resolved_outcome is not None]
        residuals = []
        for row in resolved:
            signed_outcome = float(row.resolved_outcome)
            residual = signed_outcome - row.trade_probability
            if row.direction == "SELL":
                residual = -residual
            residuals.append(residual)
        posterior_n = self.prior_strength + len(residuals)
        mean = sum(residuals) / posterior_n
        empirical_variance = (
            sum((value - mean) ** 2 for value in residuals) / max(1, len(residuals) - 1)
            if len(residuals) > 1
            else 0.25
        )
        standard_error = math.sqrt(max(1e-9, empirical_variance) / posterior_n)

        buys = sum(1 for row in rows if row.direction == "BUY")
        sells = len(rows) - buys
        two_sided_ratio = min(buys, sells) / max(1, max(buys, sells))
        events = {row.market_id for row in resolved if row.market_id}
        market_counts: dict[str, int] = {}
        for row in rows:
            market_counts[row.market_id] = market_counts.get(row.market_id, 0) + 1
        concentration = max(market_counts.values(), default=0) / max(1, len(rows))

        if len(rows) < 5:
            role = "insufficient_evidence"
        elif two_sided_ratio >= 0.60:
            role = "market_maker_or_arbitrage"
        elif abs(mean) <= standard_error:
            role = "noise_or_unproven"
        elif mean > 0:
            role = "directional_informative_candidate"
        else:
            role = "directional_adverse_candidate"
        return WalletProfile(
            wallet_cluster_id=wallet_cluster_id,
            role=role,
            reliability_offset=mean,
            reliability_std=standard_error,
            sample_count=len(resolved),
            independent_event_count=len(events),
            two_sided_ratio=two_sided_ratio,
            concentration=concentration,
            as_of=as_of,
        )


def cluster_addresses(addresses: Sequence[str], known_clusters: Mapping[str, str] | None = None) -> tuple[str, ...]:
    """Return independent cluster identifiers without pretending aliases are independent."""

    mapping = {key.lower(): value for key, value in (known_clusters or {}).items()}
    clusters = {mapping.get(address.lower(), address.lower()) for address in addresses if address}
    return tuple(sorted(clusters))
