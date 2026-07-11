"""Net-cost edge decisions with explicit uncertainty and abstention."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from statistics import NormalDist
from typing import Any, Mapping, Optional

from .contracts import SignalDecision, stable_id


def _clamp_probability(value: float) -> float:
    return min(1.0, max(0.0, float(value)))


@dataclass(frozen=True)
class NetEdgeConfig:
    confidence: float = 0.95
    minimum_probability_positive: float = 0.95
    minimum_net_edge: float = 0.0
    minimum_expected_profit: float = 0.0


class NetEdgeSignalEngine:
    def __init__(self, config: Optional[NetEdgeConfig] = None):
        self.config = config or NetEdgeConfig()
        if not 0.5 < self.config.confidence < 1.0:
            raise ValueError("confidence must be between 0.5 and 1")
        if not 0.5 <= self.config.minimum_probability_positive <= 1.0:
            raise ValueError("minimum_probability_positive must be in [0.5, 1]")

    def evaluate(
        self,
        *,
        probability: float,
        probability_standard_error: float,
        executable_price: float,
        fee: float = 0.0,
        slippage: float = 0.0,
        latency_cost: float = 0.0,
        other_cost: float = 0.0,
        cost_standard_error: float = 0.0,
        size: float = 1.0,
        market_probability: Optional[float] = None,
        signal_id: str = "",
        feature_snapshot_id: str = "",
        model_version: str = "market_anchored_hierarchical_v1",
        market_id: str = "",
        token_id: str = "",
        outcome: str = "",
        as_of: Optional[datetime] = None,
        expires_at: Optional[datetime] = None,
        event_cluster_id: str = "",
        metadata: Optional[Mapping[str, Any]] = None,
    ) -> SignalDecision:
        values = (
            probability,
            probability_standard_error,
            executable_price,
            fee,
            slippage,
            latency_cost,
            other_cost,
            cost_standard_error,
            size,
        )
        if not all(math.isfinite(float(value)) for value in values):
            raise ValueError("edge inputs must be finite")
        probability = _clamp_probability(probability)
        executable_price = float(executable_price)
        if not 0.0 <= executable_price <= 1.0:
            raise ValueError("executable price must be in [0, 1]")
        probability_standard_error = max(0.0, float(probability_standard_error))
        cost_standard_error = max(0.0, float(cost_standard_error))
        size = max(0.0, float(size))
        total_cost = max(0.0, float(fee)) + max(0.0, float(slippage)) + max(0.0, float(latency_cost)) + max(0.0, float(other_cost))
        gross_edge = probability - executable_price
        expected_net_edge = gross_edge - total_cost
        net_edge_standard_error = math.sqrt(probability_standard_error**2 + cost_standard_error**2)
        z_value = NormalDist().inv_cdf(self.config.confidence)
        lower_bound = expected_net_edge - z_value * net_edge_standard_error
        if net_edge_standard_error <= 0:
            probability_positive = 1.0 if expected_net_edge > 0 else (0.5 if expected_net_edge == 0 else 0.0)
        else:
            probability_positive = NormalDist().cdf(expected_net_edge / net_edge_standard_error)
        expected_profit = size * expected_net_edge
        lower_bound_profit = size * lower_bound

        blockers = []
        if size <= 0:
            blockers.append("non-positive size")
        if lower_bound <= self.config.minimum_net_edge:
            blockers.append("net edge lower bound is not positive enough")
        if probability_positive < self.config.minimum_probability_positive:
            blockers.append("probability of positive net edge is below threshold")
        if expected_profit < self.config.minimum_expected_profit:
            blockers.append("expected dollar profit is below the economic minimum")
        decision = "ABSTAIN" if blockers else "TRADE"
        reasons = tuple(blockers) if blockers else ("positive net-cost edge with sufficient confidence",)
        as_of = as_of or datetime.now(timezone.utc)
        expires_at = expires_at or (as_of + timedelta(minutes=5))
        benchmark = executable_price if market_probability is None else _clamp_probability(market_probability)
        identity_payload = {
            "feature_snapshot_id": feature_snapshot_id,
            "model_version": model_version,
            "market_id": market_id,
            "token_id": token_id,
            "outcome": outcome,
            "as_of": as_of.isoformat(),
        }
        signal_id = signal_id or stable_id("signal", identity_payload)
        enriched_metadata = dict(metadata or {})
        enriched_metadata.update(
            {
                "gross_edge": gross_edge,
                "net_edge_standard_error": net_edge_standard_error,
                "expected_profit": expected_profit,
                "lower_bound_profit": lower_bound_profit,
                "fee": max(0.0, float(fee)),
                "slippage": max(0.0, float(slippage)),
                "latency_cost": max(0.0, float(latency_cost)),
                "other_cost": max(0.0, float(other_cost)),
            }
        )
        return SignalDecision(
            signal_id=signal_id,
            feature_snapshot_id=feature_snapshot_id,
            model_version=model_version,
            market_id=market_id,
            token_id=token_id,
            outcome=outcome,
            as_of=as_of,
            expires_at=expires_at,
            market_probability=benchmark,
            model_probability=probability,
            probability_std=probability_standard_error,
            executable_price=executable_price,
            estimated_cost=total_cost,
            net_edge_mean=expected_net_edge,
            net_edge_lcb=lower_bound,
            probability_edge_positive=probability_positive,
            max_executable_usdc=size,
            decision=decision,
            reasons=reasons,
            event_cluster_id=event_cluster_id,
            metadata=enriched_metadata,
        )

    def evaluate_estimate(self, estimate: Any, **kwargs: Any) -> SignalDecision:
        probability = float(getattr(estimate, "probability"))
        standard_error = getattr(estimate, "standard_error", getattr(estimate, "stddev", 0.0))
        kwargs.setdefault("market_probability", float(getattr(estimate, "market_probability", kwargs.get("executable_price", 0.0))))
        return self.evaluate(
            probability=probability,
            probability_standard_error=float(standard_error),
            **kwargs,
        )


def evaluate_net_edge(**kwargs: Any) -> SignalDecision:
    """Convenience wrapper using the default conservative decision contract."""

    return NetEdgeSignalEngine().evaluate(**kwargs)
