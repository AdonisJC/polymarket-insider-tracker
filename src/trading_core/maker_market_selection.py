"""Conservative, explainable market selection for the maker strategy.

The selector deliberately separates *market discovery* from *quote execution*.
It accepts a catalog-like market object plus forward-only observations and
returns a score with named components.  Missing observations reduce both the
relevant component and overall confidence; they are never silently replaced
with optimistic values.

All thresholds are policy inputs rather than market-specific exceptions.  The
module performs no I/O and can therefore be used unchanged by shadow, live,
and replay workers.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import math
from typing import Mapping, Protocol, Sequence


class MakerMarketLike(Protocol):
    """Structural subset shared by ``maker_worker.TargetMarket`` and fixtures."""

    market_id: str
    token_ids: tuple[str, str]
    liquidity_usdc: float
    end_date: str
    risk_cutoff: str
    reward_pool_usdc: float
    min_incentive_size: float
    max_incentive_spread: float


@dataclass(frozen=True, slots=True)
class MakerMarketStatistics:
    """Forward observations used to judge whether a proposed quote is economic.

    ``maker_markout_*`` values are signed price changes from the maker's point
    of view: positive is favorable and negative is adverse.  For example,
    ``-0.01`` means a one-cent adverse move after the fill.

    ``quote_distance_from_mid_cents`` uses the same cent unit as Polymarket's
    reward ``max_incentive_spread`` field.  Depths and order notional are USDC.
    A value of ``None`` means that evidence is unavailable, not zero.
    """

    trade_arrival_rate_per_minute: float | None = None
    queue_ahead_shares: float | None = None
    quoted_size_shares: float | None = None
    order_notional_usdc: float | None = None
    book_depth_usdc: float | None = None
    exit_depth_usdc: float | None = None
    quote_distance_from_mid_cents: float | None = None
    maker_markout_1s: float | None = None
    maker_markout_10s: float | None = None
    maker_markout_60s: float | None = None
    markout_sample_count: int | None = None
    maker_markout_stderr: float | None = None
    quote_horizon_seconds: float | None = None
    exit_half_spread_cents: float | None = None

    def __post_init__(self) -> None:
        non_negative = (
            "trade_arrival_rate_per_minute",
            "queue_ahead_shares",
            "quoted_size_shares",
            "order_notional_usdc",
            "book_depth_usdc",
            "exit_depth_usdc",
            "quote_distance_from_mid_cents",
        )
        for name in non_negative:
            value = getattr(self, name)
            if value is not None and (not math.isfinite(float(value)) or float(value) < 0):
                raise ValueError(f"{name} must be finite and non-negative")
        for name in ("maker_markout_1s", "maker_markout_10s", "maker_markout_60s"):
            value = getattr(self, name)
            if value is not None and not math.isfinite(float(value)):
                raise ValueError(f"{name} must be finite")
        if self.markout_sample_count is not None and self.markout_sample_count < 0:
            raise ValueError("markout_sample_count must be non-negative")
        for name in ("maker_markout_stderr", "quote_horizon_seconds", "exit_half_spread_cents"):
            value = getattr(self, name)
            if value is not None and (not math.isfinite(float(value)) or float(value) < 0):
                raise ValueError(f"{name} must be finite and non-negative")


@dataclass(frozen=True, slots=True)
class MarketSelectionPolicy:
    """Generic calibration scales for explainable maker-market scoring."""

    minimum_score: float = 55.0
    arrival_reference_per_minute: float = 1.0
    depth_reference_multiple: float = 5.0
    hard_stop_hours_to_resolution: float = 24.0
    full_resolution_score_hours: float = 168.0
    missing_component_score: float = 0.15
    confidence_floor: float = 0.35
    min_ev_samples: int = 30
    one_sided_z: float = 1.6448536269514722
    min_quote_ev_lcb_usdc: float = 0.0
    weights: Mapping[str, float] = field(default_factory=lambda: {
        "trade_arrival": 0.20,
        "queue_position": 0.15,
        "book_depth": 0.10,
        "exit_depth": 0.15,
        "markout": 0.25,
        "reward_eligibility": 0.10,
        "resolution_risk": 0.05,
    })

    def __post_init__(self) -> None:
        if not 0 <= self.minimum_score <= 100:
            raise ValueError("minimum_score must be within [0, 100]")
        if self.arrival_reference_per_minute <= 0 or self.depth_reference_multiple <= 0:
            raise ValueError("normalization references must be positive")
        if self.hard_stop_hours_to_resolution < 0:
            raise ValueError("hard_stop_hours_to_resolution must be non-negative")
        if self.full_resolution_score_hours <= self.hard_stop_hours_to_resolution:
            raise ValueError("full resolution horizon must exceed the hard stop")
        if not 0 <= self.missing_component_score <= 1 or not 0 <= self.confidence_floor <= 1:
            raise ValueError("missing/confidence scores must be within [0, 1]")
        if self.min_ev_samples <= 1 or self.one_sided_z <= 0:
            raise ValueError("quote EV sample and confidence policy must be positive")
        expected = {
            "trade_arrival", "queue_position", "book_depth", "exit_depth",
            "markout", "reward_eligibility", "resolution_risk",
        }
        if set(self.weights) != expected:
            raise ValueError("weights must define every supported component exactly once")
        if any(float(weight) < 0 for weight in self.weights.values()):
            raise ValueError("weights cannot be negative")
        if not math.isclose(sum(float(weight) for weight in self.weights.values()), 1.0, abs_tol=1e-9):
            raise ValueError("weights must sum to 1")


@dataclass(frozen=True, slots=True)
class MarketEconomicsScore:
    market_id: str
    score: float
    economically_eligible: bool
    evidence_ratio: float
    component_scores: Mapping[str, float]
    reasons: tuple[str, ...]
    missing_fields: tuple[str, ...]
    fill_probability: float | None
    expected_net_ev_usdc: float | None
    expected_net_ev_lcb_usdc: float | None
    expected_value_eligible: bool


class MakerMarketEconomicsSelector:
    """Rank a market by executable economics rather than static liquidity alone."""

    _EVIDENCE_FIELDS: Sequence[str] = (
        "trade_arrival_rate_per_minute",
        "queue_ahead_shares",
        "quoted_size_shares",
        "order_notional_usdc",
        "book_depth_usdc",
        "exit_depth_usdc",
        "quote_distance_from_mid_cents",
        "maker_markout_1s",
        "maker_markout_10s",
        "maker_markout_60s",
    )

    def __init__(self, policy: MarketSelectionPolicy | None = None):
        self.policy = policy or MarketSelectionPolicy()

    def score(
        self,
        market: MakerMarketLike,
        statistics: MakerMarketStatistics,
        *,
        observed_at: datetime | None = None,
    ) -> MarketEconomicsScore:
        now = observed_at or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)

        missing = tuple(
            name for name in self._EVIDENCE_FIELDS if getattr(statistics, name) is None
        )
        evidence_ratio = 1.0 - len(missing) / len(self._EVIDENCE_FIELDS)
        reasons: list[str] = []

        components = {
            "trade_arrival": self._arrival_score(statistics, reasons),
            "queue_position": self._queue_score(statistics, reasons),
            "book_depth": self._depth_score(statistics.book_depth_usdc, statistics, "book", reasons),
            "exit_depth": self._depth_score(statistics.exit_depth_usdc, statistics, "exit", reasons),
            "markout": self._markout_score(statistics, reasons),
            "reward_eligibility": self._reward_score(market, statistics, reasons),
            "resolution_risk": self._resolution_score(
                str(getattr(market, "risk_cutoff", "") or market.end_date), now, reasons,
            ),
        }
        fill_probability, expected_ev, expected_ev_lcb, ev_eligible = self._expected_quote_value(
            statistics,
            reasons,
        )
        raw = sum(components[name] * float(self.policy.weights[name]) for name in components)
        confidence = self.policy.confidence_floor + (1.0 - self.policy.confidence_floor) * evidence_ratio
        final = 100.0 * raw * confidence

        hours = self._hours_to_resolution(str(getattr(market, "risk_cutoff", "") or market.end_date), now)
        hard_stop = hours is None or hours <= self.policy.hard_stop_hours_to_resolution
        if hours is None:
            reasons.append("resolution timestamp is missing or invalid")
        elif hours <= self.policy.hard_stop_hours_to_resolution:
            reasons.append("market is inside the resolution hard-stop window")
        if missing:
            reasons.append(f"evidence incomplete: {len(missing)} of {len(self._EVIDENCE_FIELDS)} fields missing")

        score = round(max(0.0, min(100.0, final)), 6)
        eligible = not hard_stop and score >= self.policy.minimum_score
        if not eligible and not hard_stop:
            reasons.append(f"economic score {score:.2f} is below minimum {self.policy.minimum_score:.2f}")
        return MarketEconomicsScore(
            market_id=str(market.market_id),
            score=score,
            economically_eligible=eligible,
            evidence_ratio=round(evidence_ratio, 6),
            component_scores={key: round(value, 6) for key, value in components.items()},
            reasons=tuple(dict.fromkeys(reasons)),
            missing_fields=missing,
            fill_probability=None if fill_probability is None else round(fill_probability, 8),
            expected_net_ev_usdc=None if expected_ev is None else round(expected_ev, 8),
            expected_net_ev_lcb_usdc=None if expected_ev_lcb is None else round(expected_ev_lcb, 8),
            expected_value_eligible=ev_eligible,
        )

    def rank(
        self,
        candidates: Sequence[tuple[MakerMarketLike, MakerMarketStatistics]],
        *,
        observed_at: datetime | None = None,
    ) -> list[MarketEconomicsScore]:
        """Return deterministic best-first scores, retaining rejected evidence."""

        scores = [self.score(market, stats, observed_at=observed_at) for market, stats in candidates]
        return sorted(scores, key=lambda row: (-int(row.economically_eligible), -row.score, row.market_id))

    def _arrival_score(self, stats: MakerMarketStatistics, reasons: list[str]) -> float:
        value = stats.trade_arrival_rate_per_minute
        if value is None:
            reasons.append("trade-arrival evidence is missing")
            return self.policy.missing_component_score
        score = float(value) / (float(value) + self.policy.arrival_reference_per_minute)
        if score < 0.25:
            reasons.append("trade arrival is low relative to the policy reference")
        return score

    def _queue_score(self, stats: MakerMarketStatistics, reasons: list[str]) -> float:
        if stats.queue_ahead_shares is None or stats.quoted_size_shares is None:
            reasons.append("queue economics cannot be measured without queue and quote size")
            return self.policy.missing_component_score
        size = max(float(stats.quoted_size_shares), 1e-12)
        ratio = float(stats.queue_ahead_shares) / size
        score = 1.0 / (1.0 + ratio)
        if score < 0.25:
            reasons.append("queue ahead is large relative to proposed quote size")
        return score

    def _depth_score(
        self,
        depth: float | None,
        stats: MakerMarketStatistics,
        label: str,
        reasons: list[str],
    ) -> float:
        if depth is None or stats.order_notional_usdc is None:
            reasons.append(f"{label} depth economics cannot be measured")
            return self.policy.missing_component_score
        notional = max(float(stats.order_notional_usdc), 1e-12)
        multiple = float(depth) / notional
        score = multiple / (multiple + self.policy.depth_reference_multiple)
        if score < 0.25:
            reasons.append(f"{label} depth is thin relative to proposed order notional")
        return score

    def _markout_score(self, stats: MakerMarketStatistics, reasons: list[str]) -> float:
        values = (stats.maker_markout_1s, stats.maker_markout_10s, stats.maker_markout_60s)
        observed = [float(value) for value in values if value is not None]
        if len(observed) != len(values):
            reasons.append("one or more 1s/10s/60s maker markouts are missing")
        if not observed:
            return self.policy.missing_component_score
        # Longer horizons receive more weight when all are available.  With
        # partial evidence the available weights are renormalized.
        base_weights = (0.2, 0.3, 0.5)
        pairs = [(float(value), weight) for value, weight in zip(values, base_weights) if value is not None]
        maker_markout = sum(value * weight for value, weight in pairs) / sum(weight for _, weight in pairs)
        reference_cents = max(float(stats.quote_distance_from_mid_cents or 0.0), 0.1)
        ratio = maker_markout * 100.0 / reference_cents
        score = max(0.0, min(1.0, 0.5 + 0.5 * ratio))
        if maker_markout < 0:
            reasons.append("observed maker markout is adverse")
        return score

    def _reward_score(
        self,
        market: MakerMarketLike,
        stats: MakerMarketStatistics,
        reasons: list[str],
    ) -> float:
        if float(market.reward_pool_usdc) <= 0:
            reasons.append("market has no configured liquidity reward; spread economics must stand alone")
            return 0.5
        if float(market.min_incentive_size) <= 0 or float(market.max_incentive_spread) <= 0:
            reasons.append("reward pool exists but incentive constraints are unavailable")
            return self.policy.missing_component_score
        if stats.quoted_size_shares is None or stats.quote_distance_from_mid_cents is None:
            reasons.append("reward eligibility cannot be verified for the proposed quote")
            return self.policy.missing_component_score
        if float(stats.quoted_size_shares) + 1e-12 < float(market.min_incentive_size):
            reasons.append("proposed quote is below the reward minimum size")
            return 0.0
        if float(stats.quote_distance_from_mid_cents) > float(market.max_incentive_spread) + 1e-12:
            reasons.append("proposed quote is outside the reward maximum spread")
            return 0.0
        reasons.append("proposed quote satisfies catalog reward size/spread constraints")
        return 1.0

    def _resolution_score(self, end_date: str, now: datetime, reasons: list[str]) -> float:
        hours = self._hours_to_resolution(end_date, now)
        if hours is None or hours <= self.policy.hard_stop_hours_to_resolution:
            return 0.0
        span = self.policy.full_resolution_score_hours - self.policy.hard_stop_hours_to_resolution
        score = min(1.0, (hours - self.policy.hard_stop_hours_to_resolution) / span)
        if score < 0.5:
            reasons.append("time-to-resolution leaves elevated jump and unwind risk")
        return score

    def _expected_quote_value(
        self,
        stats: MakerMarketStatistics,
        reasons: list[str],
    ) -> tuple[float | None, float | None, float | None, bool]:
        required = (
            stats.trade_arrival_rate_per_minute,
            stats.queue_ahead_shares,
            stats.quoted_size_shares,
            stats.maker_markout_60s,
            stats.maker_markout_stderr,
            stats.quote_horizon_seconds,
            stats.exit_half_spread_cents,
        )
        if any(value is None for value in required):
            reasons.append("quote EV cannot be measured from complete fill, markout, and exit evidence")
            return None, None, None, False
        size = max(float(stats.quoted_size_shares), 1e-12)
        horizon = float(stats.quote_horizon_seconds)
        arrival_probability = 1.0 - math.exp(
            -float(stats.trade_arrival_rate_per_minute) * horizon / 60.0
        )
        queue_probability = 1.0 / (1.0 + float(stats.queue_ahead_shares) / size)
        fill_probability = max(0.0, min(1.0, arrival_probability * queue_probability))
        exit_cost = float(stats.exit_half_spread_cents) / 100.0
        mean_edge = float(stats.maker_markout_60s) - exit_cost
        lower_edge = (
            float(stats.maker_markout_60s)
            - self.policy.one_sided_z * float(stats.maker_markout_stderr)
            - exit_cost
        )
        expected = fill_probability * size * mean_edge
        lower = fill_probability * size * lower_edge
        sample_count = int(stats.markout_sample_count or 0)
        eligible = (
            sample_count >= self.policy.min_ev_samples
            and lower > self.policy.min_quote_ev_lcb_usdc
        )
        if sample_count < self.policy.min_ev_samples:
            reasons.append(
                f"quote EV samples {sample_count} < required {self.policy.min_ev_samples}"
            )
        if lower <= self.policy.min_quote_ev_lcb_usdc:
            reasons.append("quote EV one-sided lower bound is not positive")
        return fill_probability, expected, lower, eligible

    @staticmethod
    def _hours_to_resolution(end_date: str, now: datetime) -> float | None:
        try:
            end = datetime.fromisoformat(str(end_date).replace("Z", "+00:00"))
        except (TypeError, ValueError):
            return None
        if end.tzinfo is None:
            end = end.replace(tzinfo=timezone.utc)
        return (end - now).total_seconds() / 3600.0
