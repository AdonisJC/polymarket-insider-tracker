"""Queue-aware value estimates for maker order lifecycle decisions.

The module is deliberately pure: it performs no I/O and knows nothing about
workers, venues, or databases.  A caller supplies already-normalized economic
inputs and the marginal inventory-risk cost produced by the condition/portfolio
risk plane.  The result can therefore be replayed exactly in Shadow and audited
before it is ever used to control a Live order.

Signed markout follows the maker convention used elsewhere in ``trading_core``:
positive is favorable and negative is adverse.  A conservative same-price flow
rate is an explicit lower-bound input; it is never inferred optimistically from
too few observations.  Strict-through intensity is likewise expected to be a
caller-calibrated conservative rate.
"""

from __future__ import annotations

from dataclasses import dataclass
import math
from statistics import fmean, stdev


_DEFAULT_ONE_SIDED_Z = 1.6448536269514722


def _finite(name: str, value: float) -> float:
    result = float(value)
    if not math.isfinite(result):
        raise ValueError(f"{name} must be finite")
    return result


@dataclass(frozen=True, slots=True)
class QueueEstimate:
    """Observable interval for shares ahead of an order.

    Queue position is not exactly observable on a public CLOB.  ``lower`` is
    used for the optimistic value bound, ``upper`` for the conservative bound,
    and the midpoint for the point estimate.  Shadow callers may pass equal
    bounds when their ledger intentionally uses one deterministic queue value.
    """

    lower_shares: float
    upper_shares: float

    def __post_init__(self) -> None:
        lower = _finite("lower_shares", self.lower_shares)
        upper = _finite("upper_shares", self.upper_shares)
        if lower < 0 or upper < 0:
            raise ValueError("queue bounds must be non-negative")
        if lower > upper:
            raise ValueError("lower_shares cannot exceed upper_shares")
        object.__setattr__(self, "lower_shares", lower)
        object.__setattr__(self, "upper_shares", upper)

    @property
    def midpoint_shares(self) -> float:
        # This form cannot overflow for two finite non-negative operands.
        return self.lower_shares + (self.upper_shares - self.lower_shares) / 2.0


@dataclass(frozen=True, slots=True)
class QueueFlowEvidence:
    """Empirical queue-depleting flow plus conservative fallback intensity.

    Each empirical block is same-price marketable volume observed during one
    ``block_seconds`` interval.  Blocks are treated as exchangeable liquidity
    regimes for a deterministic empirical estimate.  When there are fewer than
    ``minimum_blocks``, the lower value bound credits no same-price flow unless
    ``conservative_same_price_rate_per_second`` is supplied explicitly.

    A strict-through event fills the remaining Shadow order regardless of queue
    ahead, matching ``MakerStore.apply_shadow_trade`` semantics.  Its rate must
    already be a conservative caller estimate; this module does not manufacture
    a positive rate from sparse observations.
    """

    same_price_volume_blocks: tuple[float, ...] = ()
    block_seconds: float = 60.0
    conservative_same_price_rate_per_second: float | None = None
    strictly_through_rate_per_second: float = 0.0
    minimum_blocks: int = 12

    def __post_init__(self) -> None:
        block_seconds = _finite("block_seconds", self.block_seconds)
        through_rate = _finite(
            "strictly_through_rate_per_second", self.strictly_through_rate_per_second,
        )
        if block_seconds <= 0:
            raise ValueError("block_seconds must be positive")
        if through_rate < 0:
            raise ValueError("strictly-through rate must be non-negative")
        if isinstance(self.minimum_blocks, bool) or int(self.minimum_blocks) != self.minimum_blocks:
            raise ValueError("minimum_blocks must be an integer")
        if self.minimum_blocks < 2:
            raise ValueError("minimum_blocks must be at least two")
        blocks = tuple(
            _finite(f"same_price_volume_blocks[{index}]", value)
            for index, value in enumerate(self.same_price_volume_blocks)
        )
        if any(value < 0 for value in blocks):
            raise ValueError("same-price volume blocks must be non-negative")
        conservative = self.conservative_same_price_rate_per_second
        if conservative is not None:
            conservative = _finite(
                "conservative_same_price_rate_per_second", conservative,
            )
            if conservative < 0:
                raise ValueError("conservative same-price rate must be non-negative")
        object.__setattr__(self, "same_price_volume_blocks", blocks)
        object.__setattr__(self, "block_seconds", block_seconds)
        object.__setattr__(self, "strictly_through_rate_per_second", through_rate)
        object.__setattr__(self, "conservative_same_price_rate_per_second", conservative)

    @property
    def empirical_evidence_complete(self) -> bool:
        return len(self.same_price_volume_blocks) >= self.minimum_blocks

    @property
    def lower_bound_evidence_complete(self) -> bool:
        return (
            self.conservative_same_price_rate_per_second is not None
            or self.empirical_evidence_complete
        )


@dataclass(frozen=True, slots=True)
class OrderValueInputs:
    """Economic and flow state for one remaining maker order.

    ``gross_edge_per_share`` includes spread/reward/fees but excludes markout
    and inventory risk. ``inventory_risk_delta_usdc`` is supplied by the caller
    for a full fill of ``remaining_shares`` and may be negative for a risk-
    reducing exit.  The model scales it linearly for partial expected fills.
    """

    price: float
    remaining_shares: float
    queue: QueueEstimate
    horizon_seconds: float
    gross_edge_per_share: float
    markout_mean_per_share: float
    markout_stderr_per_share: float
    markout_sample_count: int
    inventory_risk_delta_usdc: float
    capital_cost_usdc_per_second: float
    flow: QueueFlowEvidence
    minimum_markout_samples: int = 30
    one_sided_z: float = _DEFAULT_ONE_SIDED_Z

    def __post_init__(self) -> None:
        values = {
            "price": self.price,
            "remaining_shares": self.remaining_shares,
            "horizon_seconds": self.horizon_seconds,
            "gross_edge_per_share": self.gross_edge_per_share,
            "markout_mean_per_share": self.markout_mean_per_share,
            "markout_stderr_per_share": self.markout_stderr_per_share,
            "inventory_risk_delta_usdc": self.inventory_risk_delta_usdc,
            "capital_cost_usdc_per_second": self.capital_cost_usdc_per_second,
            "one_sided_z": self.one_sided_z,
        }
        normalized = {name: _finite(name, value) for name, value in values.items()}
        if not 0 < normalized["price"] < 1:
            raise ValueError("price must be strictly between zero and one")
        if normalized["remaining_shares"] <= 0:
            raise ValueError("remaining_shares must be positive")
        if normalized["horizon_seconds"] <= 0:
            raise ValueError("horizon_seconds must be positive")
        if normalized["markout_stderr_per_share"] < 0:
            raise ValueError("markout stderr must be non-negative")
        if normalized["capital_cost_usdc_per_second"] < 0:
            raise ValueError("capital cost must be non-negative")
        if normalized["one_sided_z"] <= 0:
            raise ValueError("one_sided_z must be positive")
        if isinstance(self.markout_sample_count, bool) or int(self.markout_sample_count) != self.markout_sample_count:
            raise ValueError("markout_sample_count must be an integer")
        if self.markout_sample_count < 0:
            raise ValueError("markout_sample_count must be non-negative")
        if isinstance(self.minimum_markout_samples, bool) or int(self.minimum_markout_samples) != self.minimum_markout_samples:
            raise ValueError("minimum_markout_samples must be an integer")
        if self.minimum_markout_samples < 2:
            raise ValueError("minimum_markout_samples must be at least two")
        for name, value in normalized.items():
            object.__setattr__(self, name, value)


@dataclass(frozen=True, slots=True)
class OrderValueEstimate:
    expected_fill_shares: float
    expected_fill_probability: float
    expected_outstanding_seconds: float
    net_value_usdc: float
    net_value_lcb_usdc: float
    net_value_ucb_usdc: float
    value_standard_error_usdc: float
    flow_evidence_complete: bool
    markout_evidence_complete: bool
    evidence_complete: bool
    reasons: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class ReplacementValueEstimate:
    keep: OrderValueEstimate
    replacement: OrderValueEstimate
    replacement_cost_usdc: float
    incremental_value_usdc: float
    incremental_value_lcb_usdc: float
    queue_position_value_usdc: float
    evidence_complete: bool

    @property
    def replacement_dominates(self) -> bool:
        """True only when complete evidence proves positive incremental value."""

        return self.evidence_complete and self.incremental_value_lcb_usdc > 0.0


@dataclass(frozen=True, slots=True)
class _ScenarioSummary:
    expected_shares: float
    fill_probability: float
    outstanding_seconds: float
    value_mean: float
    value_standard_error: float


def _cross_probability(rate_per_second: float, horizon_seconds: float) -> float:
    exponent = rate_per_second * horizon_seconds
    if not math.isfinite(exponent) or exponent >= 745.0:
        return 1.0
    return -math.expm1(-exponent)


def _project_volume(
    block_volume: float,
    block_seconds: float,
    horizon_seconds: float,
    saturation_shares: float,
) -> float:
    """Project one block's fluid rate without overflowing large finite inputs."""

    rate = block_volume / block_seconds
    threshold_rate = saturation_shares / horizon_seconds
    if rate >= threshold_rate:
        return saturation_shares
    return rate * horizon_seconds


def _outstanding_time(
    *,
    projected_volume: float,
    queue_shares: float,
    remaining_shares: float,
    horizon_seconds: float,
    through_rate: float,
) -> float:
    if projected_volume <= 0:
        same_price_limit = horizon_seconds
    else:
        volume_rate = projected_volume / horizon_seconds
        same_price_limit = min(
            horizon_seconds,
            (queue_shares + remaining_shares) / volume_rate,
        )
    if through_rate <= 0:
        return same_price_limit
    exponent = through_rate * same_price_limit
    if not math.isfinite(exponent) or exponent >= 745.0:
        return 1.0 / through_rate
    return -math.expm1(-exponent) / through_rate


def _scenario_summary(
    inputs: OrderValueInputs,
    *,
    queue_shares: float,
    projected_volumes: tuple[float, ...],
) -> _ScenarioSummary:
    remaining = inputs.remaining_shares
    through_rate = inputs.flow.strictly_through_rate_per_second
    through_probability = _cross_probability(through_rate, inputs.horizon_seconds)
    unit_value = (
        inputs.gross_edge_per_share
        + inputs.markout_mean_per_share
        - inputs.inventory_risk_delta_usdc / remaining
    )
    values: list[float] = []
    shares_rows: list[float] = []
    fill_rows: list[float] = []
    duration_rows: list[float] = []
    for projected in projected_volumes:
        touch_shares = min(remaining, max(0.0, projected - queue_shares))
        expected_shares = (
            through_probability * remaining
            + (1.0 - through_probability) * touch_shares
        )
        fill_probability = (
            through_probability
            + (1.0 - through_probability) * float(touch_shares > 0.0)
        )
        duration = _outstanding_time(
            projected_volume=projected,
            queue_shares=queue_shares,
            remaining_shares=remaining,
            horizon_seconds=inputs.horizon_seconds,
            through_rate=through_rate,
        )
        value = (
            expected_shares * unit_value
            - duration * inputs.capital_cost_usdc_per_second
        )
        for name, result in (
            ("expected shares", expected_shares),
            ("fill probability", fill_probability),
            ("outstanding duration", duration),
            ("scenario value", value),
        ):
            if not math.isfinite(result):
                raise ValueError(f"{name} exceeds the finite numeric domain")
        shares_rows.append(expected_shares)
        fill_rows.append(fill_probability)
        duration_rows.append(duration)
        values.append(value)
    flow_stderr = stdev(values) / math.sqrt(len(values)) if len(values) >= 2 else 0.0
    markout_stderr = fmean(shares_rows) * inputs.markout_stderr_per_share
    combined_stderr = math.hypot(flow_stderr, markout_stderr)
    return _ScenarioSummary(
        expected_shares=fmean(shares_rows),
        fill_probability=fmean(fill_rows),
        outstanding_seconds=fmean(duration_rows),
        value_mean=fmean(values),
        value_standard_error=combined_stderr,
    )


def _projected_empirical_volumes(
    inputs: OrderValueInputs,
    *,
    queue_shares: float,
) -> tuple[float, ...]:
    saturation = queue_shares + inputs.remaining_shares
    blocks = inputs.flow.same_price_volume_blocks
    if not blocks:
        conservative = inputs.flow.conservative_same_price_rate_per_second
        rate = 0.0 if conservative is None else conservative
        return (min(saturation, rate * inputs.horizon_seconds),)
    return tuple(
        _project_volume(
            block,
            inputs.flow.block_seconds,
            inputs.horizon_seconds,
            saturation,
        )
        for block in blocks
    )


def _projected_lower_volumes(
    inputs: OrderValueInputs,
    *,
    queue_shares: float,
) -> tuple[float, ...]:
    conservative = inputs.flow.conservative_same_price_rate_per_second
    saturation = queue_shares + inputs.remaining_shares
    if conservative is not None:
        return (min(saturation, conservative * inputs.horizon_seconds),)
    if inputs.flow.empirical_evidence_complete:
        return _projected_empirical_volumes(inputs, queue_shares=queue_shares)
    return (0.0,)


def estimate_order_value(inputs: OrderValueInputs) -> OrderValueEstimate:
    """Return deterministic point and one-sided queue/evidence-aware bounds."""

    point = _scenario_summary(
        inputs,
        queue_shares=inputs.queue.midpoint_shares,
        projected_volumes=_projected_empirical_volumes(
            inputs, queue_shares=inputs.queue.midpoint_shares,
        ),
    )
    z_value = inputs.one_sided_z
    risk_per_share = inputs.inventory_risk_delta_usdc / inputs.remaining_shares
    unit_value_lcb = (
        inputs.gross_edge_per_share
        + inputs.markout_mean_per_share
        - z_value * inputs.markout_stderr_per_share
        - risk_per_share
    )
    unit_value_ucb = (
        inputs.gross_edge_per_share
        + inputs.markout_mean_per_share
        + z_value * inputs.markout_stderr_per_share
        - risk_per_share
    )
    queue_endpoints = tuple(dict.fromkeys(
        (inputs.queue.lower_shares, inputs.queue.upper_shares)
    ))
    lower_values: list[float] = []
    upper_values: list[float] = []
    for queue_shares in queue_endpoints:
        # When the fill-conditional lower edge is adverse, "no flow" is not a
        # conservative valuation.  Account for the possible full fill instead
        # of letting a deep queue hide toxic execution value.
        lower_volumes = (
            (queue_shares + inputs.remaining_shares,)
            if unit_value_lcb < 0
            else _projected_lower_volumes(inputs, queue_shares=queue_shares)
        )
        lower = _scenario_summary(
            inputs,
            queue_shares=queue_shares,
            projected_volumes=lower_volumes,
        )
        lower_values.append(
            lower.value_mean - z_value * lower.value_standard_error
        )

        # The optimistic bound mirrors the same sign logic: if even the upper
        # fill-conditional edge is adverse, avoiding a same-price fill is the
        # favorable scenario.  Strict-through risk remains in both bounds.
        upper_volumes = (
            (0.0,)
            if unit_value_ucb < 0
            else _projected_empirical_volumes(inputs, queue_shares=queue_shares)
        )
        upper = _scenario_summary(
            inputs,
            queue_shares=queue_shares,
            projected_volumes=upper_volumes,
        )
        upper_values.append(
            upper.value_mean + z_value * upper.value_standard_error
        )
    value_lcb = min(point.value_mean, *lower_values)
    value_ucb = max(point.value_mean, *upper_values)
    markout_complete = inputs.markout_sample_count >= inputs.minimum_markout_samples
    flow_complete = inputs.flow.lower_bound_evidence_complete
    reasons: list[str] = []
    if not flow_complete:
        reasons.append(
            "same-price flow evidence is sparse; lower bound credits no same-price depletion"
        )
    if not markout_complete:
        reasons.append(
            f"markout samples {inputs.markout_sample_count} < required "
            f"{inputs.minimum_markout_samples}"
        )
    if point.expected_shares <= 1e-12:
        reasons.append("queue is not expected to reach a fill inside the evidence horizon")
    if inputs.markout_mean_per_share < 0:
        reasons.append("maker markout is adverse")
    if inputs.capital_cost_usdc_per_second > 0:
        reasons.append("outstanding capital cost is included")
    for name, value in (
        ("net value", point.value_mean),
        ("net value lower bound", value_lcb),
        ("net value upper bound", value_ucb),
    ):
        if not math.isfinite(value):
            raise ValueError(f"{name} exceeds the finite numeric domain")
    return OrderValueEstimate(
        expected_fill_shares=point.expected_shares,
        expected_fill_probability=point.fill_probability,
        expected_outstanding_seconds=point.outstanding_seconds,
        net_value_usdc=point.value_mean,
        net_value_lcb_usdc=value_lcb,
        net_value_ucb_usdc=value_ucb,
        value_standard_error_usdc=point.value_standard_error,
        flow_evidence_complete=flow_complete,
        markout_evidence_complete=markout_complete,
        evidence_complete=flow_complete and markout_complete,
        reasons=tuple(reasons),
    )


def compare_keep_and_replace(
    keep_inputs: OrderValueInputs,
    replacement_inputs: OrderValueInputs,
    *,
    replacement_cost_usdc: float = 0.0,
) -> ReplacementValueEstimate:
    """Compare an existing order with a cancel-and-replace candidate.

    The incremental lower bound is ``replacement LCB - keep UCB - cost``.
    Consequently an uncertain difference falls into an auditable inaction
    region instead of causing queue churn.  When both inputs describe identical
    economics except for queue, ``queue_position_value_usdc`` is the value of
    retaining the existing queue rather than joining the fresh queue.
    """

    cost = _finite("replacement_cost_usdc", replacement_cost_usdc)
    if cost < 0:
        raise ValueError("replacement cost must be non-negative")
    keep = estimate_order_value(keep_inputs)
    replacement = estimate_order_value(replacement_inputs)
    incremental = replacement.net_value_usdc - keep.net_value_usdc - cost
    incremental_lcb = (
        replacement.net_value_lcb_usdc
        - keep.net_value_ucb_usdc
        - cost
    )
    queue_position_value = keep.net_value_usdc - replacement.net_value_usdc
    return ReplacementValueEstimate(
        keep=keep,
        replacement=replacement,
        replacement_cost_usdc=cost,
        incremental_value_usdc=incremental,
        incremental_value_lcb_usdc=incremental_lcb,
        queue_position_value_usdc=queue_position_value,
        evidence_complete=keep.evidence_complete and replacement.evidence_complete,
    )
