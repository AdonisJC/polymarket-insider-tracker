"""Statistical validation and admission gates for versioned trading cohorts."""

from __future__ import annotations

import math
import random
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, Mapping, Optional, Sequence, Tuple

try:
    from .model import clamp_probability, stable_logit, stable_sigmoid
except ImportError:  # pragma: no cover - supports direct ``src`` imports
    from model import clamp_probability, stable_logit, stable_sigmoid

from .contracts import CanonicalEvent, ContractError, ExecutionMode, assert_point_in_time


def _value(record: Any, *names: str, default: Any = None) -> Any:
    for name in names:
        if isinstance(record, Mapping) and name in record:
            value = record[name]
        else:
            value = getattr(record, name, None)
        if value is not None and value != "":
            return value
    return default


def _timestamp(value: Any) -> Optional[float]:
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)) and math.isfinite(float(value)):
        return float(value)
    text = str(value).strip()
    try:
        return float(text)
    except ValueError:
        pass
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.timestamp()
    except ValueError:
        return None


def _binary_outcome(record: Any) -> Optional[float]:
    raw = _value(record, "resolved_outcome", "target", "won", "outcome")
    if isinstance(raw, bool):
        return float(raw)
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return None
    return value if value in (0.0, 1.0) else None


@dataclass(frozen=True)
class PointInTimeViolation:
    index: int
    code: str
    message: str


def point_in_time_violations(records: Iterable[Any]) -> list[PointInTimeViolation]:
    """Require ``event_time <= available_at <= ingested_at <= decision_at``."""

    violations: list[PointInTimeViolation] = []
    for index, record in enumerate(records):
        canonical_event = None
        decision_raw = None
        if isinstance(record, tuple) and len(record) == 2 and isinstance(record[0], CanonicalEvent):
            canonical_event, decision_raw = record
        else:
            candidate = _value(record, "event", "canonical_event")
            if isinstance(candidate, CanonicalEvent):
                canonical_event = candidate
                decision_raw = _value(record, "decision_at", "as_of")
        if canonical_event is not None:
            decision_timestamp = _timestamp(decision_raw)
            if decision_timestamp is None:
                violations.append(PointInTimeViolation(index, "MISSING_DECISION_TIME", "decision_at is required"))
                continue
            decision = datetime.fromtimestamp(decision_timestamp, timezone.utc)
            try:
                assert_point_in_time(canonical_event, decision)
            except ContractError as exc:
                violations.append(PointInTimeViolation(index, "EVENT_LOOKAHEAD", str(exc)))
            continue

        event_time = _timestamp(_value(record, "event_time"))
        available_at = _timestamp(_value(record, "available_at"))
        ingested_at = _timestamp(_value(record, "ingested_at"))
        decision_at = _timestamp(_value(record, "decision_at"))
        if event_time is None or available_at is None or ingested_at is None or decision_at is None:
            violations.append(
                PointInTimeViolation(
                    index,
                    "MISSING_POINT_IN_TIME",
                    "event_time, available_at, ingested_at and decision_at are required",
                )
            )
            continue
        if event_time > available_at:
            violations.append(PointInTimeViolation(index, "EVENT_AFTER_AVAILABLE", "event_time is after available_at"))
        if available_at > decision_at:
            violations.append(PointInTimeViolation(index, "AVAILABLE_AFTER_DECISION", "feature became available after decision_at"))
        if available_at > ingested_at:
            violations.append(PointInTimeViolation(index, "AVAILABLE_AFTER_INGESTED", "available_at is after ingested_at"))
        if ingested_at > decision_at:
            violations.append(PointInTimeViolation(index, "INGESTED_AFTER_DECISION", "event was ingested after decision_at"))

        features = _value(record, "features", default=()) or ()
        if isinstance(features, Mapping):
            features = features.values()
        for feature_index, feature in enumerate(features):
            feature_event = _timestamp(_value(feature, "event_time"))
            feature_available = _timestamp(_value(feature, "available_at"))
            feature_ingested = _timestamp(_value(feature, "ingested_at"))
            if feature_event is None or feature_available is None or feature_ingested is None:
                violations.append(
                    PointInTimeViolation(index, "FEATURE_TIME_MISSING", f"feature {feature_index} lacks point-in-time fields")
                )
            elif feature_event > feature_available or feature_available > feature_ingested or feature_ingested > decision_at:
                violations.append(
                    PointInTimeViolation(index, "FEATURE_LOOKAHEAD", f"feature {feature_index} violates point-in-time ordering")
                )
    return violations


def partition_violations(
    records: Iterable[Any],
    *,
    expected_mode: Optional[str] = None,
    expected_strategy_version: Optional[str] = None,
) -> list[str]:
    rows = list(records)
    def normalize_mode(value: Any) -> str:
        if isinstance(value, ExecutionMode):
            return value.value
        return str(value or "")

    modes = {normalize_mode(_value(row, "execution_mode", "mode", default="")) for row in rows}
    versions = {str(_value(row, "strategy_version", default="")) for row in rows}
    problems = []
    if "" in modes:
        problems.append("missing execution_mode")
    if len(modes - {""}) > 1:
        problems.append("mixed execution modes")
    normalized_expected_mode = normalize_mode(expected_mode) if expected_mode is not None else None
    if normalized_expected_mode is not None and modes != {normalized_expected_mode}:
        problems.append(f"cohort is not exclusively {normalized_expected_mode}")
    if "" in versions:
        problems.append("missing strategy_version")
    if len(versions - {""}) > 1:
        problems.append("mixed strategy versions")
    if expected_strategy_version is not None and versions != {expected_strategy_version}:
        problems.append(f"cohort is not exclusively strategy {expected_strategy_version}")
    return problems


def brier_score(outcomes: Sequence[float], probabilities: Sequence[float]) -> float:
    if len(outcomes) != len(probabilities) or not outcomes:
        raise ValueError("outcomes and probabilities must have the same non-zero length")
    return sum((float(outcome) - clamp_probability(probability)) ** 2 for outcome, probability in zip(outcomes, probabilities)) / len(outcomes)


def log_loss(outcomes: Sequence[float], probabilities: Sequence[float]) -> float:
    if len(outcomes) != len(probabilities) or not outcomes:
        raise ValueError("outcomes and probabilities must have the same non-zero length")
    total = 0.0
    for outcome, probability in zip(outcomes, probabilities):
        probability = clamp_probability(probability)
        total -= float(outcome) * math.log(probability) + (1.0 - float(outcome)) * math.log1p(-probability)
    return total / len(outcomes)


@dataclass(frozen=True)
class CalibrationResult:
    intercept: float
    slope: float
    sample_count: int
    converged: bool


def calibration_metrics(
    outcomes: Sequence[float],
    probabilities: Sequence[float],
    *,
    max_iterations: int = 100,
    tolerance: float = 1e-9,
) -> CalibrationResult:
    """Fit ``outcome ~ intercept + slope * logit(prediction)`` by Newton steps."""

    if len(outcomes) != len(probabilities) or len(outcomes) < 2:
        raise ValueError("calibration needs at least two paired observations")
    y_values = [float(value) for value in outcomes]
    if any(value not in (0.0, 1.0) for value in y_values):
        raise ValueError("calibration outcomes must be binary")
    x_values = [stable_logit(probability) for probability in probabilities]
    intercept = 0.0
    slope = 1.0
    ridge = 1e-8
    converged = False
    for _ in range(max_iterations):
        g0 = 0.0
        g1 = -ridge * slope
        h00 = ridge
        h01 = 0.0
        h11 = ridge
        for outcome, predictor in zip(y_values, x_values):
            fitted = stable_sigmoid(intercept + slope * predictor)
            residual = outcome - fitted
            weight = fitted * (1.0 - fitted)
            g0 += residual
            g1 += residual * predictor
            h00 += weight
            h01 += weight * predictor
            h11 += weight * predictor * predictor
        determinant = h00 * h11 - h01 * h01
        if determinant <= 1e-18:
            break
        delta_intercept = (g0 * h11 - g1 * h01) / determinant
        delta_slope = (g1 * h00 - g0 * h01) / determinant
        # Damping prevents complete separation from producing an overflow.
        scale = max(1.0, abs(delta_intercept) / 5.0, abs(delta_slope) / 5.0)
        intercept += delta_intercept / scale
        slope += delta_slope / scale
        if max(abs(delta_intercept / scale), abs(delta_slope / scale)) <= tolerance:
            converged = True
            break
    return CalibrationResult(intercept=intercept, slope=slope, sample_count=len(y_values), converged=converged)


def profit_factor(pnls: Iterable[float]) -> float:
    values = [float(value) for value in pnls if value is not None and math.isfinite(float(value))]
    gross_profit = sum(value for value in values if value > 0)
    gross_loss = -sum(value for value in values if value < 0)
    if gross_loss == 0:
        return math.inf if gross_profit > 0 else 0.0
    return gross_profit / gross_loss


def _quantile(sorted_values: Sequence[float], probability: float) -> float:
    if not sorted_values:
        raise ValueError("quantile requires data")
    position = min(1.0, max(0.0, probability)) * (len(sorted_values) - 1)
    lower = int(math.floor(position))
    upper = int(math.ceil(position))
    if lower == upper or math.isinf(sorted_values[lower]) or math.isinf(sorted_values[upper]):
        return sorted_values[lower]
    fraction = position - lower
    return sorted_values[lower] * (1.0 - fraction) + sorted_values[upper] * fraction


@dataclass(frozen=True)
class MetricInterval:
    point: float
    lower: float
    upper: float
    probability_positive: float


@dataclass(frozen=True)
class ClusterBootstrapResult:
    pnl_point: float
    pnl_lower: float
    pnl_upper: float
    pnl_positive_probability: float
    profit_factor_point: float
    profit_factor_lower: float
    profit_factor_upper: float
    iterations: int
    cluster_count: int


def _cluster_key(record: Any, index: int) -> str:
    value = _value(record, "event_id", "condition_id", "cluster_id", "root_position_id")
    return str(value) if value not in (None, "") else f"row:{index}"


def cluster_bootstrap(
    records: Iterable[Any],
    *,
    iterations: int = 2000,
    confidence: float = 0.95,
    seed: int = 0,
) -> ClusterBootstrapResult:
    rows = list(records)
    if not rows or iterations <= 0:
        raise ValueError("cluster bootstrap needs records and positive iterations")
    clusters: Dict[str, list[float]] = {}
    for index, row in enumerate(rows):
        raw_pnl = _value(row, "pnl_usdc", "pnl", "realized_pnl_usdc")
        if raw_pnl is None:
            continue
        pnl = float(raw_pnl)
        if math.isfinite(pnl):
            clusters.setdefault(_cluster_key(row, index), []).append(pnl)
    if not clusters:
        raise ValueError("cluster bootstrap has no priced PnL records")
    cluster_values = list(clusters.values())
    rng = random.Random(seed)
    pnl_samples = []
    pf_samples = []
    for _ in range(iterations):
        sampled_pnls = []
        for _ in cluster_values:
            sampled_pnls.extend(rng.choice(cluster_values))
        pnl_samples.append(sum(sampled_pnls))
        pf_samples.append(profit_factor(sampled_pnls))
    pnl_samples.sort()
    pf_samples.sort()
    alpha = (1.0 - confidence) / 2.0
    point_pnls = [value for cluster in cluster_values for value in cluster]
    return ClusterBootstrapResult(
        pnl_point=sum(point_pnls),
        pnl_lower=_quantile(pnl_samples, alpha),
        pnl_upper=_quantile(pnl_samples, 1.0 - alpha),
        pnl_positive_probability=sum(value > 0 for value in pnl_samples) / iterations,
        profit_factor_point=profit_factor(point_pnls),
        profit_factor_lower=_quantile(pf_samples, alpha),
        profit_factor_upper=_quantile(pf_samples, 1.0 - alpha),
        iterations=iterations,
        cluster_count=len(cluster_values),
    )


def clustered_brier_improvement(
    records: Iterable[Any],
    *,
    iterations: int = 2000,
    confidence: float = 0.95,
    seed: int = 0,
) -> MetricInterval:
    clusters: Dict[str, list[float]] = {}
    for index, row in enumerate(records):
        outcome = _binary_outcome(row)
        probability = _value(row, "probability", "predicted_probability")
        benchmark = _value(row, "benchmark_probability", "market_probability")
        if outcome is None or probability is None or benchmark is None:
            continue
        improvement = (outcome - clamp_probability(float(benchmark))) ** 2 - (
            outcome - clamp_probability(float(probability))
        ) ** 2
        clusters.setdefault(_cluster_key(row, index), []).append(improvement)
    if not clusters:
        raise ValueError("Brier improvement needs paired model and benchmark probabilities")
    values = list(clusters.values())
    point_values = [value for cluster in values for value in cluster]
    rng = random.Random(seed)
    samples = []
    for _ in range(iterations):
        drawn = []
        for _ in values:
            drawn.extend(rng.choice(values))
        samples.append(sum(drawn) / len(drawn))
    samples.sort()
    alpha = (1.0 - confidence) / 2.0
    return MetricInterval(
        point=sum(point_values) / len(point_values),
        lower=_quantile(samples, alpha),
        upper=_quantile(samples, 1.0 - alpha),
        probability_positive=sum(value > 0 for value in samples) / iterations,
    )


def maximum_drawdown(records: Iterable[Any], initial_equity: float) -> float:
    if initial_equity <= 0:
        raise ValueError("initial_equity must be positive")
    rows = list(records)
    rows.sort(key=lambda row: _timestamp(_value(row, "closed_at", "resolved_at", "decision_at")) or 0.0)
    equity = float(initial_equity)
    high_watermark = equity
    maximum = 0.0
    for row in rows:
        raw_pnl = _value(row, "pnl_usdc", "pnl", "realized_pnl_usdc")
        if raw_pnl is None:
            continue
        equity += float(raw_pnl)
        high_watermark = max(high_watermark, equity)
        if high_watermark > 0:
            maximum = max(maximum, (high_watermark - equity) / high_watermark)
    return maximum


@dataclass(frozen=True)
class AdmissionThresholds:
    minimum_root_positions: int = 300
    minimum_weeks: float = 12.0
    maximum_censor_rate: float = 0.01
    minimum_pnl_lower_bound: float = 0.0
    minimum_profit_factor_lower_bound: float = 1.10
    minimum_brier_improvement_lower_bound: float = 0.0
    minimum_calibration_slope: float = 0.80
    maximum_calibration_slope: float = 1.20
    maximum_absolute_calibration_intercept: float = 0.25
    maximum_drawdown: float = 0.15


@dataclass(frozen=True)
class AdmissionReport:
    passed: bool
    checks: Mapping[str, bool]
    metrics: Mapping[str, Any]
    reasons: Tuple[str, ...]


_RESOLVED_STATUSES = {"RESOLVED", "CLOSED", "SETTLED", "REDEEMED"}
_CENSORED_STATUSES = {"CENSORED", "ERROR", "UNKNOWN", "ACCOUNT_MISSING"}


def build_admission_report(
    records: Iterable[Any],
    *,
    expected_mode: str,
    expected_strategy_version: Optional[str] = None,
    initial_equity: Optional[float] = None,
    thresholds: Optional[AdmissionThresholds] = None,
    bootstrap_iterations: int = 2000,
    seed: int = 0,
) -> AdmissionReport:
    rows = list(records)
    limits = thresholds or AdmissionThresholds()
    pit = point_in_time_violations(rows)
    partitions = partition_violations(
        rows,
        expected_mode=expected_mode,
        expected_strategy_version=expected_strategy_version,
    )
    def normalize_status(raw: Any) -> str:
        value = getattr(raw, "value", raw)
        return str(value or "").upper()

    statuses = [normalize_status(_value(row, "status", default="")) for row in rows]
    censored_count = sum(status in _CENSORED_STATUSES for status in statuses)
    terminal_count = sum(status in (_RESOLVED_STATUSES | _CENSORED_STATUSES) for status in statuses)
    censor_rate = censored_count / terminal_count if terminal_count else 1.0

    resolved_rows = []
    root_ids = set()
    for index, row in enumerate(rows):
        status = statuses[index]
        outcome = _binary_outcome(row)
        probability = _value(row, "probability", "predicted_probability")
        pnl = _value(row, "pnl_usdc", "pnl", "realized_pnl_usdc")
        if status in _RESOLVED_STATUSES and outcome is not None and probability is not None and pnl is not None:
            resolved_rows.append(row)
            root_ids.add(str(_value(row, "root_position_id", default=f"row:{index}")))

    times = sorted(
        timestamp
        for timestamp in (_timestamp(_value(row, "decision_at")) for row in rows)
        if timestamp is not None
    )
    duration_weeks = (times[-1] - times[0]) / (7 * 86400) if len(times) >= 2 else 0.0
    outcomes = [float(_binary_outcome(row)) for row in resolved_rows]
    probabilities = [float(_value(row, "probability", "predicted_probability")) for row in resolved_rows]

    bootstrap = cluster_bootstrap(
        resolved_rows,
        iterations=bootstrap_iterations,
        seed=seed,
    ) if resolved_rows else None
    brier_interval = None
    try:
        brier_interval = clustered_brier_improvement(
            resolved_rows,
            iterations=bootstrap_iterations,
            seed=seed + 1,
        )
    except ValueError:
        pass
    calibration = calibration_metrics(outcomes, probabilities) if len(outcomes) >= 2 else None
    drawdown = maximum_drawdown(resolved_rows, initial_equity) if initial_equity is not None and resolved_rows else None

    checks = {
        "point_in_time": not pit,
        "partition": not partitions,
        "sample_size": len(root_ids) >= limits.minimum_root_positions,
        "duration": duration_weeks >= limits.minimum_weeks,
        "censor_rate": censor_rate <= limits.maximum_censor_rate,
        "pnl_lower_bound": bootstrap is not None and bootstrap.pnl_lower > limits.minimum_pnl_lower_bound,
        "profit_factor_lower_bound": bootstrap is not None and bootstrap.profit_factor_lower > limits.minimum_profit_factor_lower_bound,
        "brier_improvement": brier_interval is not None and brier_interval.lower > limits.minimum_brier_improvement_lower_bound,
        "calibration": calibration is not None
        and calibration.converged
        and limits.minimum_calibration_slope <= calibration.slope <= limits.maximum_calibration_slope
        and abs(calibration.intercept) <= limits.maximum_absolute_calibration_intercept,
        "drawdown": drawdown is not None and drawdown <= limits.maximum_drawdown,
    }
    reasons = tuple(name for name, passed in checks.items() if not passed)
    metrics: Dict[str, Any] = {
        "root_position_count": len(root_ids),
        "resolved_record_count": len(resolved_rows),
        "duration_weeks": duration_weeks,
        "censored_count": censored_count,
        "censor_rate": censor_rate,
        "point_in_time_violation_count": len(pit),
        "partition_violations": tuple(partitions),
        "brier_score": brier_score(outcomes, probabilities) if outcomes else None,
        "log_loss": log_loss(outcomes, probabilities) if outcomes else None,
        "calibration": calibration,
        "cluster_bootstrap": bootstrap,
        "brier_improvement": brier_interval,
        "maximum_drawdown": drawdown,
    }
    return AdmissionReport(passed=all(checks.values()), checks=checks, metrics=metrics, reasons=reasons)
