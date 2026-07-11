"""Small, dependency-free probability models for the trading core.

The model deliberately starts from the executable market probability.  It only
learns global and market-specific *log-odds offsets*, both regularized toward
zero.  This makes the market price the default prediction and prevents a small
market bucket from replacing it with an unstable raw win rate.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, Mapping, Optional, Sequence, Tuple


PROBABILITY_EPSILON = 1e-9


def clamp_probability(value: float, epsilon: float = PROBABILITY_EPSILON) -> float:
    """Return a finite probability in ``[epsilon, 1-epsilon]``."""

    if not math.isfinite(float(value)):
        raise ValueError("probability must be finite")
    epsilon = max(float(epsilon), 1e-15)
    if epsilon >= 0.5:
        raise ValueError("epsilon must be below 0.5")
    return min(1.0 - epsilon, max(epsilon, float(value)))


def stable_logit(probability: float, epsilon: float = PROBABILITY_EPSILON) -> float:
    probability = clamp_probability(probability, epsilon)
    return math.log(probability) - math.log1p(-probability)


def stable_sigmoid(log_odds: float) -> float:
    """Numerically stable logistic transform, including extreme inputs."""

    value = float(log_odds)
    if math.isnan(value):
        raise ValueError("log odds must not be NaN")
    if value >= 0:
        if math.isinf(value):
            return 1.0
        exp_negative = math.exp(-value)
        return 1.0 / (1.0 + exp_negative)
    if math.isinf(value):
        return 0.0
    exp_value = math.exp(value)
    return exp_value / (1.0 + exp_value)


def _value(record: Any, *names: str, default: Any = None) -> Any:
    for name in names:
        if isinstance(record, Mapping) and name in record:
            value = record[name]
        else:
            value = getattr(record, name, None)
        if value is not None and value != "":
            return value
    return default


@dataclass(frozen=True)
class ProbabilityEstimate:
    probability: float
    standard_error: float
    lower: float
    upper: float
    market_probability: float
    global_offset: float
    market_offset: float
    global_sample_count: int
    market_sample_count: int
    market_key: str
    feature_contribution: float = 0.0
    feature_values: Mapping[str, float] = field(default_factory=dict)

    @property
    def stddev(self) -> float:
        return self.standard_error

    @property
    def uncertainty(self) -> float:
        return self.standard_error


@dataclass(frozen=True)
class ModelFitSummary:
    sample_count: int
    market_counts: Mapping[str, int]
    global_offset: float
    global_standard_error: float
    skipped_count: int = 0


@dataclass(frozen=True)
class HierarchicalModelConfig:
    # Precision is the inverse variance of a zero-mean Gaussian offset prior.
    # Larger values mean stronger shrinkage back to the market probability.
    global_prior_precision: float = 20.0
    market_prior_precision: float = 30.0
    confidence_z: float = 1.645
    max_iterations: int = 100
    tolerance: float = 1e-10


@dataclass
class _OffsetFit:
    offset: float = 0.0
    variance: float = 0.0
    sample_count: int = 0


class MarketAnchoredHierarchicalModel:
    """Penalized hierarchical logistic calibration around market prices.

    Expected observation fields (mapping keys or object attributes):

    - ``outcome`` (or ``resolved_outcome``): numeric 0/1
    - ``market_probability`` (or ``benchmark_probability``/``market_price``)
    - ``market_key`` (or ``market_type``), optional

    Missing/unresolved observations are skipped rather than converted to zero.
    """

    def __init__(self, config: Optional[HierarchicalModelConfig] = None):
        self.config = config or HierarchicalModelConfig()
        if self.config.global_prior_precision <= 0 or self.config.market_prior_precision <= 0:
            raise ValueError("prior precisions must be positive")
        self._global = _OffsetFit(variance=1.0 / self.config.global_prior_precision)
        self._markets: Dict[str, _OffsetFit] = {}
        self._fit_summary = ModelFitSummary(0, {}, 0.0, math.sqrt(self._global.variance), 0)

    @staticmethod
    def _coerce_observation(record: Any) -> Optional[Tuple[float, float, str]]:
        outcome = _value(record, "outcome", "resolved_outcome", "target")
        market_probability = _value(
            record,
            "market_probability",
            "benchmark_probability",
            "market_price",
            "executable_price",
        )
        if outcome is None or market_probability is None:
            return None
        try:
            outcome = float(outcome)
            market_probability = float(market_probability)
        except (TypeError, ValueError):
            return None
        if outcome not in (0.0, 1.0) or not math.isfinite(market_probability):
            return None
        market_key = str(_value(record, "market_key", "market_type", default="Other") or "Other")
        return outcome, clamp_probability(market_probability), market_key

    def _solve_offset(self, rows: Sequence[Tuple[float, float]], base_offset: float, precision: float) -> _OffsetFit:
        offset = 0.0
        information = precision
        for _ in range(self.config.max_iterations):
            gradient = -precision * offset
            information = precision
            for outcome, market_probability in rows:
                probability = stable_sigmoid(stable_logit(market_probability) + base_offset + offset)
                gradient += outcome - probability
                information += probability * (1.0 - probability)
            step = gradient / max(information, 1e-15)
            offset += step
            if abs(step) <= self.config.tolerance:
                break
        # Recompute observed information at the final estimate.
        information = precision
        for _, market_probability in rows:
            probability = stable_sigmoid(stable_logit(market_probability) + base_offset + offset)
            information += probability * (1.0 - probability)
        return _OffsetFit(offset=offset, variance=1.0 / information, sample_count=len(rows))

    def fit(self, observations: Iterable[Any]) -> ModelFitSummary:
        usable = []
        skipped = 0
        for record in observations:
            observation = self._coerce_observation(record)
            if observation is None:
                skipped += 1
            else:
                usable.append(observation)

        global_rows = [(outcome, probability) for outcome, probability, _ in usable]
        self._global = self._solve_offset(global_rows, 0.0, self.config.global_prior_precision)

        grouped: Dict[str, list[Tuple[float, float]]] = {}
        for outcome, probability, market_key in usable:
            grouped.setdefault(market_key, []).append((outcome, probability))
        self._markets = {
            market_key: self._solve_offset(rows, self._global.offset, self.config.market_prior_precision)
            for market_key, rows in grouped.items()
        }
        self._fit_summary = ModelFitSummary(
            sample_count=len(usable),
            market_counts={key: len(rows) for key, rows in grouped.items()},
            global_offset=self._global.offset,
            global_standard_error=math.sqrt(self._global.variance),
            skipped_count=skipped,
        )
        return self._fit_summary

    @property
    def fit_summary(self) -> ModelFitSummary:
        return self._fit_summary

    def predict(
        self,
        market_probability: float,
        market_key: str = "Other",
        *,
        confidence_z: Optional[float] = None,
    ) -> ProbabilityEstimate:
        market_probability = clamp_probability(market_probability)
        key = str(market_key or "Other")
        market_fit = self._markets.get(key)
        if market_fit is None:
            market_fit = _OffsetFit(
                offset=0.0,
                variance=1.0 / self.config.market_prior_precision,
                sample_count=0,
            )
        latent = stable_logit(market_probability) + self._global.offset + market_fit.offset
        probability = stable_sigmoid(latent)
        latent_variance = max(0.0, self._global.variance + market_fit.variance)
        standard_error = probability * (1.0 - probability) * math.sqrt(latent_variance)
        z_value = self.config.confidence_z if confidence_z is None else max(0.0, float(confidence_z))
        return ProbabilityEstimate(
            probability=probability,
            standard_error=standard_error,
            lower=max(0.0, probability - z_value * standard_error),
            upper=min(1.0, probability + z_value * standard_error),
            market_probability=market_probability,
            global_offset=self._global.offset,
            market_offset=market_fit.offset,
            global_sample_count=self._global.sample_count,
            market_sample_count=market_fit.sample_count,
            market_key=key,
        )


# Short alias for integration code and experiments.
MarketAnchoredModel = MarketAnchoredHierarchicalModel


def fit_market_anchored_model(
    observations: Iterable[Any],
    config: Optional[HierarchicalModelConfig] = None,
) -> MarketAnchoredHierarchicalModel:
    model = MarketAnchoredHierarchicalModel(config)
    model.fit(observations)
    return model


@dataclass(frozen=True)
class FeatureLogisticConfig:
    """Configuration for a pre-registered, low-dimensional feature model."""

    feature_names: Tuple[str, ...]
    global_prior_precision: float = 20.0
    feature_prior_precision: float = 20.0
    market_prior_precision: float = 30.0
    confidence_z: float = 1.645
    max_iterations: int = 100
    tolerance: float = 1e-9

    def __post_init__(self) -> None:
        if not 1 <= len(self.feature_names) <= 6:
            raise ValueError("feature_names must contain between one and six pre-registered features")
        if len(set(self.feature_names)) != len(self.feature_names) or any(not name for name in self.feature_names):
            raise ValueError("feature names must be non-empty and unique")
        if min(self.global_prior_precision, self.feature_prior_precision, self.market_prior_precision) <= 0:
            raise ValueError("prior precisions must be positive")


@dataclass(frozen=True)
class FeatureModelFitSummary:
    sample_count: int
    skipped_count: int
    market_counts: Mapping[str, int]
    coefficients: Mapping[str, float]
    feature_means: Mapping[str, float]
    feature_scales: Mapping[str, float]
    converged: bool


def _solve_linear_system(matrix: Sequence[Sequence[float]], vector: Sequence[float]) -> list[float]:
    """Pivoted Gaussian elimination for tiny positive-definite systems."""

    size = len(vector)
    augmented = [list(map(float, matrix[row])) + [float(vector[row])] for row in range(size)]
    for column in range(size):
        pivot = max(range(column, size), key=lambda row: abs(augmented[row][column]))
        if abs(augmented[pivot][column]) < 1e-14:
            raise ArithmeticError("singular regularized information matrix")
        if pivot != column:
            augmented[column], augmented[pivot] = augmented[pivot], augmented[column]
        pivot_value = augmented[column][column]
        for item in range(column, size + 1):
            augmented[column][item] /= pivot_value
        for row in range(size):
            if row == column:
                continue
            factor = augmented[row][column]
            if factor == 0:
                continue
            for item in range(column, size + 1):
                augmented[row][item] -= factor * augmented[column][item]
    return [augmented[row][size] for row in range(size)]


def _inverse_matrix(matrix: Sequence[Sequence[float]]) -> list[list[float]]:
    size = len(matrix)
    columns = []
    try:
        for column in range(size):
            unit = [1.0 if row == column else 0.0 for row in range(size)]
            columns.append(_solve_linear_system(matrix, unit))
        return [[columns[column][row] for column in range(size)] for row in range(size)]
    except ArithmeticError:
        # L2 precision should make the matrix invertible. This conservative
        # diagonal fallback keeps uncertainty large if numerical rank is poor.
        return [
            [1.0 / max(float(matrix[row][row]), 1e-12) if row == column else 0.0 for column in range(size)]
            for row in range(size)
        ]


class MarketFeatureLogisticModel:
    """Market-offset logistic model with at most six standardized features.

    The executable market probability remains an offset. Feature coefficients,
    the global intercept, and each market intercept have independent zero-mean
    Gaussian priors implemented as L2 penalties. Missing feature values are
    mapped to their training mean (standardized value zero).
    """

    def __init__(self, config: FeatureLogisticConfig):
        self.config = config
        dimension = len(config.feature_names) + 1
        self._coefficients = [0.0] * dimension
        self._covariance = [
            [
                (1.0 / (config.global_prior_precision if row == 0 else config.feature_prior_precision))
                if row == column
                else 0.0
                for column in range(dimension)
            ]
            for row in range(dimension)
        ]
        self._means = {name: 0.0 for name in config.feature_names}
        self._scales = {name: 1.0 for name in config.feature_names}
        self._markets: Dict[str, _OffsetFit] = {}
        self._summary = FeatureModelFitSummary(0, 0, {}, self.coefficients, self._means, self._scales, False)

    @staticmethod
    def _raw_features(record: Any) -> Mapping[str, Any]:
        features = _value(record, "features", default={})
        return features if isinstance(features, Mapping) else {}

    @staticmethod
    def _finite_feature(value: Any) -> Optional[float]:
        try:
            result = float(value)
        except (TypeError, ValueError):
            return None
        return result if math.isfinite(result) else None

    def _design(self, features: Mapping[str, Any]) -> Tuple[list[float], Dict[str, float]]:
        design = [1.0]
        normalized = {}
        for name in self.config.feature_names:
            raw = self._finite_feature(features.get(name))
            value = self._means[name] if raw is None else raw
            standardized = (value - self._means[name]) / self._scales[name]
            design.append(standardized)
            normalized[name] = standardized
        return design, normalized

    @property
    def coefficients(self) -> Mapping[str, float]:
        return {
            "intercept": self._coefficients[0],
            **{name: self._coefficients[index + 1] for index, name in enumerate(self.config.feature_names)},
        }

    @property
    def fit_summary(self) -> FeatureModelFitSummary:
        return self._summary

    def fit(self, observations: Iterable[Any]) -> FeatureModelFitSummary:
        parsed = []
        skipped = 0
        raw_columns: Dict[str, list[float]] = {name: [] for name in self.config.feature_names}
        for record in observations:
            base = MarketAnchoredHierarchicalModel._coerce_observation(record)
            if base is None:
                skipped += 1
                continue
            outcome, market_probability, market_key = base
            features = self._raw_features(record)
            parsed.append((outcome, market_probability, market_key, features))
            for name in self.config.feature_names:
                value = self._finite_feature(features.get(name))
                if value is not None:
                    raw_columns[name].append(value)

        for name, values in raw_columns.items():
            if not values:
                self._means[name] = 0.0
                self._scales[name] = 1.0
                continue
            mean = sum(values) / len(values)
            variance = sum((value - mean) ** 2 for value in values) / len(values)
            self._means[name] = mean
            self._scales[name] = math.sqrt(variance) if variance > 1e-12 else 1.0

        rows = []
        for outcome, market_probability, market_key, features in parsed:
            design, _ = self._design(features)
            rows.append((outcome, market_probability, market_key, design))

        dimension = len(self._coefficients)
        precision = [self.config.global_prior_precision] + [self.config.feature_prior_precision] * (dimension - 1)
        coefficients = [0.0] * dimension
        information = [[0.0] * dimension for _ in range(dimension)]
        converged = False
        for _ in range(self.config.max_iterations):
            gradient = [-precision[index] * coefficients[index] for index in range(dimension)]
            information = [[0.0] * dimension for _ in range(dimension)]
            for index in range(dimension):
                information[index][index] = precision[index]
            for outcome, market_probability, _, design in rows:
                latent = stable_logit(market_probability) + sum(value * coefficient for value, coefficient in zip(design, coefficients))
                probability = stable_sigmoid(latent)
                residual = outcome - probability
                weight = probability * (1.0 - probability)
                for left in range(dimension):
                    gradient[left] += residual * design[left]
                    for right in range(dimension):
                        information[left][right] += weight * design[left] * design[right]
            try:
                step = _solve_linear_system(information, gradient)
            except ArithmeticError:
                step = [gradient[index] / max(information[index][index], 1e-12) for index in range(dimension)]
            damping = max(1.0, max((abs(value) for value in step), default=0.0) / 5.0)
            step = [value / damping for value in step]
            coefficients = [old + change for old, change in zip(coefficients, step)]
            if max((abs(value) for value in step), default=0.0) <= self.config.tolerance:
                converged = True
                break

        # Final information and covariance at the fitted coefficients.
        information = [[0.0] * dimension for _ in range(dimension)]
        for index in range(dimension):
            information[index][index] = precision[index]
        for _, market_probability, _, design in rows:
            probability = stable_sigmoid(
                stable_logit(market_probability) + sum(value * coefficient for value, coefficient in zip(design, coefficients))
            )
            weight = probability * (1.0 - probability)
            for left in range(dimension):
                for right in range(dimension):
                    information[left][right] += weight * design[left] * design[right]
        self._coefficients = coefficients
        self._covariance = _inverse_matrix(information)

        grouped: Dict[str, list[Tuple[float, float]]] = {}
        for outcome, market_probability, market_key, design in rows:
            base_latent = stable_logit(market_probability) + sum(
                value * coefficient for value, coefficient in zip(design, coefficients)
            )
            grouped.setdefault(market_key, []).append((outcome, base_latent))
        self._markets = {
            market_key: self._fit_market_offset(market_rows)
            for market_key, market_rows in grouped.items()
        }
        self._summary = FeatureModelFitSummary(
            sample_count=len(rows),
            skipped_count=skipped,
            market_counts={key: len(value) for key, value in grouped.items()},
            coefficients=self.coefficients,
            feature_means=dict(self._means),
            feature_scales=dict(self._scales),
            converged=converged,
        )
        return self._summary

    def _fit_market_offset(self, rows: Sequence[Tuple[float, float]]) -> _OffsetFit:
        offset = 0.0
        precision = self.config.market_prior_precision
        information = precision
        for _ in range(self.config.max_iterations):
            gradient = -precision * offset
            information = precision
            for outcome, base_latent in rows:
                probability = stable_sigmoid(base_latent + offset)
                gradient += outcome - probability
                information += probability * (1.0 - probability)
            step = gradient / max(information, 1e-15)
            offset += step
            if abs(step) <= self.config.tolerance:
                break
        information = precision + sum(
            (lambda probability: probability * (1.0 - probability))(stable_sigmoid(base_latent + offset))
            for _, base_latent in rows
        )
        return _OffsetFit(offset, 1.0 / information, len(rows))

    def predict(
        self,
        market_probability: float,
        market_key: str,
        features: Mapping[str, Any],
        *,
        confidence_z: Optional[float] = None,
    ) -> ProbabilityEstimate:
        market_probability = clamp_probability(market_probability)
        design, normalized = self._design(features)
        feature_contribution = sum(
            design[index] * self._coefficients[index]
            for index in range(1, len(design))
        )
        base_latent = stable_logit(market_probability) + sum(
            value * coefficient for value, coefficient in zip(design, self._coefficients)
        )
        market_fit = self._markets.get(
            str(market_key),
            _OffsetFit(0.0, 1.0 / self.config.market_prior_precision, 0),
        )
        probability = stable_sigmoid(base_latent + market_fit.offset)
        joint_variance = 0.0
        for left in range(len(design)):
            for right in range(len(design)):
                joint_variance += design[left] * self._covariance[left][right] * design[right]
        latent_variance = max(0.0, joint_variance + market_fit.variance)
        standard_error = probability * (1.0 - probability) * math.sqrt(latent_variance)
        z_value = self.config.confidence_z if confidence_z is None else max(0.0, float(confidence_z))
        return ProbabilityEstimate(
            probability=probability,
            standard_error=standard_error,
            lower=max(0.0, probability - z_value * standard_error),
            upper=min(1.0, probability + z_value * standard_error),
            market_probability=market_probability,
            global_offset=self._coefficients[0],
            market_offset=market_fit.offset,
            global_sample_count=self._summary.sample_count,
            market_sample_count=market_fit.sample_count,
            market_key=str(market_key),
            feature_contribution=feature_contribution,
            feature_values=normalized,
        )

    def export_artifact(self) -> Mapping[str, Any]:
        """Return a JSON-safe, versionable model artifact."""

        return {
            "artifact_type": "market_feature_logistic_v1",
            "config": {
                "feature_names": list(self.config.feature_names),
                "global_prior_precision": self.config.global_prior_precision,
                "feature_prior_precision": self.config.feature_prior_precision,
                "market_prior_precision": self.config.market_prior_precision,
                "confidence_z": self.config.confidence_z,
                "max_iterations": self.config.max_iterations,
                "tolerance": self.config.tolerance,
            },
            "coefficients": list(self._coefficients),
            "covariance": [list(row) for row in self._covariance],
            "means": dict(self._means),
            "scales": dict(self._scales),
            "markets": {
                key: {
                    "offset": value.offset,
                    "variance": value.variance,
                    "sample_count": value.sample_count,
                }
                for key, value in self._markets.items()
            },
            "summary": {
                "sample_count": self._summary.sample_count,
                "skipped_count": self._summary.skipped_count,
                "market_counts": dict(self._summary.market_counts),
                "converged": self._summary.converged,
            },
        }

    @classmethod
    def from_artifact(cls, artifact: Mapping[str, Any]) -> "MarketFeatureLogisticModel":
        if artifact.get("artifact_type") != "market_feature_logistic_v1":
            raise ValueError("unsupported model artifact")
        config_value = dict(artifact.get("config") or {})
        config_value["feature_names"] = tuple(config_value.get("feature_names") or ())
        model = cls(FeatureLogisticConfig(**config_value))
        dimension = len(model.config.feature_names) + 1
        coefficients = [float(value) for value in artifact.get("coefficients") or ()]
        covariance = [[float(value) for value in row] for row in artifact.get("covariance") or ()]
        if len(coefficients) != dimension or len(covariance) != dimension or any(len(row) != dimension for row in covariance):
            raise ValueError("model artifact has invalid dimensions")
        model._coefficients = coefficients
        model._covariance = covariance
        model._means = {name: float((artifact.get("means") or {}).get(name, 0.0)) for name in model.config.feature_names}
        model._scales = {name: float((artifact.get("scales") or {}).get(name, 1.0)) for name in model.config.feature_names}
        if any(value <= 0 for value in model._scales.values()):
            raise ValueError("model artifact contains non-positive feature scales")
        model._markets = {
            str(key): _OffsetFit(
                float(value.get("offset", 0.0)),
                float(value.get("variance", 1.0 / model.config.market_prior_precision)),
                int(value.get("sample_count", 0)),
            )
            for key, value in (artifact.get("markets") or {}).items()
        }
        summary = dict(artifact.get("summary") or {})
        model._summary = FeatureModelFitSummary(
            int(summary.get("sample_count", 0)),
            int(summary.get("skipped_count", 0)),
            {str(key): int(value) for key, value in (summary.get("market_counts") or {}).items()},
            model.coefficients,
            dict(model._means),
            dict(model._scales),
            bool(summary.get("converged", False)),
        )
        return model
