"""Strict configuration for the new core; shadow mode is the default."""

from __future__ import annotations

from dataclasses import dataclass
import os

from .contracts import ContractError, ExecutionMode


def _float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except (TypeError, ValueError) as exc:
        raise ContractError(f"{name} must be numeric") from exc


def _int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError) as exc:
        raise ContractError(f"{name} must be an integer") from exc


def _bool(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized not in {"0", "1", "false", "true", "no", "yes", "off", "on"}:
        raise ContractError(f"{name} must be a boolean")
    return normalized in {"1", "true", "yes", "on"}


@dataclass(frozen=True, slots=True)
class CoreConfig:
    mode: ExecutionMode = ExecutionMode.SHADOW
    live_enabled: bool = False
    core_db_path: str = "data/trading-core.sqlite3"
    model_version: str = "market-anchor-v1"
    feature_version: str = "causal-features-v1"
    one_sided_z: float = 1.6448536269514722
    min_probability_edge_positive: float = 0.95
    min_edge_lcb: float = 0.0
    min_economic_profit_usdc: float = 0.05
    max_signal_age_seconds: int = 300
    max_single_risk_pct: float = 0.005
    max_event_risk_pct: float = 0.01
    max_total_open_risk_pct: float = 0.02
    max_visible_depth_fraction: float = 0.05
    research_ticket_usdc: float = 5.0
    clob_min_order_usdc: float = 2.0
    max_slippage_bps: int = 100
    live_arm_max_ttl_seconds: int = 3600
    min_shadow_positions: int = 300
    min_shadow_days: int = 84
    min_profit_factor_lcb: float = 1.10
    max_censored_ratio: float = 0.01
    max_reconciliation_abs_usdc: float = 0.10
    max_reconciliation_relative: float = 0.001

    @classmethod
    def from_env(cls) -> "CoreConfig":
        mode_raw = os.getenv("POLYMARKET_CORE_MODE", "shadow").strip().lower()
        try:
            mode = ExecutionMode(mode_raw)
        except ValueError as exc:
            raise ContractError("POLYMARKET_CORE_MODE must be dry_run, shadow, or live") from exc
        config = cls(
            mode=mode,
            live_enabled=_bool("POLYMARKET_CORE_LIVE_ENABLED", False),
            core_db_path=os.getenv("POLYMARKET_CORE_DB", "data/trading-core.sqlite3"),
            model_version=os.getenv("POLYMARKET_CORE_MODEL_VERSION", "market-anchor-v1"),
            feature_version=os.getenv("POLYMARKET_CORE_FEATURE_VERSION", "causal-features-v1"),
            min_probability_edge_positive=_float("POLYMARKET_CORE_MIN_EDGE_PROBABILITY", 0.95),
            min_edge_lcb=_float("POLYMARKET_CORE_MIN_EDGE_LCB", 0.0),
            min_economic_profit_usdc=_float("POLYMARKET_CORE_MIN_EXPECTED_PROFIT_USDC", 0.05),
            max_signal_age_seconds=_int("POLYMARKET_CORE_MAX_SIGNAL_AGE_SECONDS", 300),
            max_single_risk_pct=_float("POLYMARKET_CORE_MAX_SINGLE_RISK_PCT", 0.005),
            max_event_risk_pct=_float("POLYMARKET_CORE_MAX_EVENT_RISK_PCT", 0.01),
            max_total_open_risk_pct=_float("POLYMARKET_CORE_MAX_OPEN_RISK_PCT", 0.02),
            max_visible_depth_fraction=_float("POLYMARKET_CORE_MAX_DEPTH_FRACTION", 0.05),
            research_ticket_usdc=_float("POLYMARKET_CORE_RESEARCH_TICKET_USDC", 5.0),
            clob_min_order_usdc=_float("POLYMARKET_CORE_CLOB_MIN_ORDER_USDC", 2.0),
            max_slippage_bps=_int("POLYMARKET_CORE_MAX_SLIPPAGE_BPS", 100),
            live_arm_max_ttl_seconds=_int("POLYMARKET_CORE_LIVE_ARM_MAX_TTL_SECONDS", 3600),
            min_shadow_positions=_int("POLYMARKET_CORE_MIN_SHADOW_POSITIONS", 300),
            min_shadow_days=_int("POLYMARKET_CORE_MIN_SHADOW_DAYS", 84),
            min_profit_factor_lcb=_float("POLYMARKET_CORE_MIN_PF_LCB", 1.10),
            max_censored_ratio=_float("POLYMARKET_CORE_MAX_CENSORED_RATIO", 0.01),
            max_reconciliation_abs_usdc=_float("POLYMARKET_CORE_MAX_RECONCILIATION_USDC", 0.10),
            max_reconciliation_relative=_float("POLYMARKET_CORE_MAX_RECONCILIATION_REL", 0.001),
        )
        config.validate()
        return config

    def validate(self) -> None:
        percentages = {
            "max_single_risk_pct": self.max_single_risk_pct,
            "max_event_risk_pct": self.max_event_risk_pct,
            "max_total_open_risk_pct": self.max_total_open_risk_pct,
            "max_visible_depth_fraction": self.max_visible_depth_fraction,
        }
        for name, value in percentages.items():
            if not 0 < value <= 1:
                raise ContractError(f"{name} must be in (0, 1]")
        if not (
            self.max_single_risk_pct
            <= self.max_event_risk_pct
            <= self.max_total_open_risk_pct
        ):
            raise ContractError("risk caps must be monotonically increasing")
        if self.mode is ExecutionMode.LIVE and not self.live_enabled:
            raise ContractError("live mode requires POLYMARKET_CORE_LIVE_ENABLED=1")
        if not 0.5 < self.min_probability_edge_positive < 1:
            raise ContractError("edge probability threshold must be in (0.5, 1)")
        if self.research_ticket_usdc <= 0 or self.clob_min_order_usdc <= 0:
            raise ContractError("ticket and exchange minimum must be positive")
