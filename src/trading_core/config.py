"""Strict configuration for the new core; shadow mode is the default."""

from __future__ import annotations

from dataclasses import dataclass
import os

from .contracts import ContractError, ExecutionMode, stable_id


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
    maker_gamma: float = 0.1
    maker_min_spread: float = 0.01
    maker_max_spread: float = 0.15
    maker_order_size_usdc: float = 5.0
    maker_max_inventory_usdc: float = 50.0
    maker_requote_interval_seconds: int = 5
    maker_min_markets: int = 3
    maker_max_markets: int = 20
    maker_candidate_markets: int = 40
    maker_exploration_fraction: float = 0.25
    maker_min_market_liquidity_usdc: float = 10000.0
    maker_min_time_to_resolution_seconds: int = 86400
    maker_phase_reduce_only_seconds: int = 86400
    maker_phase_exit_only_seconds: int = 3600
    maker_max_condition_loss_usdc: float = 10.0
    maker_shadow_bootstrap_condition_loss_usdc: float = 5.0
    maker_max_portfolio_worst_loss_usdc: float = 40.0
    maker_min_complete_set_edge: float = 0.01
    maker_min_closed_events: int = 50
    maker_strategy_version: str = "maker-condition-v5"
    maker_data_quality_version: str = "maker-feed-v5"
    maker_evidence_generation: str = "research-1"
    maker_markout_model_source_version: str = ""
    maker_markout_model_artifact_id: str = ""
    maker_research_enabled: bool = True
    maker_market_catalog_path: str = "data/runtime/active-markets.json"
    maker_book_stale_seconds: int = 90
    maker_event_poll_seconds: float = 1.0
    maker_min_book_depth_usdc: float = 100.0
    maker_max_total_exposure_usdc: float = 100.0
    maker_shadow_queue_fraction: float = 1.0
    maker_min_admission_fills: int = 500
    maker_min_admission_days: int = 28
    maker_max_drawdown_usdc: float = 25.0
    maker_min_probability: float = 0.05
    maker_min_research_score: float = 30.0
    maker_require_ws: bool = True

    @property
    def maker_evidence_profile(self) -> dict[str, object]:
        """Frozen inputs that define whether maker evidence is comparable.

        The operator-facing data-quality name remains readable, while the
        derived fingerprint prevents a run with weaker feed, fill, quoting, or
        selection assumptions from satisfying a gate for another run.
        Runtime mode is deliberately excluded so Shadow evidence can gate the
        identical tiny-Live policy.
        """
        from .maker_market_selection import MarketSelectionPolicy

        selection = MarketSelectionPolicy()
        return {
            "profile_schema": 10,
            "strategy_version": self.maker_strategy_version,
            "data_quality_base": self.maker_data_quality_version,
            # A generation is a preregistered evaluation cohort.  It changes
            # the evidence partition without pretending that the trading
            # policy changed.
            "evidence_generation": self.maker_evidence_generation,
            "research_enabled": self.maker_research_enabled,
            "markout_model_source": (
                self.maker_markout_model_source_version.strip()
                or "current-generation"
            ),
            "markout_model_artifact_id": (
                self.maker_markout_model_artifact_id.strip() or "rolling-research"
            ),
            "markout_transfer": "side-price-decile-hierarchical-v1",
            "require_ws": self.maker_require_ws,
            "fill_model": "trade-through-queue-v2-atomic-application",
            "clob_persistence": "canonical-economic-facts-plus-materialized-book-state-v1",
            "ws_book_state_levels": 50,
            "ws_mid_sample_period_seconds": 1,
            "ws_bootstrap": "materialized-current-book-plus-bounded-trade-mid-history-v2",
            "ws_book_freshness": "continuous-transport-current-epoch-snapshot-v1",
            "market_selection": "maker-market-economics-v2-actual-fill-markout",
            "candidate_selection": "reward-volume-liquidity-plus-bounded-rotation-v1",
            "candidate_exploration_fraction": self.maker_exploration_fraction,
            "candidate_rotation_bucket_hours": 6,
            "quote_placement": "condition-joint-plan-queue-aware-intent-v2",
            "quote_intent": "immutable-price-size-risk-envelope-v1",
            "order_lifecycle": "single-authority-keep-freeze-cancel-replace-v1",
            "order_value": "queue-flow-markout-inventory-lcb-v1",
            "replacement_policy": "replacement-lcb-minus-keep-ucb-and-switch-cost-v1",
            "execution_command": "transactional-outbox-reconcile-unknown-v1",
            "feed_health_policy": "healthy-suspect-unrecoverable-v1",
            "market_selection_policy": {
                "minimum_score": selection.minimum_score,
                "arrival_reference_per_minute": selection.arrival_reference_per_minute,
                "depth_reference_multiple": selection.depth_reference_multiple,
                "hard_stop_hours_to_resolution": selection.hard_stop_hours_to_resolution,
                "full_resolution_score_hours": selection.full_resolution_score_hours,
                "missing_component_score": selection.missing_component_score,
                "confidence_floor": selection.confidence_floor,
                "min_ev_samples": selection.min_ev_samples,
                "one_sided_z": selection.one_sided_z,
                "min_quote_ev_lcb_usdc": selection.min_quote_ev_lcb_usdc,
                "weights": dict(selection.weights),
            },
            "executability": "shadow-live-executability-v1",
            "markout_model": "actual-fill-price-1s-10s-60s-300s-v1",
            "forward_evidence_policy": "arrival-positive-only-1s-optional-evidence90-v1",
            "quote_profitability_gate": "shadow-research-live-positive-ev-lcb-v1",
            "market_lifecycle": "structured-safe-cutoff-phase-v1",
            "phase_reduce_only_seconds": self.maker_phase_reduce_only_seconds,
            "phase_exit_only_seconds": self.maker_phase_exit_only_seconds,
            "condition_planner": "binary-condition-terminal-scenarios-v1",
            "max_condition_loss_usdc": self.maker_max_condition_loss_usdc,
            "shadow_bootstrap": "non-markout-evidence-complete-condition-risk-bounded-v1",
            "shadow_bootstrap_condition_loss_usdc": self.maker_shadow_bootstrap_condition_loss_usdc,
            "max_portfolio_worst_loss_usdc": self.maker_max_portfolio_worst_loss_usdc,
            "min_complete_set_edge": self.maker_min_complete_set_edge,
            "inventory_accounting": "maker-versioned-fill-plus-terminal-settlement-v2",
            "settlement_model": "idempotent-payout-vector-v1",
            "valuation_policy": "executable-bid-or-confirmed-terminal-payout-v3",
            "rest_reconcile": "background-progressive-coverage-backoff-6x12s-v3",
            "admission_policy": "event-episode-block-bootstrap-v2",
            "min_closed_events": self.maker_min_closed_events,
            "incentive_truth": "confirmed-receipt-only-v1",
            "evidence_gap_policy": "per-order-censor-ratio-gated-v1",
            "max_censored_ratio": self.max_censored_ratio,
            "post_only": True,
            "gamma": self.maker_gamma,
            "min_spread": self.maker_min_spread,
            "max_spread": self.maker_max_spread,
            "order_size_usdc": self.maker_order_size_usdc,
            "max_inventory_usdc": self.maker_max_inventory_usdc,
            # This is a control-loop cadence in v5.  It is deliberately not a
            # resting-order expiry: queue-preserving lifecycle decisions own
            # cancellation and replacement.
            "control_loop_seconds": self.maker_requote_interval_seconds,
            "book_stale_seconds": self.maker_book_stale_seconds,
            "min_book_depth_usdc": self.maker_min_book_depth_usdc,
            "max_total_exposure_usdc": self.maker_max_total_exposure_usdc,
            "shadow_queue_fraction": self.maker_shadow_queue_fraction,
            "min_probability": self.maker_min_probability,
            "min_research_score": self.maker_min_research_score,
            "min_market_liquidity_usdc": self.maker_min_market_liquidity_usdc,
            "min_time_to_resolution_seconds": self.maker_min_time_to_resolution_seconds,
            "min_markets": self.maker_min_markets,
            "max_markets": self.maker_max_markets,
            "candidate_markets": self.maker_candidate_markets,
            "clob_min_order_usdc": self.clob_min_order_usdc,
        }

    @property
    def maker_evidence_version(self) -> str:
        digest = stable_id("maker_evidence_profile", self.maker_evidence_profile).rsplit("_", 1)[-1]
        return f"{self.maker_data_quality_version}:{digest[:16]}"

    @property
    def maker_markout_model_evidence_version(self) -> str:
        """Frozen training cohort used by the queue-value model.

        During research this defaults to the current cohort.  A clean
        production cohort must explicitly pin the completed research cohort;
        its fills and PnL then remain independent while the model is read-only.
        """
        source = self.maker_markout_model_source_version.strip()
        return source or self.maker_evidence_version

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
            maker_gamma=_float("POLYMARKET_CORE_MAKER_GAMMA", 0.1),
            maker_min_spread=_float("POLYMARKET_CORE_MAKER_MIN_SPREAD", 0.01),
            maker_max_spread=_float("POLYMARKET_CORE_MAKER_MAX_SPREAD", 0.15),
            maker_order_size_usdc=_float("POLYMARKET_CORE_MAKER_ORDER_SIZE_USDC", 5.0),
            maker_max_inventory_usdc=_float("POLYMARKET_CORE_MAKER_MAX_INVENTORY_USDC", 50.0),
            maker_requote_interval_seconds=_int("POLYMARKET_CORE_MAKER_REQUOTE_SECONDS", 5),
            maker_min_markets=_int("POLYMARKET_CORE_MAKER_MIN_MARKETS", 3),
            maker_max_markets=_int("POLYMARKET_CORE_MAKER_MAX_MARKETS", 20),
            maker_candidate_markets=_int("POLYMARKET_CORE_MAKER_CANDIDATE_MARKETS", 40),
            maker_exploration_fraction=_float("POLYMARKET_CORE_MAKER_EXPLORATION_FRACTION", 0.25),
            maker_min_market_liquidity_usdc=_float("POLYMARKET_CORE_MAKER_MIN_LIQUIDITY", 10000.0),
            maker_min_time_to_resolution_seconds=_int("POLYMARKET_CORE_MAKER_MIN_TTR_SECONDS", 86400),
            maker_phase_reduce_only_seconds=_int("POLYMARKET_CORE_MAKER_REDUCE_ONLY_SECONDS", 86400),
            maker_phase_exit_only_seconds=_int("POLYMARKET_CORE_MAKER_EXIT_ONLY_SECONDS", 3600),
            maker_max_condition_loss_usdc=_float("POLYMARKET_CORE_MAKER_MAX_CONDITION_LOSS_USDC", 10.0),
            maker_shadow_bootstrap_condition_loss_usdc=_float(
                "POLYMARKET_CORE_MAKER_SHADOW_BOOTSTRAP_CONDITION_LOSS_USDC", 5.0,
            ),
            maker_max_portfolio_worst_loss_usdc=_float("POLYMARKET_CORE_MAKER_MAX_PORTFOLIO_WORST_LOSS_USDC", 40.0),
            maker_min_complete_set_edge=_float("POLYMARKET_CORE_MAKER_MIN_COMPLETE_SET_EDGE", 0.01),
            maker_min_closed_events=_int("POLYMARKET_CORE_MAKER_MIN_CLOSED_EVENTS", 50),
            maker_strategy_version=os.getenv("POLYMARKET_CORE_MAKER_STRATEGY_VERSION", "maker-condition-v5"),
            maker_data_quality_version=os.getenv("POLYMARKET_CORE_MAKER_DATA_QUALITY_VERSION", "maker-feed-v5"),
            maker_evidence_generation=os.getenv(
                "POLYMARKET_CORE_MAKER_EVIDENCE_GENERATION", "research-1",
            ),
            maker_markout_model_source_version=os.getenv(
                "POLYMARKET_CORE_MAKER_MARKOUT_MODEL_SOURCE_VERSION", "",
            ),
            maker_markout_model_artifact_id=os.getenv(
                "POLYMARKET_CORE_MAKER_MARKOUT_MODEL_ARTIFACT_ID", "",
            ),
            maker_research_enabled=_bool("POLYMARKET_CORE_MAKER_RESEARCH_ENABLED", True),
            maker_market_catalog_path=os.getenv(
                "POLYMARKET_CORE_MARKET_CATALOG", "data/runtime/active-markets.json"
            ),
            maker_book_stale_seconds=_int("POLYMARKET_CORE_MAKER_BOOK_STALE_SECONDS", 90),
            maker_event_poll_seconds=_float("POLYMARKET_CORE_MAKER_EVENT_POLL_SECONDS", 1.0),
            maker_min_book_depth_usdc=_float("POLYMARKET_CORE_MAKER_MIN_DEPTH_USDC", 100.0),
            maker_max_total_exposure_usdc=_float("POLYMARKET_CORE_MAKER_MAX_TOTAL_EXPOSURE_USDC", 100.0),
            maker_shadow_queue_fraction=_float("POLYMARKET_CORE_MAKER_SHADOW_QUEUE_FRACTION", 1.0),
            maker_min_admission_fills=_int("POLYMARKET_CORE_MAKER_MIN_ADMISSION_FILLS", 500),
            maker_min_admission_days=_int("POLYMARKET_CORE_MAKER_MIN_ADMISSION_DAYS", 28),
            maker_max_drawdown_usdc=_float("POLYMARKET_CORE_MAKER_MAX_DRAWDOWN_USDC", 25.0),
            maker_min_probability=_float("POLYMARKET_CORE_MAKER_MIN_PROBABILITY", 0.05),
            maker_min_research_score=_float("POLYMARKET_CORE_MAKER_MIN_RESEARCH_SCORE", 30.0),
            maker_require_ws=_bool("POLYMARKET_CORE_MAKER_REQUIRE_WS", True),
        )
        config.validate()
        return config

    def validate(self) -> None:
        if not self.maker_evidence_generation.strip():
            raise ContractError("maker_evidence_generation must not be empty")
        if not self.maker_research_enabled and not (
            self.maker_markout_model_source_version.strip()
            and self.maker_markout_model_artifact_id.strip()
        ):
            raise ContractError(
                "a research-disabled cohort must pin both the markout model "
                "source evidence version and immutable artifact id"
            )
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
        if self.maker_min_spread <= 0 or self.maker_max_spread < self.maker_min_spread:
            raise ContractError("maker spread bounds are invalid")
        if self.maker_requote_interval_seconds <= 0 or self.maker_book_stale_seconds <= 0:
            raise ContractError("maker timing must be positive")
        if (
            self.maker_phase_exit_only_seconds <= 0
            or self.maker_phase_reduce_only_seconds < self.maker_phase_exit_only_seconds
        ):
            raise ContractError("maker phase windows are invalid")
        if self.maker_max_condition_loss_usdc <= 0:
            raise ContractError("maker condition loss limit must be positive")
        if not (
            0 < self.maker_shadow_bootstrap_condition_loss_usdc
            <= self.maker_max_condition_loss_usdc
        ):
            raise ContractError("maker Shadow bootstrap loss limit is invalid")
        if self.maker_max_portfolio_worst_loss_usdc < self.maker_max_condition_loss_usdc:
            raise ContractError("maker portfolio loss limit must cover one condition")
        if not 0 <= self.maker_min_complete_set_edge < 1:
            raise ContractError("maker complete-set edge must be within [0,1)")
        if self.maker_min_closed_events <= 1:
            raise ContractError("maker closed-event admission sample must exceed one")
        if self.maker_min_markets <= 0 or self.maker_max_markets < self.maker_min_markets:
            raise ContractError("maker market counts are invalid")
        if self.maker_candidate_markets < self.maker_max_markets:
            raise ContractError("maker candidate markets must cover maker max markets")
        if not 0 <= self.maker_exploration_fraction <= 0.5:
            raise ContractError("maker exploration fraction must be within [0,0.5]")
        if not 0 <= self.maker_shadow_queue_fraction <= 5:
            raise ContractError("maker shadow queue fraction must be within [0,5]")
        if self.maker_max_total_exposure_usdc < self.maker_max_inventory_usdc:
            raise ContractError("maker total exposure must cover per-token inventory")
        if not 0 < self.maker_min_probability < 0.5:
            raise ContractError("maker minimum probability must be within (0,0.5)")
        if not 0 <= self.maker_min_research_score <= 100:
            raise ContractError("maker research score must be within [0,100]")
