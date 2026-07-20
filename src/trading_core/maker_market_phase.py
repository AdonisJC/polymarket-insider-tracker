"""Deterministic market-phase policy for condition-level maker decisions.

Discovery records facts; this module is the only owner of the trading phase
derived from those facts.  It deliberately uses structured timestamps and
venue state instead of title keywords.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Sequence


class MarketPhase(str, Enum):
    NORMAL = "normal"
    REDUCE_ONLY = "reduce_only"
    EXIT_ONLY = "exit_only"
    TERMINAL = "terminal"


@dataclass(frozen=True, slots=True)
class MarketContext:
    market_id: str
    event_id: str
    token_ids: tuple[str, str]
    end_date: str = ""
    game_start_time: str = ""
    category: str = ""
    tags: tuple[str, ...] = ()
    sports_market_type: str = ""
    accepting_orders: bool = True
    closed: bool = False
    enable_order_book: bool = True
    neg_risk: bool = False


@dataclass(frozen=True, slots=True)
class MarketPhaseDecision:
    market_id: str
    phase: MarketPhase
    safe_cutoff: datetime | None
    cutoff_source: str
    cohort: str
    confidence: str
    reasons: tuple[str, ...]
    policy_version: str


@dataclass(frozen=True, slots=True)
class MarketPhasePolicy:
    reduce_only_seconds: int = 86_400
    exit_only_seconds: int = 3_600
    policy_version: str = "maker-market-phase-v1"

    def __post_init__(self) -> None:
        if self.reduce_only_seconds <= 0 or self.exit_only_seconds <= 0:
            raise ValueError("maker phase windows must be positive")
        if self.exit_only_seconds > self.reduce_only_seconds:
            raise ValueError("exit-only window cannot exceed reduce-only window")

    def evaluate(
        self,
        context: MarketContext,
        *,
        observed_at: datetime | None = None,
        dedicated_fair_value_healthy: bool = False,
    ) -> MarketPhaseDecision:
        now = observed_at or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        cohort = self._cohort(context)
        if context.closed:
            return self._decision(
                context, MarketPhase.TERMINAL, None, "official_closed", cohort,
                "high", ("official market state is closed",),
            )

        cutoff, source = self._safe_cutoff(context, now=now)
        reasons: list[str] = []
        if not context.accepting_orders or not context.enable_order_book:
            reasons.append("venue is not accepting executable order-book orders")
            return self._decision(
                context, MarketPhase.EXIT_ONLY, cutoff, source or "venue_state",
                cohort, "high", tuple(reasons),
            )
        if cutoff is None:
            return self._decision(
                context, MarketPhase.EXIT_ONLY, None, "missing",
                cohort, "low", ("safe trading cutoff is missing or invalid",),
            )

        seconds = (cutoff - now).total_seconds()
        if source == "game_start_time" and seconds <= 0 and not dedicated_fair_value_healthy:
            reasons.append("scheduled event is in-play without a dedicated healthy fair-value source")
            return self._decision(
                context, MarketPhase.EXIT_ONLY, cutoff, source, cohort, "high", tuple(reasons),
            )
        if seconds <= self.exit_only_seconds:
            reasons.append("market is inside the exit-only safety window")
            return self._decision(
                context, MarketPhase.EXIT_ONLY, cutoff, source, cohort, "high", tuple(reasons),
            )
        if seconds <= self.reduce_only_seconds:
            reasons.append("market is inside the reduce-only safety window")
            return self._decision(
                context, MarketPhase.REDUCE_ONLY, cutoff, source, cohort, "high", tuple(reasons),
            )
        return self._decision(
            context, MarketPhase.NORMAL, cutoff, source, cohort, "high",
            ("market is outside all catalyst safety windows",),
        )

    def _decision(
        self,
        context: MarketContext,
        phase: MarketPhase,
        cutoff: datetime | None,
        source: str,
        cohort: str,
        confidence: str,
        reasons: Sequence[str],
    ) -> MarketPhaseDecision:
        return MarketPhaseDecision(
            market_id=context.market_id,
            phase=phase,
            safe_cutoff=cutoff,
            cutoff_source=source,
            cohort=cohort,
            confidence=confidence,
            reasons=tuple(dict.fromkeys(str(reason) for reason in reasons if reason)),
            policy_version=self.policy_version,
        )

    def _safe_cutoff(self, context: MarketContext, *, now: datetime | None = None) -> tuple[datetime | None, str]:
        game_start = self._parse_time(context.game_start_time)
        end = self._parse_time(context.end_date)
        if game_start is not None:
            observed = now or datetime.now(timezone.utc)
            if observed.tzinfo is None:
                observed = observed.replace(tzinfo=timezone.utc)
            if game_start > observed:
                return game_start, "game_start_time"
            if end is not None and end > observed:
                return end, "end_date"
            return game_start, "game_start_time"
        if end is not None:
            return end, "end_date"
        return None, ""

    @staticmethod
    def _parse_time(value: str) -> datetime | None:
        raw = str(value or "").strip()
        if not raw:
            return None
        # Gamma sometimes emits an ISO-8601 offset as ``+00`` rather than
        # ``+00:00``.  Python 3.10 rejects that valid short-offset form, which
        # must never turn a known scheduled start into a missing cutoff.
        if len(raw) >= 3 and raw[-3] in {"+", "-"} and raw[-2:].isdigit():
            raw = f"{raw}:00"
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)

    @staticmethod
    def _cohort(context: MarketContext) -> str:
        if context.game_start_time or context.sports_market_type:
            return "scheduled_sports"
        category = str(context.category or "").strip().lower().replace(" ", "_")
        return category or "general"
