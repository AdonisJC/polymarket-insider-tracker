from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from pipeline_utils import safe_float


@dataclass(frozen=True)
class MarketTopology:
    topology: str
    risk_class: str
    confidence: float
    cap_multiplier: float
    reason: str

    def as_dict(self) -> Dict[str, Any]:
        return {
            "topology": self.topology,
            "risk_class": self.risk_class,
            "confidence": round(self.confidence, 4),
            "cap_multiplier": round(self.cap_multiplier, 4),
            "reason": self.reason,
        }


class MarketTopologyClassifier:
    """Classify a market by payoff shape, not by sport label alone."""

    GAME_LEG_PATTERNS = [
        re.compile(r"\bgame\s*\d+\s*winner\b", re.I),
        re.compile(r"\bmap\s*\d+\s*winner\b", re.I),
        re.compile(r"\bset\s*\d+\s*winner\b", re.I),
        re.compile(r"\bbo1\b", re.I),
    ]
    RECOVERY_PATTERNS = [
        re.compile(r"\bhandicap\b", re.I),
        re.compile(r"\bspread\b", re.I),
        re.compile(r"\(\s*[+-]\d", re.I),
    ]
    TOTAL_PATTERNS = [
        re.compile(r"\bo/u\b", re.I),
        re.compile(r"\bover\b.*\bunder\b", re.I),
        re.compile(r"\btotal\b", re.I),
    ]
    SLOW_PATTERNS = [
        re.compile(r"\belection\b", re.I),
        re.compile(r"\bpresident\b", re.I),
        re.compile(r"\bfed\b", re.I),
        re.compile(r"\binflation\b", re.I),
        re.compile(r"\bbitcoin.*above\b", re.I),
    ]

    @classmethod
    def classify(
        cls,
        *,
        market: str = "",
        slug: str = "",
        market_type: str = "",
        entry_price: float = 0.0,
        remaining_hours: Optional[float] = None,
    ) -> MarketTopology:
        text = f"{market or ''} {slug or ''}".lower()
        price = safe_float(entry_price)
        reasons: List[str] = []

        has_game_leg = any(pattern.search(text) for pattern in cls.GAME_LEG_PATTERNS)
        has_recovery_shape = any(pattern.search(text) for pattern in cls.RECOVERY_PATTERNS)
        has_total_shape = any(pattern.search(text) for pattern in cls.TOTAL_PATTERNS)
        has_slow_shape = any(pattern.search(text) for pattern in cls.SLOW_PATTERNS)

        if has_recovery_shape:
            reasons.append("spread/handicap or multi-leg match shape")
            return MarketTopology("reversal_capable", "recovery", 0.78, 1.00, "; ".join(reasons))

        if market_type == "esports" and re.search(r"\bbo[357]\b", text, re.I):
            reasons.append("esports match winner can gap directly to terminal resolution")
            return MarketTopology("terminal_jump", "strict", 0.74, 0.72, "; ".join(reasons))

        if has_game_leg or has_total_shape:
            reasons.append("single-leg or total market shape")
            return MarketTopology("terminal_jump", "strict", 0.76, 0.70, "; ".join(reasons))

        if has_slow_shape or market_type in {"politics_geo", "crypto", "fed_macro"}:
            reasons.append("slow-resolution event shape")
            return MarketTopology("slow_resolution", "signal_first", 0.64, 0.90, "; ".join(reasons))

        if remaining_hours is not None:
            if remaining_hours <= 0:
                reasons.append("expired or terminal event window")
                return MarketTopology("terminal_jump", "strict", 0.72, 0.70, "; ".join(reasons))
            if remaining_hours < 0.5 and price >= 0.70:
                reasons.append("near-terminal high-price setup")
                return MarketTopology("terminal_jump", "strict", 0.68, 0.75, "; ".join(reasons))

        if price >= 0.85:
            reasons.append("high entry price")
            return MarketTopology("terminal_jump", "strict", 0.58, 0.75, "; ".join(reasons))

        if market_type in {"mlb", "soccer", "nhl"}:
            reasons.append(f"{market_type} tends to allow in-event recovery")
            return MarketTopology("reversal_capable", "recovery", 0.62, 1.00, "; ".join(reasons))

        if market_type in {"tennis", "esports", "nba"}:
            reasons.append(f"{market_type} unknown substructure, keep strict")
            return MarketTopology("unknown", "strict", 0.50, 1.00, "; ".join(reasons))

        return MarketTopology("unknown", "strict", 0.45, 1.00, "insufficient topology evidence")
