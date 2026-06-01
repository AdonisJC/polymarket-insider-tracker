from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence

from pipeline_utils import (
    flatten_recent_actions_payload,
    load_latest_json,
    load_watchlist_rows,
    safe_float,
    safe_int,
    short_address,
)
from market_topology import MarketTopologyClassifier
from position_lifecycle import PositionLifecycleController, PositionLifecycleInput
try:
    from position_lifecycle_gate import PositionLifecycleGate
except ImportError:
    class PositionLifecycleGate:
        def __init__(self, *a, **kw): pass
        def evaluate(self, *a, **kw): return {"enabled": False, "soft_stop_enabled": False}
        def assessment(self, *a, **kw): return self.evaluate(*a, **kw)


@dataclass
class ActionCandidate:
    address: str
    market: str
    outcome: str
    direction: str
    price: float
    usdc_size: float
    hours_ago: float
    quality_score: float
    primary_theme: str
    style_tags: List[str]
    total_score: float = 0.0
    decision: str = "pending"
    decision_reason: str = ""
    position_suggestion: str = ""
    risk_note: str = ""


@dataclass
class RuleReviewTrendReview:
    decision: str
    score: float
    confidence: str
    entry_guidance: str
    reason: str
    risk_note: str
    position_multiplier: float
    max_entry_price: float
    stop_loss_price: float
    take_profit_price: float
    stop_loss_pct: float
    take_profit_pct: float


@dataclass
class RuleReviewPositionReview:
    action: str
    reason: str
    risk_note: str
    current_price: float
    pnl_pct: float
    state_updates: Dict[str, Any] = field(default_factory=dict)


class RuleReviewAnalyzer:
    """Rule-review layer used for both scheduled reports and live trade confirmation."""

    def __init__(self, data_dir: str = "data"):
        self.data_dir = data_dir
        self.watchlist_rows: List[Dict] = []
        self.flat_actions: List[Dict] = []
        self.lifecycle_gate = PositionLifecycleGate(data_dir=data_dir)

    @staticmethod
    def _ratio_env(name: str, default: float) -> float:
        raw = str(os.getenv(name, default)).strip()
        try:
            value = float(raw)
        except ValueError:
            return default
        if value > 1:
            value = value / 100.0
        if value <= 0 or value >= 1:
            return default
        return value

    @staticmethod
    def _unit_ratio_env(name: str, default: float) -> float:
        raw = str(os.getenv(name, default)).strip()
        try:
            value = float(raw)
        except ValueError:
            return default
        if value > 1:
            value = value / 100.0
        if value <= 0 or value > 1:
            return default
        return value

    @staticmethod
    def _int_env(name: str, default: int) -> int:
        try:
            return int(float(os.getenv(name, str(default))))
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _bool_env(name: str, default: bool) -> bool:
        raw = str(os.getenv(name, "1" if default else "0")).strip().lower()
        if raw in {"1", "true", "yes", "on"}:
            return True
        if raw in {"0", "false", "no", "off"}:
            return False
        return default

    @staticmethod
    def _runner_trailing_gap(risk_class: str, topology_name: str, base_gap: float) -> float:
        gap = max(0.03, min(base_gap, 0.80))
        if topology_name == "terminal_jump":
            return max(gap, 0.22)
        if risk_class == "recovery":
            return max(gap, 0.20)
        if risk_class == "strict":
            return min(gap, 0.12)
        return gap

    def load_data(self) -> bool:
        core_watchlist, _ = load_latest_json(self.data_dir, "core-watchlist-*.json")
        recent_actions, _ = load_latest_json(self.data_dir, "recent-actions-*.json")
        self.watchlist_rows = load_watchlist_rows(core_watchlist)
        self.flat_actions = flatten_recent_actions_payload(recent_actions)
        return bool(self.watchlist_rows and self.flat_actions)

    def get_address_info(self, address: str) -> Optional[Dict]:
        for row in self.watchlist_rows:
            if row.get("address") == address:
                return row
        return None

    @staticmethod
    def infer_market_theme(market: str) -> str:
        text = (market or "").lower()
        keyword_map = {
            "Politics/Elections": ["trump", "biden", "election", "vote", "president", "senate", "house"],
            "Fed/Macro": ["fed", "rate", "inflation", "cpi", "gdp", "recession", "economy"],
            "Geopolitics": ["war", "ukraine", "russia", "china", "israel", "iran", "conflict"],
            "Crypto": ["bitcoin", "btc", "ethereum", "eth", "crypto", "etf", "sec"],
            "Tech/AI": ["ai", "openai", "chatgpt", "google", "apple", "tech"],
            "Sports": ["super bowl", "nba", "nfl", "world cup", "olympic", "champions league", "premier league"],
            "Entertainment": ["oscar", "grammy", "movie", "film", "music"],
        }
        for theme, keywords in keyword_map.items():
            if any(keyword in text for keyword in keywords):
                return theme
        return "General"

    @staticmethod
    def _style_tags(row: Dict) -> List[str]:
        style = row.get("style_profile", {})
        tags = list(row.get("style_tags") or [])
        tags.extend(style.get("style_tags", []))
        tags.extend(style.get("secondary_themes", []))
        return [str(item) for item in tags if str(item).strip()]

    def calculate_score(self, candidate: ActionCandidate) -> float:
        quality = min(candidate.quality_score / 100.0, 1.0) * 40.0
        market_theme = self.infer_market_theme(candidate.market)
        if market_theme == candidate.primary_theme:
            match = 30.0
        elif market_theme in candidate.style_tags:
            match = 20.0
        else:
            match = 8.0

        if candidate.hours_ago <= 2:
            freshness = 20.0
        elif candidate.hours_ago <= 6:
            freshness = 12.0
        elif candidate.hours_ago <= 12:
            freshness = 6.0
        else:
            freshness = 0.0

        if candidate.usdc_size >= 10000:
            size = 10.0
        elif candidate.usdc_size >= 5000:
            size = 8.0
        elif candidate.usdc_size >= 1000:
            size = 5.0
        else:
            size = 2.0
        return round(quality + match + freshness + size, 2)

    def filter_and_score(self) -> List[ActionCandidate]:
        candidates: List[ActionCandidate] = []
        for action in self.flat_actions:
            if safe_float(action.get("hours_ago"), 999.0) > 12:
                continue
            if safe_float(action.get("usdc_size")) < 500:
                continue

            info = self.get_address_info(action.get("address", ""))
            if not info:
                continue

            style = info.get("style_profile", {})
            candidate = ActionCandidate(
                address=action.get("address", ""),
                market=action.get("market", ""),
                outcome=str(action.get("outcome", "")),
                direction=(action.get("direction") or action.get("side") or "BUY").upper(),
                price=safe_float(action.get("price")),
                usdc_size=safe_float(action.get("usdc_size")),
                hours_ago=safe_float(action.get("hours_ago")),
                quality_score=safe_float(info.get("quality_score")),
                primary_theme=info.get("primary_theme") or style.get("primary_theme", "General"),
                style_tags=self._style_tags(info),
            )
            candidate.total_score = self.calculate_score(candidate)
            self.make_decision(candidate)
            candidates.append(candidate)

        candidates.sort(key=lambda item: item.total_score, reverse=True)
        return candidates[:5]

    def make_decision(self, candidate: ActionCandidate) -> None:
        if candidate.total_score >= 75:
            candidate.decision = "follow"
            candidate.position_suggestion = f"Follow ${min(candidate.usdc_size * 0.12, 800):.0f}"
            candidate.risk_note = "Use trend-analysis confirmation before live trade"
        elif candidate.total_score >= 60:
            candidate.decision = "observe"
            candidate.position_suggestion = "Observe"
            candidate.risk_note = "Wait for stronger confirmation"
        else:
            candidate.decision = "skip"
            candidate.position_suggestion = "Skip"
            candidate.risk_note = "Signal quality too weak"

        reasons = []
        if candidate.quality_score >= 70:
            reasons.append(f"quality {candidate.quality_score:.0f}")
        if candidate.hours_ago <= 4:
            reasons.append(f"fresh {candidate.hours_ago:.1f}h")
        if candidate.usdc_size >= 5000:
            reasons.append(f"size ${candidate.usdc_size/1000:.1f}K")
        candidate.decision_reason = ", ".join(reasons) or "rule score"

    @staticmethod
    def _entry_cap_for_enter_now(avg_price: float, signal_tier: str) -> float:
        if avg_price <= 0:
            return 0.0

        if signal_tier == "multi_address_resonance":
            if avg_price <= 0.35:
                cap = max(avg_price * 1.08, avg_price + 0.025)
            elif avg_price <= 0.55:
                cap = max(avg_price * 1.06, avg_price + 0.02)
            else:
                cap = max(avg_price * 1.03, avg_price + 0.015)
        else:
            if avg_price <= 0.35:
                cap = max(avg_price * 1.06, avg_price + 0.02)
            elif avg_price <= 0.50:
                cap = max(avg_price * 1.05, avg_price + 0.015)
            else:
                cap = max(avg_price * 1.025, avg_price + 0.01)

        return round(min(0.95, cap), 4)

    @staticmethod
    def _entry_cap_for_observe(avg_price: float, signal_tier: str) -> float:
        if avg_price <= 0:
            return 0.0

        if signal_tier == "multi_address_resonance":
            cap = max(avg_price * 0.995, avg_price - 0.005)
        else:
            cap = max(avg_price * 0.99, avg_price - 0.01)

        return round(max(0.01, min(0.95, cap)), 4)

    def review_trend_signal(
        self,
        signal: Any,
        related_rows: Optional[Sequence[Dict]] = None,
    ) -> RuleReviewTrendReview:
        rows = [row for row in (related_rows or []) if row]

        trend_strength = safe_float(getattr(signal, "trend_strength", 0.0))
        avg_price = safe_float(getattr(signal, "avg_price", 0.0))
        total_size = safe_float(getattr(signal, "total_size", 0.0))
        time_span_hours = safe_float(getattr(signal, "time_span_hours", 0.0))
        direction = str(getattr(signal, "direction", "BUY") or "BUY").upper()
        market = str(getattr(signal, "market", "") or "")
        signal_tier = str(getattr(signal, "signal_tier", "noise_probe") or "noise_probe")
        distinct_addresses = list(getattr(signal, "distinct_addresses", []) or [])
        action_count = len(list(getattr(signal, "actions", []) or []))
        market_theme = self.infer_market_theme(market)

        quality_inputs = [safe_float(row.get("quality_score")) for row in rows if row.get("quality_score") is not None]
        avg_quality = sum(quality_inputs) / len(quality_inputs) if quality_inputs else 0.0

        theme_matches = 0
        diversified_count = 0
        conviction_count = 0
        for row in rows:
            style = row.get("style_profile", {})
            primary = row.get("primary_theme") or style.get("primary_theme")
            secondaries = set(style.get("secondary_themes", []))
            tags = set(self._style_tags(row))
            if primary == market_theme or market_theme in secondaries or market_theme in tags:
                theme_matches += 1
            if "diversified" in tags or "broad-scanner" in tags:
                diversified_count += 1
            if "high-conviction" in tags or "signal-anchor" in tags:
                conviction_count += 1

        score = 0.0
        score += min(28.0, trend_strength * 0.28)
        score += min(12.0, safe_float(action_count) * 2.5)
        score += min(10.0, (avg_quality / 100.0) * 10.0)
        score += min(10.0, safe_float(theme_matches) * 3.5)
        score += min(6.0, diversified_count * 1.5)
        score += min(6.0, conviction_count * 2.0)

        if signal_tier == "multi_address_resonance":
            score += 16.0
            score += min(12.0, safe_float(len(distinct_addresses)) * 4.5)
        elif signal_tier == "single_address_conviction":
            score += 9.0
            score += min(6.0, max(0.0, safe_float(action_count) - 2.0) * 2.0)
        else:
            score -= 6.0
            score += min(4.0, safe_float(len(distinct_addresses)) * 2.0)

        if total_size >= 50000:
            score += 8.0
        elif total_size >= 25000:
            score += 6.0
        elif total_size >= 10000:
            score += 4.0

        if 6 <= time_span_hours <= 36:
            score += 5.0
        elif 2 <= time_span_hours < 6 or 36 < time_span_hours <= 48:
            score += 2.0

        if avg_price <= 0.20:
            score += 18.0
        elif avg_price <= 0.35:
            score += 15.0
        elif avg_price <= 0.50:
            score += 11.0
        elif avg_price <= 0.62:
            score += 7.0
        elif avg_price <= 0.72:
            score += 3.0
        elif avg_price <= 0.82:
            score -= 4.0
        elif avg_price <= 0.90:
            score -= 11.0
        else:
            score -= 18.0

        if direction == "SELL":
            score -= 2.0

        score = round(max(0.0, min(100.0, score)), 2)

        if score >= 86:
            confidence = "high"
        elif score >= 74:
            confidence = "medium"
        else:
            confidence = "low"

        reasons = []
        if trend_strength >= 80:
            reasons.append(f"trend {trend_strength:.0f}/100")
        if len(distinct_addresses) >= 3:
            reasons.append(f"{len(distinct_addresses)} aligned addresses")
        elif signal_tier == "single_address_conviction" and action_count >= 3:
            reasons.append(f"{action_count} repeated adds from one address")
        if avg_quality >= 70:
            reasons.append(f"quality {avg_quality:.0f}")
        if theme_matches >= 2:
            reasons.append(f"{market_theme} match")
        reasons.append(signal_tier.replace("_", " "))
        if avg_price >= 0.82:
            reasons.append("price stretched")
        elif avg_price <= 0.50:
            reasons.append("good odds value")
        elif avg_price <= 0.62:
            reasons.append("entry still acceptable")

        decision = "skip"
        position_multiplier = 0.0
        max_entry_price = 0.0
        if (
            signal_tier == "multi_address_resonance"
            and score >= 80
            and trend_strength >= 70
            and avg_price <= 0.76
        ):
            decision = "enter_now"
            if avg_price <= 0.35:
                position_multiplier = 1.0
            elif avg_price <= 0.55:
                position_multiplier = 0.9
            else:
                position_multiplier = 0.75
            max_entry_price = self._entry_cap_for_enter_now(avg_price, signal_tier)
        elif (
            signal_tier == "single_address_conviction"
            and score >= 84
            and trend_strength >= 76
            and avg_price <= 0.64
            and total_size >= 12000
        ):
            decision = "enter_now"
            if avg_price <= 0.35:
                position_multiplier = 0.75
            elif avg_price <= 0.50:
                position_multiplier = 0.65
            else:
                position_multiplier = 0.50
            max_entry_price = self._entry_cap_for_enter_now(avg_price, signal_tier)
        elif score >= 68 and trend_strength >= 60 and avg_price <= 0.84:
            decision = "observe"
            max_entry_price = self._entry_cap_for_observe(avg_price, signal_tier)

        strong_stop_loss_pct = self._ratio_env("POLYMARKET_STRONG_STOP_LOSS_PCT", 0.10)
        medium_stop_loss_pct = self._ratio_env("POLYMARKET_MEDIUM_STOP_LOSS_PCT", 0.12)
        base_stop_loss_pct = self._ratio_env("POLYMARKET_BASE_STOP_LOSS_PCT", 0.15)

        if score >= 88:
            stop_loss_pct = strong_stop_loss_pct
            take_profit_pct = 0.22
        elif score >= 80:
            stop_loss_pct = medium_stop_loss_pct
            take_profit_pct = 0.20
        else:
            stop_loss_pct = base_stop_loss_pct
            take_profit_pct = 0.18

        stop_loss_price = max(0.01, round(avg_price * (1.0 - stop_loss_pct), 4)) if avg_price else 0.0
        take_profit_price = min(0.99, round(avg_price * (1.0 + take_profit_pct), 4)) if avg_price else 0.0

        if decision == "enter_now":
            entry_guidance = f"Enter now only if market price <= {max_entry_price:.2f} ({signal_tier})"
        elif decision == "observe" and max_entry_price > 0:
            entry_guidance = f"Wait pullback. Re-check if price returns to <= {max_entry_price:.2f} ({signal_tier})"
        else:
            entry_guidance = "Skip current entry; signal is not good enough or price is too stretched"

        risk_parts = [f"stop {stop_loss_price:.2f}", f"take profit {take_profit_price:.2f}"]
        if position_multiplier > 0:
            risk_parts.append(f"size x{position_multiplier:.2f}")
        risk_parts.append(signal_tier)
        if avg_price >= 0.72:
            risk_parts.append("avoid chasing above smart-money cost")
        risk_note = " | ".join(risk_parts)

        return RuleReviewTrendReview(
            decision=decision,
            score=score,
            confidence=confidence,
            entry_guidance=entry_guidance,
            reason=", ".join(reasons) or "rule-based review",
            risk_note=risk_note,
            position_multiplier=position_multiplier,
            max_entry_price=round(max_entry_price, 4),
            stop_loss_price=stop_loss_price,
            take_profit_price=take_profit_price,
            stop_loss_pct=stop_loss_pct,
            take_profit_pct=take_profit_pct,
        )

    def review_open_position(
        self,
        position: Dict[str, Any],
        current_price: float,
        matching_trend: Optional[Any] = None,
        exit_signal: Optional[Dict[str, Any]] = None,
    ) -> RuleReviewPositionReview:
        entry_price = safe_float(position.get("entry_price"))
        stop_loss_price = safe_float(position.get("stop_loss_price"))
        take_profit_price = safe_float(position.get("take_profit_price"))
        trade_decision = position.get("trade_decision") if isinstance(position.get("trade_decision"), dict) else {}
        edge_allocation = trade_decision.get("edge_allocation") if isinstance(trade_decision.get("edge_allocation"), dict) else {}
        adaptive_trade = position.get("adaptive_trade") if isinstance(position.get("adaptive_trade"), dict) else {}
        if not adaptive_trade and isinstance(edge_allocation.get("adaptive_trade"), dict):
            adaptive_trade = edge_allocation.get("adaptive_trade") or {}
        profit_policy = adaptive_trade.get("profit_policy") if isinstance(adaptive_trade.get("profit_policy"), dict) else {}
        loss_policy = adaptive_trade.get("loss_policy") if isinstance(adaptive_trade.get("loss_policy"), dict) else {}
        profit_mode = str(profit_policy.get("mode") or "")
        runner_first = bool(profit_policy.get("runner_first"))
        no_fresh_profit_exit_pct = self._ratio_env("POLYMARKET_NO_FRESH_PROFIT_EXIT_PCT", 0.18)
        no_fresh_loss_exit_pct = self._ratio_env("POLYMARKET_NO_FRESH_LOSS_EXIT_PCT", 0.08)
        if runner_first and bool(profit_policy.get("disable_no_fresh_profit_exit", True)):
            no_fresh_profit_exit_pct = 9.99
        if safe_float(loss_policy.get("no_fresh_loss_exit_pct")) > 0:
            no_fresh_loss_exit_pct = min(no_fresh_loss_exit_pct, safe_float(loss_policy.get("no_fresh_loss_exit_pct")))
        hard_stop_extra_pct = self._ratio_env("POLYMARKET_RECOVERY_HARD_STOP_EXTRA_PCT", 0.12)
        hard_stop_max_pct = self._ratio_env("POLYMARKET_RECOVERY_HARD_STOP_MAX_PCT", 0.45)
        profit_protection_active = self._bool_env("POLYMARKET_PROFIT_PROTECTION_ACTIVE", True)
        if profit_mode == "cash_out":
            profit_protection_active = False
        profit_protect_lock_ratio = self._unit_ratio_env("POLYMARKET_PROFIT_PROTECT_LOCK_RATIO", 1.0)
        if safe_float(profit_policy.get("profit_protect_lock_ratio")) > 0:
            min_lock = 0.10 if runner_first else 0.50
            profit_protect_lock_ratio = max(
                min_lock,
                min(safe_float(profit_policy.get("profit_protect_lock_ratio")), 1.0),
            )
        runner_trailing_gap = self._ratio_env("POLYMARKET_RUNNER_TRAILING_GAP", 0.16)
        if safe_float(profit_policy.get("runner_trailing_gap")) > 0:
            runner_trailing_gap = max(0.03, min(safe_float(profit_policy.get("runner_trailing_gap")), 0.80))
        market_type = str(position.get("insider_market_type") or position.get("market_type") or "").lower()
        topology_payload = (position.get("market_structure") or {}).get("topology") or {}
        if not topology_payload:
            topology_payload = MarketTopologyClassifier.classify(
                market=str(position.get("market_title") or ""),
                slug=str(position.get("market_slug") or ""),
                market_type=market_type,
                entry_price=entry_price,
            ).as_dict()
        risk_class = str(topology_payload.get("risk_class") or "strict")
        topology_name = str(topology_payload.get("topology") or "unknown")
        runner_trailing_gap = self._runner_trailing_gap(risk_class, topology_name, runner_trailing_gap)
        pnl_pct = 0.0
        if entry_price > 0 and current_price >= 0:
            pnl_pct = (current_price - entry_price) / entry_price
        prior_max_price = safe_float(position.get("max_price_seen")) or entry_price
        prior_min_price = safe_float(position.get("min_price_seen")) or entry_price
        max_price_seen = max(prior_max_price, current_price)
        min_price_seen = min(prior_min_price if prior_min_price > 0 else current_price, current_price)
        excursion_updates: Dict[str, Any] = {}
        if entry_price > 0 and current_price >= 0:
            excursion_updates = {
                "max_price_seen": round(max_price_seen, 4),
                "min_price_seen": round(min_price_seen, 4),
                "max_favorable_pnl_pct": round((max_price_seen - entry_price) / entry_price, 4),
                "max_adverse_pnl_pct": round((min_price_seen - entry_price) / entry_price, 4),
                "last_review_price": round(current_price, 4),
                "last_reviewed_at": datetime.now(timezone.utc).isoformat(),
            }

        entered_at = str(position.get("entered_at") or "")
        open_hours = 0.0
        if entered_at:
            try:
                opened_dt = datetime.fromisoformat(entered_at.replace("Z", "+00:00"))
                open_hours = max(
                    0.0,
                    (datetime.now(timezone.utc) - opened_dt).total_seconds() / 3600.0,
                )
            except ValueError:
                open_hours = 0.0

        hard_stop_price = 0.0
        if entry_price > 0 and stop_loss_price > 0:
            soft_stop_pct = max(0.0, (entry_price - stop_loss_price) / entry_price)
            if risk_class == "strict":
                hard_stop_price = stop_loss_price
            else:
                hard_stop_pct = min(hard_stop_max_pct, max(soft_stop_pct + hard_stop_extra_pct, soft_stop_pct * 1.6))
                hard_stop_price = max(0.01, round(entry_price * (1.0 - hard_stop_pct), 4))

        soft_stop_active = stop_loss_price > 0 and current_price >= 0 and current_price <= stop_loss_price
        hard_stop_active = (
            risk_class != "strict"
            and hard_stop_price > 0
            and current_price >= 0
            and current_price <= hard_stop_price
        )
        lifecycle_gate = self.lifecycle_gate.assessment()
        enhanced_soft_stop_active = bool(lifecycle_gate.get("soft_stop_enabled", lifecycle_gate.get("enabled")))

        trend_decision = str(getattr(matching_trend, "decision", "") or "").lower()
        trend_rule_review = str(getattr(matching_trend, "rule_review_decision", "") or "").lower()
        if matching_trend is None:
            signal_state = "missing"
        elif trend_decision == "skip" or trend_rule_review == "skip":
            signal_state = "invalidated"
        elif trend_decision == "observe" or trend_rule_review == "observe":
            signal_state = "weak"
        else:
            signal_state = "confirmed"

        lifecycle = PositionLifecycleController(
            strict_defense_cycles=safe_int(
                loss_policy.get("strict_defense_cycles"),
                self._int_env("POLYMARKET_LIFECYCLE_STRICT_DEFENSE_CYCLES", 1),
            ),
            recovery_defense_cycles=safe_int(
                loss_policy.get("recovery_defense_cycles"),
                self._int_env("POLYMARKET_LIFECYCLE_RECOVERY_DEFENSE_CYCLES", 2),
            ),
            signal_first_defense_cycles=safe_int(
                loss_policy.get("signal_first_defense_cycles"),
                self._int_env("POLYMARKET_LIFECYCLE_SIGNAL_FIRST_DEFENSE_CYCLES", 2),
            ),
            terminal_defense_max_loss_pct=(
                min(
                    self._ratio_env("POLYMARKET_LIFECYCLE_TERMINAL_DEFENSE_MAX_LOSS_PCT", 0.22),
                    safe_float(loss_policy.get("terminal_defense_max_loss_pct"), 0.22),
                )
                if safe_float(loss_policy.get("terminal_defense_max_loss_pct")) > 0
                else self._ratio_env("POLYMARKET_LIFECYCLE_TERMINAL_DEFENSE_MAX_LOSS_PCT", 0.22)
            ),
        )
        decision = lifecycle.decide(
            PositionLifecycleInput(
                entry_price=entry_price,
                current_price=current_price,
                stop_loss_price=stop_loss_price,
                take_profit_price=take_profit_price,
                hard_stop_price=hard_stop_price if risk_class != "strict" else 0.0,
                pnl_pct=pnl_pct,
                topology=topology_name,
                risk_class=risk_class,
                signal_state=signal_state,
                has_exit_signal=exit_signal is not None,
                profit_protection_active=profit_protection_active,
                profit_protected=profit_protection_active
                and str(position.get("lifecycle_state") or "") in {"profit_protected", "runner"},
                runner_peak_price=safe_float(position.get("runner_peak_price")),
                profit_protect_lock_ratio=profit_protect_lock_ratio,
                runner_trailing_gap=runner_trailing_gap,
                soft_stop_grace_count=int(safe_float(position.get("soft_stop_grace_count"))),
                open_hours=open_hours,
                no_fresh_profit_exit_pct=no_fresh_profit_exit_pct,
                no_fresh_loss_exit_pct=no_fresh_loss_exit_pct,
                enhanced_soft_stop_active=enhanced_soft_stop_active,
            )
        )

        action = decision.action
        reasons: List[str] = [decision.reason]
        state_updates: Dict[str, Any] = dict(decision.state_updates)
        state_updates.update(excursion_updates)

        if exit_signal is not None and action == "exit_now":
            address_short = str(exit_signal.get("address_short") or "").strip()
            size = safe_float(exit_signal.get("usdc_size"))
            hours_ago = safe_float(exit_signal.get("hours_ago"))
            detail = "tracked address sell signal"
            if address_short:
                detail += f" ({address_short}"
                if size > 0:
                    detail += f", ${size:,.0f}"
                if hours_ago > 0:
                    detail += f", {hours_ago:.1f}h ago"
                detail += ")"
            reasons = [detail]

        if not soft_stop_active and position.get("soft_stop_grace_count"):
            state_updates.update(PositionLifecycleController.reset_updates())
        elif decision.lifecycle_state and position.get("lifecycle_state") != decision.lifecycle_state:
            state_updates.setdefault("lifecycle_state", decision.lifecycle_state)

        risk_note = (
            f"entry {entry_price:.2f} -> now {current_price:.2f} "
            f"({pnl_pct * 100:+.1f}%)"
        )
        if stop_loss_price > 0 or take_profit_price > 0:
            risk_note += f" | stop {stop_loss_price:.2f} | take profit {take_profit_price:.2f}"
        if hard_stop_price > 0:
            risk_note += f" | hard stop {hard_stop_price:.2f} | {topology_name}/{risk_class}"
        if state_updates.get("profit_protect_lock_ratio"):
            risk_note += (
                f" | protect {safe_float(state_updates.get('profit_protect_lock_ratio')) * 100:.0f}% "
                f"cost, runner trail {runner_trailing_gap * 100:.0f}%"
            )
        elif position.get("lifecycle_state") in {"profit_protected", "runner"}:
            risk_note += f" | runner trail {runner_trailing_gap * 100:.0f}%"
        risk_note += (
            f" | soft-stop defense {'on' if enhanced_soft_stop_active else 'off'}"
            f" ({lifecycle_gate.get('reason', 'unknown')})"
        )
        if adaptive_trade:
            risk_note += (
                f" | adaptive {adaptive_trade.get('quality_tier', 'n/a')}/"
                f"{loss_policy.get('mode', 'normal')}/{profit_policy.get('mode', 'standard')}"
            )
            if runner_first:
                risk_note += " | runner-first"

        return RuleReviewPositionReview(
            action=action,
            reason=", ".join(reasons) or "position monitoring",
            risk_note=risk_note,
            current_price=round(current_price, 4),
            pnl_pct=round(pnl_pct, 4),
            state_updates=state_updates,
        )

    def generate_notification_summary(self, candidates: List[ActionCandidate]) -> str:
        if not candidates:
            return "Rule review report\n\nNo candidate actions in the current window."

        lines = [
            f"Rule review report | {datetime.now(timezone.utc).strftime('%m-%d %H:%M UTC')}",
            "",
            f"Candidates: {len(candidates)} | Follow: {sum(1 for item in candidates if item.decision == 'follow')} | Observe: {sum(1 for item in candidates if item.decision == 'observe')}",
            "",
        ]
        for index, candidate in enumerate(candidates, 1):
            lines.append(
                f"{index}. {short_address(candidate.address)} {candidate.direction} {candidate.market[:40]} {candidate.outcome}"
            )
            lines.append(
                f"   ${candidate.usdc_size:,.0f} @ {candidate.price:.2f} | score {candidate.total_score:.0f} | {candidate.decision}"
            )
            lines.append(f"   {candidate.decision_reason}")
            lines.append(f"   {candidate.position_suggestion} | {candidate.risk_note}")
            lines.append("")
        return "\n".join(lines).strip()

    def generate_full_report(self, candidates: List[ActionCandidate]) -> str:
        lines = [
            "# Rule Review Report",
            "",
            f"Generated at: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}",
            "Role: rule-review layer for the scheduled trend-analysis job",
            f"Candidates: {len(candidates)}",
            "",
        ]
        if not candidates:
            lines.append("- No actions matched the rule-review pre-filter.")
            return "\n".join(lines)

        for candidate in candidates:
            lines.extend(
                [
                    f"## {short_address(candidate.address)} | {candidate.decision}",
                    "",
                    f"- Action: {candidate.direction} {candidate.market} {candidate.outcome}",
                    f"- Size: ${candidate.usdc_size:,.0f} @ {candidate.price:.2f}",
                    f"- Freshness: {candidate.hours_ago:.1f}h",
                    f"- Quality: {candidate.quality_score:.1f}",
                    f"- Score: {candidate.total_score:.1f}",
                    f"- Reason: {candidate.decision_reason}",
                    f"- Suggestion: {candidate.position_suggestion}",
                    f"- Risk note: {candidate.risk_note}",
                    "",
                ]
            )
        return "\n".join(lines)

    def run(self) -> Optional[Dict]:
        print("[rule-review] loading data...")
        if not self.load_data():
            return {"success": False, "error": "Missing core watchlist or recent actions snapshots"}

        candidates = self.filter_and_score()
        report_name = f"rule-review-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}.md"
        report_path = os.path.join(self.data_dir, report_name)
        full_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), report_path)
        with open(full_path, "w", encoding="utf-8") as handle:
            handle.write(self.generate_full_report(candidates))

        notification = self.generate_notification_summary(candidates)
        return {
            "success": True,
            "mode": "rule-review",
            "candidates_count": len(candidates),
            "follow_count": sum(1 for item in candidates if item.decision == "follow"),
            "observe_count": sum(1 for item in candidates if item.decision == "observe"),
            "skip_count": sum(1 for item in candidates if item.decision == "skip"),
            "report_path": report_path,
            "notification": notification,
        }
