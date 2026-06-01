from __future__ import annotations

import glob
import json
import os
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Optional

from pipeline_utils import safe_float


class PortfolioRiskGovernor:
    """Portfolio-level risk modulation built from the append-only ledger.

    Signal quality decides whether to trade. Hard budget decides the maximum
    principal at risk. This governor only answers whether the current portfolio
    and market cluster deserve the full budget right now.
    """

    _cache: Dict[str, Any] = {}

    def __init__(
        self,
        *,
        data_dir: str = "data",
        active: bool = True,
        lookback_hours: float = 24.0,
        min_samples: int = 8,
        min_factor: float = 0.55,
        max_factor: float = 1.0,
    ):
        self.data_dir = data_dir
        self.active = bool(active)
        self.lookback_hours = max(1.0, safe_float(lookback_hours, 24.0))
        self.min_samples = max(1, int(min_samples))
        self.min_factor = max(0.10, min(safe_float(min_factor, 0.55), 1.0))
        self.max_factor = max(self.min_factor, min(safe_float(max_factor, 1.0), 1.25))
        self.live_mode = str(os.getenv("POLYMARKET_DRY_RUN", "0")).strip() != "1"
        self.prefer_live = self._env_bool("POLYMARKET_RISK_GOVERNOR_PREFER_LIVE", self.live_mode)
        self.live_min_samples = max(1, self._env_int("POLYMARKET_RISK_GOVERNOR_LIVE_MIN_SAMPLES", 3))
        self.drawdown_active = self._env_bool("POLYMARKET_RISK_GOVERNOR_EQUITY_DRAWDOWN_ACTIVE", True)
        self.drawdown_soft = max(0.0, safe_float(os.getenv("POLYMARKET_RISK_GOVERNOR_DRAWDOWN_SOFT"), 0.10))
        self.drawdown_hard = max(self.drawdown_soft, safe_float(os.getenv("POLYMARKET_RISK_GOVERNOR_DRAWDOWN_HARD"), 0.20))
        self.project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

    @staticmethod
    def _env_bool(name: str, default: bool = False) -> bool:
        value = os.getenv(name)
        if value is None:
            return default
        return value.strip().lower() in {"1", "true", "yes", "on"}

    @staticmethod
    def _env_int(name: str, default: int) -> int:
        try:
            return int(float(os.getenv(name, str(default))))
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _closed_at(position: Dict[str, Any]) -> Optional[datetime]:
        value = str(position.get("closed_at") or "")
        if not value:
            return None
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)
        except ValueError:
            return None

    @staticmethod
    def _pnl_usdc(position: Dict[str, Any]) -> float:
        explicit = position.get("realized_pnl_usdc")
        if explicit is not None:
            return safe_float(explicit)
        return safe_float(position.get("entry_amount")) * safe_float(position.get("realized_pnl_pct"))

    @staticmethod
    def _market_type(position: Dict[str, Any]) -> str:
        structure = position.get("market_structure") if isinstance(position.get("market_structure"), dict) else {}
        return str(
            position.get("insider_market_type")
            or position.get("market_type")
            or structure.get("market_type")
            or "unknown"
        ).lower()

    def _ledger_paths(self) -> List[str]:
        ledger_dir = os.path.join(self.project_root, self.data_dir, "dry-run-ledger")
        return sorted(glob.glob(os.path.join(ledger_dir, "closed-positions-*.jsonl")))

    def _trade_state_path(self) -> str:
        return os.path.join(self.project_root, self.data_dir, "trade-state.json")

    def _equity_drawdown(self) -> Dict[str, Any]:
        if not self.drawdown_active:
            return {
                "active": False,
                "current_equity": 0.0,
                "high_watermark": 0.0,
                "drawdown_pct": 0.0,
                "reason": "equity drawdown modulation disabled",
            }

        current = 0.0
        high = safe_float(os.getenv("POLYMARKET_EQUITY_HIGH_WATERMARK_BOOTSTRAP"))
        try:
            with open(self._trade_state_path(), "r", encoding="utf-8") as handle:
                state = json.load(handle)
            current = safe_float(state.get("last_live_equity_usdc"))
            high = max(
                high,
                safe_float(state.get("live_equity_high_watermark_usdc")),
                safe_float(state.get("equity_high_watermark_usdc")),
            )
        except (FileNotFoundError, json.JSONDecodeError):
            pass

        if current <= 0 or high <= 0:
            return {
                "active": True,
                "current_equity": round(current, 2),
                "high_watermark": round(high, 2),
                "drawdown_pct": 0.0,
                "reason": "equity watermark not established",
            }

        high = max(high, current)
        drawdown = max(0.0, (high - current) / high)
        if drawdown >= self.drawdown_hard:
            regime = "hard_drawdown"
        elif drawdown >= self.drawdown_soft:
            regime = "soft_drawdown"
        else:
            regime = "normal"
        return {
            "active": True,
            "current_equity": round(current, 2),
            "high_watermark": round(high, 2),
            "drawdown_pct": round(drawdown * 100.0, 2),
            "regime": regime,
            "reason": f"equity drawdown {drawdown * 100.0:.1f}%",
        }

    def _load_recent(self) -> List[Dict[str, Any]]:
        paths = self._ledger_paths()
        cutoff = datetime.now(timezone.utc) - timedelta(hours=self.lookback_hours)
        cache_key = "|".join(
            [f"{path}:{os.path.getmtime(path)}" for path in paths if os.path.exists(path)]
            + [f"cutoff:{int(cutoff.timestamp() // 300)}"]
        )
        cached = self._cache.get(cache_key)
        if cached is not None:
            return cached

        all_rows: List[Dict[str, Any]] = []
        for path in paths:
            try:
                with open(path, "r", encoding="utf-8") as handle:
                    for line in handle:
                        if not line.strip():
                            continue
                        try:
                            position = json.loads(line)
                        except json.JSONDecodeError:
                            continue
                        closed_at = self._closed_at(position)
                        if not closed_at or closed_at < cutoff:
                            continue
                        all_rows.append(
                            {
                                "market_type": self._market_type(position),
                                "entry": safe_float(position.get("entry_amount")),
                                "pnl": self._pnl_usdc(position),
                                "closed_at": closed_at,
                                "execution_mode": str(position.get("execution_mode") or ""),
                            }
                        )
            except FileNotFoundError:
                continue

        rows = all_rows
        basis = "all"
        if self.prefer_live:
            live_rows = [row for row in all_rows if str(row.get("execution_mode") or "").startswith("live")]
            if len(live_rows) >= self.live_min_samples:
                rows = live_rows
                basis = "live"

        self._cache.clear()
        self._cache[cache_key] = {"rows": rows, "basis": basis, "all_count": len(all_rows)}
        return self._cache[cache_key]

    def _classify_cluster(self, stats: Dict[str, Any]) -> str:
        count = int(stats.get("count") or 0)
        entry = safe_float(stats.get("entry"))
        if count < max(3, self.live_min_samples) or entry <= 0:
            return "neutral"

        roi = safe_float(stats.get("roi"))
        wins = int(stats.get("wins") or 0)
        losses = int(stats.get("losses") or 0)
        gross_profit = safe_float(stats.get("gross_profit"))
        gross_loss = abs(safe_float(stats.get("gross_loss")))
        profit_factor = gross_profit / gross_loss if gross_loss > 0 else (99.0 if gross_profit > 0 else 0.0)
        win_rate = wins / count if count > 0 else 0.0

        if roi <= -0.08 or (count >= 3 and wins == 0 and losses > 0):
            return "penalty"
        if roi <= -0.03 and profit_factor < 0.90:
            return "penalty"
        if count >= self.min_samples and roi >= 0.04 and profit_factor >= 1.35 and win_rate >= 0.48:
            return "core"
        if count >= max(4, self.live_min_samples) and roi >= 0.08 and profit_factor >= 1.50:
            return "core"
        return "neutral"

    def _drawdown_factor(self, cluster_class: str, drawdown: Dict[str, Any]) -> Dict[str, Any]:
        if not drawdown.get("active") or safe_float(drawdown.get("drawdown_pct")) <= 0:
            return {"factor": 1.0, "reason": "no equity drawdown pressure"}

        drawdown_pct = safe_float(drawdown.get("drawdown_pct")) / 100.0
        if drawdown_pct >= self.drawdown_hard:
            factors = {"core": 0.92, "neutral": 0.72, "penalty": 0.45}
        elif drawdown_pct >= self.drawdown_soft:
            factors = {"core": 1.0, "neutral": 0.85, "penalty": 0.65}
        else:
            factors = {"core": 1.0, "neutral": 1.0, "penalty": 0.85}
        factor = factors.get(cluster_class, 0.85)
        return {
            "factor": round(factor, 4),
            "reason": f"{cluster_class} under {drawdown.get('regime', 'drawdown')}",
        }

    def _stats(self, rows: List[Dict[str, Any]]) -> Dict[str, Any]:
        entry = sum(safe_float(row.get("entry")) for row in rows)
        pnl = sum(safe_float(row.get("pnl")) for row in rows)
        losses = sorted([safe_float(row.get("pnl")) for row in rows if safe_float(row.get("pnl")) < 0.0])
        wins = [safe_float(row.get("pnl")) for row in rows if safe_float(row.get("pnl")) > 0.0]
        gross_loss = abs(sum(losses))
        top3_loss = abs(sum(losses[:3])) if losses else 0.0
        top10_loss = abs(sum(losses[:10])) if losses else 0.0
        return {
            "count": len(rows),
            "entry": round(entry, 2),
            "pnl": round(pnl, 2),
            "roi": pnl / entry if entry > 0 else 0.0,
            "roi_pct": round((pnl / entry) * 100.0, 2) if entry > 0 else 0.0,
            "wins": len(wins),
            "losses": len(losses),
            "gross_profit": round(sum(wins), 2),
            "gross_loss": round(-gross_loss, 2),
            "max_loss": round(losses[0], 2) if losses else 0.0,
            "top3_loss_share": top3_loss / gross_loss if gross_loss > 0 else 0.0,
            "top10_loss_share": top10_loss / gross_loss if gross_loss > 0 else 0.0,
        }

    def _factor_from_stats(self, stats: Dict[str, Any], *, cluster: bool, cluster_class: str = "neutral") -> Dict[str, Any]:
        count = int(stats.get("count") or 0)
        required_samples = self.live_min_samples if self.prefer_live and cluster else self.min_samples
        if count < required_samples or safe_float(stats.get("entry")) <= 0:
            return {
                "factor": 1.0,
                "raw_factor": 1.0,
                "confidence": 0.0,
                "reason": "insufficient recent samples",
            }

        roi = safe_float(stats.get("roi"))
        max_loss = safe_float(stats.get("max_loss"))
        top3_share = safe_float(stats.get("top3_loss_share"))
        top10_share = safe_float(stats.get("top10_loss_share"))
        loss_count = int(stats.get("losses") or 0)
        gross_loss = abs(safe_float(stats.get("gross_loss")))
        raw = 1.0
        reasons: List[str] = []

        if roi < -0.15:
            raw -= 0.35
            reasons.append(f"ROI {roi * 100:.1f}%")
        elif roi < -0.08:
            raw -= 0.25
            reasons.append(f"ROI {roi * 100:.1f}%")
        elif roi < -0.03:
            raw -= 0.15
            reasons.append(f"ROI {roi * 100:.1f}%")
        elif roi < 0:
            raw -= 0.07
            reasons.append(f"ROI {roi * 100:.1f}%")

        if cluster:
            if cluster_class == "penalty":
                raw = min(raw, 0.62)
                reasons.append("penalty market cluster")
            elif cluster_class == "core":
                raw = max(raw, min(self.max_factor, 1.08))
                reasons.append("core market cluster")

        if loss_count >= 10 and top10_share >= 0.65:
            raw -= 0.10 if cluster else 0.07
            reasons.append(f"loss concentration {top10_share * 100:.0f}%")
        elif loss_count >= 10 and top10_share >= 0.55:
            raw -= 0.06 if cluster else 0.04
            reasons.append(f"loss concentration {top10_share * 100:.0f}%")

        if cluster:
            if max_loss <= -550:
                raw -= 0.18
                reasons.append(f"tail loss ${max_loss:,.0f}")
            elif max_loss <= -350:
                raw -= 0.10
                reasons.append(f"tail loss ${max_loss:,.0f}")
            if gross_loss >= 750 and top3_share >= 0.60:
                raw -= 0.08
                reasons.append(f"tail concentration {top3_share * 100:.0f}%")

        confidence = count / (count + required_samples)
        factor = 1.0 + ((raw - 1.0) * confidence)
        factor = max(self.min_factor, min(factor, self.max_factor))
        return {
            "factor": round(factor, 4),
            "raw_factor": round(max(self.min_factor, min(raw, self.max_factor)), 4),
            "confidence": round(confidence, 4),
            "reason": "; ".join(reasons) if reasons else "healthy recent risk profile",
        }

    def score(self, *, market_type: str) -> Dict[str, Any]:
        if not self.active:
            return {
                "active": False,
                "risk_multiplier": 1.0,
                "cluster_factor": 1.0,
                "portfolio_factor": 1.0,
                "reason": "portfolio risk governor disabled",
            }

        mt = str(market_type or "unknown").lower()
        recent = self._load_recent()
        rows = recent.get("rows", []) if isinstance(recent, dict) else recent
        basis = recent.get("basis", "all") if isinstance(recent, dict) else "all"
        portfolio_stats = self._stats(rows)
        cluster_rows = [row for row in rows if str(row.get("market_type") or "unknown").lower() == mt]
        cluster_stats = self._stats(cluster_rows)
        cluster_class = self._classify_cluster(cluster_stats)
        drawdown = self._equity_drawdown()
        portfolio = self._factor_from_stats(portfolio_stats, cluster=False)
        cluster = self._factor_from_stats(cluster_stats, cluster=True, cluster_class=cluster_class)
        drawdown_factor = self._drawdown_factor(cluster_class, drawdown)
        multiplier = (
            safe_float(portfolio.get("factor"), 1.0)
            * safe_float(cluster.get("factor"), 1.0)
            * safe_float(drawdown_factor.get("factor"), 1.0)
        )
        multiplier = max(self.min_factor, min(multiplier, self.max_factor))
        return {
            "active": True,
            "market_type": mt,
            "risk_multiplier": round(multiplier, 4),
            "cluster_factor": safe_float(cluster.get("factor"), 1.0),
            "portfolio_factor": safe_float(portfolio.get("factor"), 1.0),
            "drawdown_factor": safe_float(drawdown_factor.get("factor"), 1.0),
            "cluster_class": cluster_class,
            "cluster": {**cluster_stats, **cluster},
            "portfolio": {**portfolio_stats, **portfolio},
            "equity_drawdown": drawdown,
            "data_basis": basis,
            "all_recent_count": recent.get("all_count", len(rows)) if isinstance(recent, dict) else len(rows),
            "lookback_hours": self.lookback_hours,
            "min_samples": self.min_samples,
            "reason": (
                f"{mt} {cluster_class}: {cluster.get('reason')}; "
                f"portfolio: {portfolio.get('reason')}; "
                f"drawdown: {drawdown_factor.get('reason')}"
            ),
        }
