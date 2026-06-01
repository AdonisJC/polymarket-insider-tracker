"""Market-level capital allocator for SchemeD/V16 intents.

The allocator does not decide whether a signal is valid insider alpha. V16
keeps the entry decision and PPI keeps its local sizing overlay. This layer only
redistributes post-PPI ticket size toward market buckets that have demonstrated
positive funds-weighted ROI in the live ledger.
"""

from __future__ import annotations

import json
import math
import os
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional


MARKET_UNIVERSE = ("ATP", "MLB", "NBA", "LoL", "CS2", "Dota2", "WTA", "VAL", "NHL", "Other")
BASE_TICKET_USDC = 5.0
MIN_EVIDENCE_N = 5
PRIOR_VARIANCE = 1.0
GAMMA_EQUITY_ANCHOR_USDC = 240.0
GAMMA_MIN = 0.5
GAMMA_MAX = 3.0


@dataclass(frozen=True)
class MarketAllocation:
    market_key: str
    score: float
    gamma: float
    allocation_usdc: float
    multiplier: float
    history_n: int
    roi: Optional[float]
    reason: str


def _normal_cdf(value: float) -> float:
    return 0.5 * (1.0 + math.erf(value / math.sqrt(2.0)))


def _as_float(value, default: float = 0.0) -> float:
    try:
        if value is None or value == "":
            return default
        return float(value)
    except Exception:
        return default


def classify_market(market_slug: str = "", market_title: str = "") -> str:
    slug = (market_slug or "").lower()
    text = f"{market_title or ''} {slug}".lower()

    if (
        "wta" in text
        or "women" in text
        or "womens" in text
        or any(
            marker in text
            for marker in (
                "daria ",
                "coco gauff",
                "svitolina",
                "samsonova",
                "kasatkina",
                "strasbourg",
                "charaeva",
                "korpatsch",
                "anhelina",
                "kalinina",
                "emma navarro",
                "shuai zhang",
            )
        )
    ):
        return "WTA"
    if (
        "atp" in text
        or "roland garros" in text
        or "challenger" in text
        or "geneva open" in text
        or any(
            marker in text
            for marker in (
                "jesper de jong",
                "federico cina",
                "rinderknech",
                "bublik",
                "learner tien",
                "michelsen",
            )
        )
    ):
        return "ATP"
    if "counter-strike" in text or "cs2" in text or slug.startswith("cs2-"):
        return "CS2"
    if "dota" in text or slug.startswith("dota-"):
        return "Dota2"
    if "lol:" in text or "league of legends" in text or slug.startswith("lol-"):
        return "LoL"
    if "valorant" in text or slug.startswith("val-"):
        return "VAL"
    if "mlb" in text or any(
        marker in text
        for marker in (
            "phillies",
            "pirates",
            "marlins",
            "rays",
            "cubs",
            "braves",
            "cardinals",
            "athletics",
            "astros",
            "rangers",
            "blue jays",
            "orioles",
            "angels",
            "reds",
            "yankees",
            "dodgers",
            "mets",
            "padres",
            "giants",
            "red sox",
            "brewers",
            "guardians",
            "royals",
            "twins",
            "rockies",
        )
    ):
        return "MLB"
    if "nba" in text or any(
        marker in text
        for marker in (
            "spurs",
            "thunder",
            "celtics",
            "knicks",
            "pacers",
            "lakers",
            "warriors",
            "nuggets",
        )
    ):
        return "NBA"
    if (
        "nhl" in text
        or "stanley cup" in text
        or "canadiens" in text
        or "hurricanes" in text
        or "avalanche" in text
    ):
        return "NHL"
    return "Other"


class MarketAllocator:
    def __init__(self, trade_state_paths: Iterable[str], execution_mode: str = "live"):
        self.trade_state_paths = list(trade_state_paths)
        self.execution_mode = execution_mode
        self.history: Dict[str, List[tuple[float, float, float]]] = {key: [] for key in MARKET_UNIVERSE}
        self.loaded = False
        self.load_error = ""
        self._load()

    @staticmethod
    def concentration(equity_usdc: float) -> float:
        equity = max(float(equity_usdc or 0.0), 1.0)
        gamma = GAMMA_EQUITY_ANCHOR_USDC / equity
        return max(GAMMA_MIN, min(GAMMA_MAX, gamma))

    @staticmethod
    def _entry_amount(row: Dict) -> float:
        for key in ("entry_amount", "amount_usdc", "entry_amount_usdc", "initial_cap_usdc"):
            value = _as_float(row.get(key), 0.0)
            if value > 0:
                return value
        entry_price = _as_float(row.get("entry_price"), 0.0)
        shares = _as_float(row.get("share_size") or row.get("closed_share_size"), 0.0)
        if entry_price > 0 and shares > 0:
            return entry_price * shares
        return 0.0

    def _pnl(self, row: Dict) -> Optional[float]:
        if row.get("realized_pnl_usdc") is not None:
            return _as_float(row.get("realized_pnl_usdc"), 0.0)
        amount = self._entry_amount(row)
        entry = _as_float(row.get("entry_price"), 0.0)
        exit_price = _as_float(row.get("exit_price", row.get("current_price")), 0.0)
        if amount > 0 and entry > 0 and exit_price > 0:
            return amount * (exit_price / entry - 1.0)
        return None

    def _load(self) -> None:
        for path in self.trade_state_paths:
            if not os.path.exists(path):
                continue
            try:
                with open(path, encoding="utf-8") as f:
                    state = json.load(f)
                rows = state.get("closed_positions") or []
                selected = [row for row in rows if (row.get("execution_mode") or "") == self.execution_mode]
                if len(selected) < MIN_EVIDENCE_N:
                    selected = rows
                for row in selected:
                    amount = self._entry_amount(row)
                    pnl = self._pnl(row)
                    if amount <= 0 or pnl is None:
                        continue
                    key = classify_market(row.get("market_slug", ""), row.get("market_title", ""))
                    self.history.setdefault(key, []).append((amount, pnl, pnl / amount))
                self.loaded = True
                return
            except Exception as exc:
                self.load_error = str(exc)
        self.loaded = False

    def evidence_score(self, market_key: str) -> tuple[float, int, Optional[float]]:
        rows = self.history.get(market_key, [])
        n = len(rows)
        if n <= 0:
            return 0.5, 0, None
        invested = sum(row[0] for row in rows)
        pnl = sum(row[1] for row in rows)
        roi = pnl / invested if invested > 0 else 0.0
        returns = [row[2] for row in rows]
        scatter = sum((ret - roi) ** 2 for ret in returns)
        posterior_var = (PRIOR_VARIANCE + scatter) / (n + 1.0)
        posterior_sigma = math.sqrt(posterior_var / n)
        score = _normal_cdf(roi / max(posterior_sigma, 1e-9)) * min(1.0, n / float(MIN_EVIDENCE_N))
        return max(0.0, min(1.0, score)), n, roi

    def allocate(self, equity_usdc: float) -> Dict[str, float]:
        gamma = self.concentration(equity_usdc)
        scores = {key: self.evidence_score(key)[0] for key in MARKET_UNIVERSE}
        max_logit = max(gamma * score for score in scores.values())
        exp_scores = {key: math.exp(gamma * score - max_logit) for key, score in scores.items()}
        denom = sum(exp_scores.values()) or 1.0
        equity = max(float(equity_usdc or 0.0), 0.0)
        return {key: equity * exp_scores[key] / denom for key in MARKET_UNIVERSE}

    def allocation_for(self, market_slug: str, market_title: str, equity_usdc: float) -> MarketAllocation:
        key = classify_market(market_slug, market_title)
        score, n, roi = self.evidence_score(key)
        gamma = self.concentration(equity_usdc)
        allocation = self.allocate(equity_usdc).get(key, 0.0)
        multiplier = allocation / BASE_TICKET_USDC if BASE_TICKET_USDC > 0 else 1.0
        return MarketAllocation(
            market_key=key,
            score=score,
            gamma=gamma,
            allocation_usdc=allocation,
            multiplier=multiplier,
            history_n=n,
            roi=roi,
            reason=(
                f"market_softmax:{key}:score={score:.4f}:n={n}:"
                f"roi={roi:.4f}:gamma={gamma:.4f}:alloc={allocation:.2f}:mult={multiplier:.4f}"
                if roi is not None
                else f"market_softmax:{key}:score={score:.4f}:n=0:gamma={gamma:.4f}:alloc={allocation:.2f}:mult={multiplier:.4f}"
            ),
        )

