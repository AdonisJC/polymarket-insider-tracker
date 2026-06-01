from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict


@dataclass(frozen=True)
class PositionLifecycleInput:
    entry_price: float
    current_price: float
    stop_loss_price: float
    take_profit_price: float
    hard_stop_price: float
    pnl_pct: float
    topology: str
    risk_class: str
    signal_state: str
    has_exit_signal: bool = False
    profit_protection_active: bool = True
    profit_protected: bool = False
    runner_peak_price: float = 0.0
    profit_protect_lock_ratio: float = 1.0
    runner_trailing_gap: float = 0.16
    soft_stop_grace_count: int = 0
    open_hours: float = 0.0
    no_fresh_profit_exit_pct: float = 0.18
    no_fresh_loss_exit_pct: float = 0.08
    enhanced_soft_stop_active: bool = True


@dataclass
class PositionLifecycleDecision:
    action: str = "hold"
    lifecycle_state: str = "confirmed"
    reason: str = "position monitoring"
    state_updates: Dict[str, Any] = field(default_factory=dict)


class PositionLifecycleController:
    """Single state machine for position exits.

    It keeps the trading thesis explicit: price alone can trigger hard risk,
    while soft stop decisions depend on whether the original signal still holds.
    """

    def __init__(
        self,
        *,
        strict_defense_cycles: int = 1,
        recovery_defense_cycles: int = 2,
        signal_first_defense_cycles: int = 2,
        terminal_defense_max_loss_pct: float = 0.22,
        stale_timeout_hours: float = 24.0,
    ):
        self.strict_defense_cycles = max(0, int(strict_defense_cycles))
        self.recovery_defense_cycles = max(0, int(recovery_defense_cycles))
        self.signal_first_defense_cycles = max(0, int(signal_first_defense_cycles))
        self.terminal_defense_max_loss_pct = max(0.0, min(float(terminal_defense_max_loss_pct), 0.95))
        self.stale_timeout_hours = max(0.0, float(stale_timeout_hours))

    def _defense_cycles(self, data: PositionLifecycleInput) -> int:
        if data.risk_class == "recovery":
            return self.recovery_defense_cycles
        if data.risk_class == "signal_first":
            return self.signal_first_defense_cycles
        return self.strict_defense_cycles

    @staticmethod
    def _soft_stop_active(data: PositionLifecycleInput) -> bool:
        return data.stop_loss_price > 0 and data.current_price >= 0 and data.current_price <= data.stop_loss_price

    @staticmethod
    def _hard_stop_active(data: PositionLifecycleInput) -> bool:
        return data.hard_stop_price > 0 and data.current_price >= 0 and data.current_price <= data.hard_stop_price

    @staticmethod
    def _defense_updates(data: PositionLifecycleInput) -> Dict[str, Any]:
        return {
            "lifecycle_state": "defense",
            "soft_stop_grace_count": data.soft_stop_grace_count + 1,
            "soft_stop_breached_at": datetime.now(timezone.utc).isoformat(),
            "soft_stop_reference_price": round(data.current_price, 4),
        }

    @staticmethod
    def reset_updates() -> Dict[str, Any]:
        return {
            "lifecycle_state": "confirmed",
            "soft_stop_grace_count": 0,
            "soft_stop_breached_at": "",
            "soft_stop_reference_price": 0.0,
        }

    def decide(self, data: PositionLifecycleInput) -> PositionLifecycleDecision:
        if data.has_exit_signal:
            return PositionLifecycleDecision("exit_now", "invalidated", "tracked address sell signal")

        if self._hard_stop_active(data):
            return PositionLifecycleDecision("exit_now", "terminal_risk", "system hard stop hit")

        if data.profit_protected:
            peak_price = max(data.runner_peak_price, data.current_price)
            trailing_gap = max(0.03, min(data.runner_trailing_gap, 0.80))
            trailing_floor = max(data.entry_price, data.take_profit_price, peak_price * (1.0 - trailing_gap))
            updates: Dict[str, Any] = {}
            if peak_price > data.runner_peak_price:
                updates["runner_peak_price"] = round(peak_price, 4)
            if data.current_price <= trailing_floor:
                updates["runner_exit_floor"] = round(trailing_floor, 4)
                return PositionLifecycleDecision(
                    "exit_now",
                    "runner",
                    "runner trailing profit protection hit",
                    updates,
                )
            if data.signal_state == "invalidated":
                return PositionLifecycleDecision(
                    "exit_now",
                    "runner",
                    "runner signal invalidated after profit protection",
                    updates,
                )
            if updates:
                return PositionLifecycleDecision("hold", "runner", "runner peak updated", updates)
            return PositionLifecycleDecision("hold", "runner", "profit-protected runner still supported")

        if data.take_profit_price > 0 and data.current_price >= data.take_profit_price:
            if not data.profit_protection_active:
                return PositionLifecycleDecision("exit_now", "profit_protect", "system price take profit hit")
            return PositionLifecycleDecision(
                "protect_profit",
                "profit_protected",
                "system profit protection trigger",
                {
                    "lifecycle_state": "profit_protected",
                    "profit_protected_at": datetime.now(timezone.utc).isoformat(),
                    "profit_protect_price": round(data.current_price, 4),
                    "runner_peak_price": round(data.current_price, 4),
                    "profit_protect_lock_ratio": max(0.0, min(data.profit_protect_lock_ratio, 1.0)),
                },
            )

        soft_stop_active = self._soft_stop_active(data)
        if soft_stop_active and not data.enhanced_soft_stop_active:
            return PositionLifecycleDecision("exit_now", "invalidated", "system price stop loss hit")

        signal_invalid = data.signal_state == "invalidated"
        signal_confirmed = data.signal_state == "confirmed"
        signal_weak = data.signal_state == "weak"

        if soft_stop_active:
            if signal_invalid or data.signal_state == "missing":
                return PositionLifecycleDecision("exit_now", "invalidated", "soft stop hit and signal no longer confirms")

            if data.risk_class == "strict" and data.pnl_pct <= -self.terminal_defense_max_loss_pct:
                return PositionLifecycleDecision(
                    "exit_now",
                    "terminal_risk",
                    f"system soft stop hit in strict topology ({data.topology})",
                )

            allowed_cycles = self._defense_cycles(data)
            if (signal_confirmed or signal_weak) and data.soft_stop_grace_count < allowed_cycles:
                signal_note = "signal still valid" if signal_confirmed else "signal not invalidated"
                return PositionLifecycleDecision(
                    "hold",
                    "defense",
                    f"soft stop hit; {signal_note}, defense window",
                    self._defense_updates(data),
                )

            return PositionLifecycleDecision("exit_now", "invalidated", "soft stop defense window expired")

        if data.signal_state == "missing":
            if self.stale_timeout_hours > 0 and data.open_hours >= self.stale_timeout_hours:
                return PositionLifecycleDecision(
                    "exit_now",
                    "stale_timeout",
                    f"no fresh trend signal for {self.stale_timeout_hours:.0f}h",
                )
            if data.pnl_pct >= data.no_fresh_profit_exit_pct:
                return PositionLifecycleDecision("exit_now", "profit_protect", "profit available without fresh confirmation")
            if data.pnl_pct <= -data.no_fresh_loss_exit_pct:
                return PositionLifecycleDecision("exit_now", "invalidated", "losing position without fresh confirmation")
            return PositionLifecycleDecision("hold", "defense", "no fresh trend signal, keep monitoring")

        if signal_invalid:
            return PositionLifecycleDecision("exit_now", "invalidated", "current trend review no longer supports the position")

        if data.signal_state == "weak":
            return PositionLifecycleDecision("hold", "defense", "trend weakened, hold and monitor closely")

        if data.open_hours >= 240 and data.pnl_pct >= 0.05:
            return PositionLifecycleDecision("exit_now", "profit_protect", "stale profitable position")

        return PositionLifecycleDecision("hold", "confirmed", "trend still supported")
