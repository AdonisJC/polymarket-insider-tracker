from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List


ENTRY_SUBMITTED = "ENTRY_SUBMITTED"
ACTIVE_MANAGED = "ACTIVE_MANAGED"
EXIT_PENDING = "EXIT_PENDING"
CLOSED = "CLOSED"
SETTLED_REDEEMABLE = "SETTLED_REDEEMABLE"
TERMINAL_LOSS = "TERMINAL_LOSS"
ACCOUNT_ADOPTED = "ACCOUNT_ADOPTED"
QUARANTINED = "QUARANTINED"

OPEN_STATES = {ENTRY_SUBMITTED, ACTIVE_MANAGED, EXIT_PENDING, ACCOUNT_ADOPTED, QUARANTINED}
FINAL_STATES = {CLOSED, SETTLED_REDEEMABLE, TERMINAL_LOSS}


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def normalize_state(value: Any, *, default: str = ACTIVE_MANAGED) -> str:
    state = str(value or "").strip().upper()
    if state in OPEN_STATES or state in FINAL_STATES:
        return state
    return default


def state_for_position(position: Dict[str, Any]) -> str:
    if not isinstance(position, dict):
        return ACTIVE_MANAGED
    explicit = str(position.get("position_lifecycle_state") or "").strip()
    if explicit:
        return normalize_state(explicit)
    status = str(position.get("status") or "open").strip().lower()
    if status == "closed":
        return CLOSED
    if status == "residual":
        residual = str(position.get("residual_status") or "").strip().lower()
        if residual == "terminal_loss" or position.get("terminal_zero_value"):
            return TERMINAL_LOSS
        return SETTLED_REDEEMABLE
    if position.get("quarantined"):
        return QUARANTINED
    if str(position.get("signal_source") or "").strip().lower() in {"account_adopted", "account_reconcile"}:
        return ACCOUNT_ADOPTED
    return ACTIVE_MANAGED


def apply_state(
    position: Dict[str, Any],
    state: str,
    *,
    reason: str = "",
    extra: Dict[str, Any] | None = None,
) -> Dict[str, Any]:
    normalized = normalize_state(state)
    now = utc_now_iso()
    position["position_lifecycle_state"] = normalized
    position["position_lifecycle_updated_at"] = now
    if reason:
        position["position_lifecycle_reason"] = reason
    if normalized == QUARANTINED:
        position["quarantined"] = True
    elif normalized in {ACTIVE_MANAGED, ACCOUNT_ADOPTED, CLOSED, SETTLED_REDEEMABLE, TERMINAL_LOSS}:
        position.pop("quarantined", None)
    if extra:
        position.update(extra)
    history = position.setdefault("position_lifecycle_history", [])
    if isinstance(history, list):
        history.append({"at": now, "state": normalized, "reason": reason})
        position["position_lifecycle_history"] = history[-20:]
    return position


def ensure_state_schema(state: Dict[str, Any]) -> None:
    state.setdefault("pending_lifecycle_events", [])
    state.setdefault("quarantined_positions", [])
    state.setdefault("simulation_open_positions", [])
    state.setdefault("live_lifecycle_events", [])
    for position in state.get("open_positions", []) or []:
        if isinstance(position, dict) and str(position.get("execution_mode") or "").lower() == "live":
            lifecycle = state_for_position(position)
            if normalize_state(position.get("position_lifecycle_state"), default="") != lifecycle:
                apply_state(position, lifecycle, reason=position.get("position_lifecycle_reason") or "state schema backfill")
    for position in state.get("closed_positions", []) or []:
        if isinstance(position, dict) and str(position.get("execution_mode") or "").lower().startswith("live"):
            if normalize_state(position.get("position_lifecycle_state"), default="") != CLOSED:
                apply_state(position, CLOSED, reason=position.get("position_lifecycle_reason") or "closed position")
    for position in state.get("live_residual_positions", []) or []:
        if not isinstance(position, dict):
            continue
        lifecycle = TERMINAL_LOSS if str(position.get("residual_status") or "").lower() == "terminal_loss" or position.get("terminal_zero_value") else SETTLED_REDEEMABLE
        if normalize_state(position.get("position_lifecycle_state"), default="") != lifecycle:
            apply_state(position, lifecycle, reason=position.get("residual_reason") or "live residual position")
    state["pending_lifecycle_events"] = [
        item for item in state.get("pending_lifecycle_events", []) or []
        if isinstance(item, dict) and str(item.get("status") or "pending").lower() in {"pending", "unconfirmed"}
    ][-200:]
    state["live_lifecycle_events"] = [
        item for item in state.get("live_lifecycle_events", []) or []
        if isinstance(item, dict)
    ][-500:]
