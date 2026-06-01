from __future__ import annotations

import json
import os
from typing import Any, Dict, Iterable, List


def _float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def is_dry_run_position(position: Dict[str, Any]) -> bool:
    return str(position.get("execution_mode") or "").strip().lower().startswith("dry-run")


def _closed_key(position: Dict[str, Any]) -> str:
    position_id = str(position.get("position_id") or "").strip()
    if position_id:
        return f"position:{position_id}"
    return ":".join(
        [
            "anonymous",
            str(position.get("token_id") or ""),
            str(position.get("closed_at") or ""),
            str(position.get("entry_amount") or ""),
        ]
    )


def _realized_pnl(position: Dict[str, Any]) -> float:
    raw = position.get("realized_pnl_usdc")
    if raw is not None:
        return round(_float(raw), 2)
    entry_amount = _float(position.get("entry_amount"))
    pct = position.get("realized_pnl_pct")
    if pct is not None and entry_amount > 0:
        return round(entry_amount * _float(pct), 2)
    entry_price = _float(position.get("entry_price"))
    exit_price = position.get("exit_price")
    share_size = _float(position.get("share_size"))
    if entry_price > 0 and exit_price is not None and share_size > 0:
        return round((_float(exit_price) - entry_price) * share_size, 2)
    return 0.0


def load_dry_run_closed_records(ledger_dir: str) -> List[Dict[str, Any]]:
    records: Dict[str, Dict[str, Any]] = {}
    if not os.path.isdir(ledger_dir):
        return []
    for name in sorted(os.listdir(ledger_dir)):
        if not (name.startswith("closed-positions-") and name.endswith(".jsonl")):
            continue
        try:
            with open(os.path.join(ledger_dir, name), "r", encoding="utf-8") as handle:
                for line in handle:
                    try:
                        position = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if isinstance(position, dict) and is_dry_run_position(position):
                        records[_closed_key(position)] = position
        except FileNotFoundError:
            continue
    return list(records.values())


def dry_run_account_truth(
    state: Dict[str, Any],
    ledger_dir: str,
    initial_balance_usdc: float,
    closed_records: List[Dict[str, Any]] | None = None,
    marked_open_positions: Iterable[Dict[str, Any]] | None = None,
) -> Dict[str, Any]:
    """Return one deterministic accounting view for the persisted simulator."""
    source_open_positions = (
        marked_open_positions
        if marked_open_positions is not None
        else (
            state.get("simulation_open_positions", []) or []
            if "simulation_open_positions" in state
            else state.get("open_positions", []) or []
        )
    )
    open_positions: Iterable[Dict[str, Any]] = (
        position
        for position in source_open_positions
        if isinstance(position, dict)
        and str(position.get("status") or "open").lower() == "open"
        and is_dry_run_position(position)
    )
    closed_positions = (
        [position for position in closed_records if is_dry_run_position(position)]
        if closed_records is not None
        else load_dry_run_closed_records(ledger_dir)
    )
    realized_pnl = sum(_realized_pnl(position) for position in closed_positions)
    deployed_cost = 0.0
    market_value = 0.0
    estimated_count = 0
    open_count = 0
    for position in open_positions:
        open_count += 1
        entry_amount = _float(position.get("entry_amount"))
        deployed_cost += entry_amount
        raw_market_value = position.get("market_value_usdc")
        if raw_market_value is None:
            market_value += entry_amount
            estimated_count += 1
        else:
            market_value += _float(raw_market_value)
    cash_balance = initial_balance_usdc + realized_pnl - deployed_cost
    total_equity = cash_balance + market_value
    return {
        "source": "persisted_dry_run_ledger_plus_simulation_open_positions",
        "starting_balance_usdc": round(initial_balance_usdc, 2),
        "cash_balance_usdc": round(cash_balance, 2),
        "deployed_cost_usdc": round(deployed_cost, 2),
        "market_value_usdc": round(market_value, 2),
        "total_equity_usdc": round(total_equity, 2),
        "total_pnl_usdc": round(total_equity - initial_balance_usdc, 2),
        "total_return_pct": round(
            ((total_equity - initial_balance_usdc) / initial_balance_usdc) * 100.0,
            2,
        )
        if initial_balance_usdc
        else 0.0,
        "realized_pnl_usdc": round(realized_pnl, 2),
        "open_count": open_count,
        "closed_count": len(closed_positions),
        "estimated_position_count": estimated_count,
    }
