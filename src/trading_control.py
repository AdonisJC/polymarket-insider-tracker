from __future__ import annotations

import json
import os
import tempfile
from datetime import datetime, timezone
from typing import Any, Dict, Tuple


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def control_path(project_root: str, data_dir: str = "data") -> str:
    return os.path.join(project_root, data_dir, "trading-control.json")


def default_control_state() -> Dict[str, Any]:
    return {
        "paused": False,
        "status": "running",
        "reason": "",
        "updated_at": "",
        "updated_by": "system",
        "resume_after_catchup": False,
        "last_pause_result": {},
        "last_resume_result": {},
    }


def load_control_state(project_root: str, data_dir: str = "data") -> Dict[str, Any]:
    state = default_control_state()
    path = control_path(project_root, data_dir)
    try:
        with open(path, "r", encoding="utf-8") as handle:
            payload = json.load(handle)
        if isinstance(payload, dict):
            state.update(payload)
    except FileNotFoundError:
        pass
    except Exception as exc:
        state["paused"] = True
        state["status"] = "paused"
        state["reason"] = f"control state unreadable: {exc}"
    state["status"] = "paused" if state.get("paused") else "running"
    return state


def save_control_state(project_root: str, data_dir: str, updates: Dict[str, Any]) -> Dict[str, Any]:
    path = control_path(project_root, data_dir)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    state = load_control_state(project_root, data_dir)
    state.update(updates)
    state["paused"] = bool(state.get("paused"))
    state["status"] = "paused" if state["paused"] else "running"
    state["updated_at"] = utc_now_iso()
    fd, tmp_path = tempfile.mkstemp(prefix="trading-control.", suffix=".tmp", dir=os.path.dirname(path))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(state, handle, ensure_ascii=False, indent=2, sort_keys=True)
            handle.write("\n")
        os.replace(tmp_path, path)
    finally:
        try:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
        except OSError:
            pass
    return state


def pause_trading(project_root: str, data_dir: str = "data", reason: str = "operator pause", updated_by: str = "dashboard") -> Dict[str, Any]:
    return save_control_state(
        project_root,
        data_dir,
        {
            "paused": True,
            "reason": reason or "operator pause",
            "updated_by": updated_by,
            "resume_after_catchup": False,
        },
    )


def resume_trading(project_root: str, data_dir: str = "data", updated_by: str = "dashboard", result: Dict[str, Any] | None = None) -> Dict[str, Any]:
    return save_control_state(
        project_root,
        data_dir,
        {
            "paused": False,
            "reason": "",
            "updated_by": updated_by,
            "resume_after_catchup": False,
            "last_resume_result": result or {},
        },
    )


def is_trading_paused(project_root: str, data_dir: str = "data") -> Tuple[bool, Dict[str, Any]]:
    state = load_control_state(project_root, data_dir)
    return bool(state.get("paused")), state
