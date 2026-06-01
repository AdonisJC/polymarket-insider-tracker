from __future__ import annotations

import glob
import json
import os
from typing import Dict, Iterable, List, Optional, Tuple


def latest_snapshot_path(data_dir: str, pattern: str) -> Optional[str]:
    matches = glob.glob(os.path.join(data_dir, pattern))
    if not matches:
        return None
    matches.sort(key=os.path.getmtime, reverse=True)
    return matches[0]


def load_json(path: str) -> Dict:
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def load_latest_json(data_dir: str, pattern: str) -> Tuple[Optional[Dict], Optional[str]]:
    path = latest_snapshot_path(data_dir, pattern)
    if not path:
        return None, None
    return load_json(path), path


def short_address(address: str, head: int = 10, tail: int = 6) -> str:
    if not address:
        return "n/a"
    if len(address) <= head + tail:
        return address
    return f"{address[:head]}...{address[-tail:]}"


def safe_float(value, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def safe_int(value, default: int = 0) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def load_watchlist_rows(payload: Dict | None) -> List[Dict]:
    if not payload:
        return []
    rows = payload.get("addresses") or payload.get("candidates") or []
    return rows if isinstance(rows, list) else []


def normalize_action(action: Dict, row: Dict | None = None) -> Dict:
    normalized = dict(row or {})
    normalized.update(action or {})

    address = normalized.get("address") or (row or {}).get("address", "")
    side = (normalized.get("direction") or normalized.get("side") or "UNKNOWN").upper()

    normalized["address"] = address
    normalized["address_short"] = normalized.get("address_short") or short_address(address)
    normalized["watch_rank"] = normalized.get("watch_rank") or (row or {}).get("watch_rank", 0)
    normalized["tracking_priority"] = safe_float(
        normalized.get("tracking_priority", (row or {}).get("tracking_priority", 0.0))
    )
    normalized["quality_score"] = safe_float(
        normalized.get("quality_score", (row or {}).get("quality_score", 0.0))
    )
    normalized["primary_theme"] = normalized.get("primary_theme") or (row or {}).get("primary_theme", "General")
    normalized["style_tags"] = normalized.get("style_tags") or (row or {}).get("style_tags", [])
    normalized["side"] = side
    normalized["direction"] = side
    normalized["market"] = normalized.get("market") or normalized.get("title") or "Unknown market"
    normalized["market_slug"] = normalized.get("market_slug") or normalized.get("slug")
    normalized["outcome"] = str(
        normalized.get("outcome")
        or normalized.get("outcome_name")
        or normalized.get("outcomeIndex")
        or normalized.get("asset")
        or "Unknown outcome"
    )
    normalized["price"] = safe_float(normalized.get("price"))
    normalized["usdc_size"] = round(
        safe_float(normalized.get("usdc_size"))
        or (safe_float(normalized.get("usdcSize")) or (safe_float(normalized.get("size")) * safe_float(normalized.get("price")))),
        2,
    )
    normalized["hours_ago"] = safe_float(normalized.get("hours_ago"), 999.0)
    normalized["timestamp"] = safe_int(normalized.get("timestamp"))
    normalized["token_id"] = str(
        normalized.get("token_id")
        or normalized.get("asset")
        or ""
    )
    normalized["condition_id"] = normalized.get("condition_id") or normalized.get("conditionId")
    normalized["transaction_hash"] = normalized.get("transaction_hash") or normalized.get("transactionHash")
    return normalized


def flatten_recent_actions_payload(payload: Dict | None) -> List[Dict]:
    if not payload:
        return []

    rows = payload.get("addresses")
    flattened: List[Dict] = []

    if isinstance(rows, list):
        for row in rows:
            for action in row.get("actions", []):
                flattened.append(normalize_action(action, row))
    else:
        for action in payload.get("actions", []) or []:
            flattened.append(normalize_action(action))

    flattened.sort(
        key=lambda item: (safe_int(item.get("timestamp")), safe_float(item.get("usdc_size"))),
        reverse=True,
    )
    return flattened


def unique_addresses(actions: Iterable[Dict]) -> List[str]:
    seen = set()
    ordered = []
    for action in actions:
        address = action.get("address")
        if address and address not in seen:
            seen.add(address)
            ordered.append(address)
    return ordered
