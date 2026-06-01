from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from data_cache import PolymarketDataCache
from pipeline_utils import safe_float, safe_int
from trade_executor import TradeConfig, TradeExecutor


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _parse_dt(value: Any) -> Optional[datetime]:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(timezone.utc)
    except ValueError:
        return None


def _bool_env(name: str, default: bool) -> bool:
    raw = str(os.getenv(name, "1" if default else "0")).strip().lower()
    if raw in {"1", "true", "yes", "on"}:
        return True
    if raw in {"0", "false", "no", "off"}:
        return False
    return default


def _float_env(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def _int_env(name: str, default: int) -> int:
    try:
        return int(float(os.getenv(name, str(default))))
    except (TypeError, ValueError):
        return default


@dataclass(frozen=True)
class SourceSentinelConfig:
    enabled: bool = True
    min_single_usdc: float = 1.0
    min_single_position_pct: float = 0.05
    min_cumulative_usdc: float = 2.0
    min_cumulative_position_pct: float = 0.10
    entry_grace_seconds: int = 0
    action_limit_per_position: int = 500
    max_positions_per_run: int = 100
    profit_buffer_pct: float = 0.08
    terminal_win_price: float = 0.95
    audit_all_holds: bool = False

    @classmethod
    def from_env(cls) -> "SourceSentinelConfig":
        return cls(
            enabled=_bool_env("POLYMARKET_SOURCE_SENTINEL_ENABLED", True),
            min_single_usdc=max(0.0, _float_env("POLYMARKET_SOURCE_SENTINEL_MIN_SINGLE_USDC", 1.0)),
            min_single_position_pct=max(
                0.0,
                _float_env("POLYMARKET_SOURCE_SENTINEL_MIN_SINGLE_POSITION_PCT", 0.05),
            ),
            min_cumulative_usdc=max(
                0.0,
                _float_env("POLYMARKET_SOURCE_SENTINEL_MIN_CUMULATIVE_USDC", 2.0),
            ),
            min_cumulative_position_pct=max(
                0.0,
                _float_env("POLYMARKET_SOURCE_SENTINEL_MIN_CUMULATIVE_POSITION_PCT", 0.10),
            ),
            entry_grace_seconds=max(0, _int_env("POLYMARKET_SOURCE_SENTINEL_ENTRY_GRACE_SECONDS", 0)),
            action_limit_per_position=max(20, _int_env("POLYMARKET_SOURCE_SENTINEL_ACTION_LIMIT", 500)),
            max_positions_per_run=max(1, _int_env("POLYMARKET_SOURCE_SENTINEL_MAX_POSITIONS", 100)),
            profit_buffer_pct=max(0.0, _float_env("POLYMARKET_SOURCE_SENTINEL_PROFIT_BUFFER_PCT", 0.08)),
            terminal_win_price=min(
                0.999,
                max(0.50, _float_env("POLYMARKET_SOURCE_SENTINEL_TERMINAL_WIN_PRICE", 0.95)),
            ),
            audit_all_holds=_bool_env("POLYMARKET_SOURCE_SENTINEL_AUDIT_ALL_HOLDS", False),
        )


class SourceAddressSentinel:
    """Guard managed positions by watching the exact source address after entry.

    The insider signal layer decides what to follow.  This sentinel belongs to
    execution: once a position exists, the original source address exiting
    or flipping the same market is lifecycle evidence and should not wait for
    the slower aggregated insider-signal scan.
    """

    def __init__(
        self,
        *,
        data_dir: str = "data",
        cache: Optional[PolymarketDataCache] = None,
        executor: Optional[TradeExecutor] = None,
        config: Optional[SourceSentinelConfig] = None,
    ):
        self.data_dir = data_dir
        self.cache = cache or PolymarketDataCache.default()
        self.executor = executor or TradeExecutor(TradeConfig.from_env(data_dir=data_dir))
        self.config = config or SourceSentinelConfig.from_env()

    def _audit_path(self) -> Path:
        root = Path(self.data_dir) / "source-sentinel-events"
        root.mkdir(parents=True, exist_ok=True)
        return root / f"source-sentinel-{_utc_now().strftime('%Y-%m')}.jsonl"

    def _audit(self, event: Dict[str, Any]) -> None:
        payload = {
            "recorded_at": _utc_now().isoformat(),
            "version": 1,
            **event,
        }
        with self._audit_path().open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(payload, ensure_ascii=False, sort_keys=True) + "\n")

    @staticmethod
    def _position_state(position: Dict[str, Any]) -> str:
        return str(position.get("position_lifecycle_state") or position.get("lifecycle_state") or "").upper()

    @staticmethod
    def _position_entry_ts(position: Dict[str, Any]) -> int:
        entered = _parse_dt(position.get("entered_at"))
        if not entered:
            return 0
        return int(entered.timestamp())

    @staticmethod
    def _event_key(action: Dict[str, Any]) -> str:
        tx = str(action.get("transactionHash") or action.get("tx_hash") or "")
        return ":".join(
            [
                tx,
                str(action.get("onchainRole") or ""),
                str(action.get("logIndex") or ""),
                str(action.get("asset") or ""),
                str(action.get("side") or ""),
            ]
        )

    @staticmethod
    def _action_summary(action: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "timestamp": action.get("timestamp"),
            "side": action.get("side"),
            "outcome": action.get("outcome"),
            "asset": action.get("asset"),
            "market_slug": action.get("eventSlug") or action.get("slug"),
            "price": safe_float(action.get("price")),
            "usdc_size": safe_float(action.get("usdcSize")),
            "tx_hash": action.get("transactionHash"),
            "role": action.get("onchainRole"),
            "block": action.get("blockNumber"),
            "log_index": action.get("logIndex"),
        }

    def _classify_action(self, position: Dict[str, Any], action: Dict[str, Any]) -> str:
        position_token = str(position.get("token_id") or "").strip()
        position_slug = str(position.get("market_slug") or "").strip()
        position_outcome = str(position.get("outcome") or "").strip().lower()
        action_asset = str(action.get("asset") or "").strip()
        action_slug = str(action.get("eventSlug") or action.get("slug") or "").strip()
        action_outcome = str(action.get("outcome") or "").strip().lower()
        action_side = str(action.get("side") or "").upper()

        if action_side not in {"BUY", "SELL"}:
            return "ignore"

        same_token = position_token and action_asset == position_token
        same_market = position_slug and action_slug == position_slug
        same_outcome = action_outcome and action_outcome == position_outcome

        if action_side == "SELL" and (same_token or (same_market and same_outcome)):
            return "tracked_outcome_sell"
        if action_side == "BUY" and same_market and action_outcome and not same_outcome:
            return "opposite_outcome_buy"
        return "ignore"

    def _price_context(
        self,
        position: Dict[str, Any],
        *,
        relation: str,
        trigger_event: Dict[str, Any],
    ) -> Dict[str, Any]:
        entry_price = safe_float(position.get("entry_price"))
        current_price = safe_float(position.get("current_price"))
        price_source = "position_state"
        price_error = ""

        if current_price <= 0:
            try:
                snapshot = self.executor.get_position_market_snapshot(position, prefer_cache=True)
                current_price = safe_float(snapshot.get("reference_price"))
                price_source = str(snapshot.get("price_source") or "position_snapshot_cache")
                price_error = str(snapshot.get("price_error") or "")
            except Exception as exc:
                price_error = str(exc)

        if current_price <= 0:
            event_price = safe_float(trigger_event.get("price"))
            if relation == "tracked_outcome_sell":
                current_price = event_price
            elif relation == "opposite_outcome_buy" and 0 < event_price < 1:
                current_price = 1.0 - event_price
            if current_price > 0:
                price_source = "source_event_estimate"

        pnl_pct = None
        if entry_price > 0 and current_price > 0:
            pnl_pct = (current_price - entry_price) / entry_price

        return {
            "entry_price": round(entry_price, 6),
            "current_price": round(current_price, 6),
            "pnl_pct": round(pnl_pct, 6) if pnl_pct is not None else None,
            "price_source": price_source,
            "price_error": price_error,
        }

    def _decision_from_trigger(
        self,
        *,
        position: Dict[str, Any],
        relation: str,
        reason: str,
        single_threshold: float,
        cumulative_threshold: float,
        cumulative_usdc: float,
        trigger_event: Dict[str, Any],
        events: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        lifecycle_state = self._position_state(position)
        if relation == "tracked_outcome_sell" and lifecycle_state not in {"ACCOUNT_ADOPTED", "QUARANTINED"}:
            return {
                "action": "hold",
                "audit": True,
                "reason": "source address sold tracked outcome; recorded as evidence, not a standalone exit for managed multi-signal positions",
                "relation": relation,
                "single_threshold_usdc": round(single_threshold, 4),
                "cumulative_threshold_usdc": round(cumulative_threshold, 4),
                "cumulative_usdc": round(cumulative_usdc, 4),
                "trigger_event": trigger_event,
                "events": events[:20],
                "lifecycle_state": lifecycle_state,
            }

        price_context = self._price_context(position, relation=relation, trigger_event=trigger_event)
        current_price = safe_float(price_context.get("current_price"))
        pnl_pct_raw = price_context.get("pnl_pct")
        pnl_pct = safe_float(pnl_pct_raw) if pnl_pct_raw is not None else None

        base = {
            "relation": relation,
            "single_threshold_usdc": round(single_threshold, 4),
            "cumulative_threshold_usdc": round(cumulative_threshold, 4),
            "cumulative_usdc": round(cumulative_usdc, 4),
            "trigger_event": trigger_event,
            "events": events[:20],
            "price_context": price_context,
            "profit_buffer_pct": round(self.config.profit_buffer_pct, 4),
            "terminal_win_price": round(self.config.terminal_win_price, 4),
        }

        if current_price <= 0 or pnl_pct is None:
            return {
                **base,
                "action": "hold",
                "audit": True,
                "reason": "source exit observed but position price is unavailable; lifecycle remains in control",
            }

        if current_price >= self.config.terminal_win_price:
            return {
                **base,
                "action": "hold",
                "audit": True,
                "reason": "source exit observed but position is near terminal win; profit lifecycle remains in control",
            }

        if pnl_pct >= self.config.profit_buffer_pct:
            return {
                **base,
                "action": "hold",
                "audit": True,
                "reason": "source exit observed but position is already meaningfully profitable; profit lifecycle remains in control",
            }

        return {
            **base,
            "action": "exit_now",
            "reason": reason,
        }

    def _decision_for_position(self, position: Dict[str, Any]) -> Dict[str, Any]:
        source_address = str(position.get("source_address") or "").lower().strip()
        entry_ts = self._position_entry_ts(position)
        if not source_address or not entry_ts:
            return {"action": "hold", "reason": "missing source address or entry timestamp", "events": []}

        start_ts = max(0, entry_ts + self.config.entry_grace_seconds)
        actions = self.cache.get_onchain_actions(
            start_ts=start_ts,
            address=source_address,
            limit=self.config.action_limit_per_position,
            require_market_map=True,
        )

        relevant: List[Dict[str, Any]] = []
        for action in actions:
            if safe_int(action.get("timestamp")) < start_ts:
                continue
            relation = self._classify_action(position, action)
            if relation == "ignore":
                continue
            item = self._action_summary(action)
            item["relation"] = relation
            item["event_key"] = self._event_key(action)
            relevant.append(item)

        entry_amount = safe_float(position.get("entry_amount"))
        single_threshold = max(self.config.min_single_usdc, entry_amount * self.config.min_single_position_pct)
        cumulative_threshold = max(
            self.config.min_cumulative_usdc,
            entry_amount * self.config.min_cumulative_position_pct,
        )
        sell_events = [row for row in relevant if row["relation"] == "tracked_outcome_sell"]
        flip_events = [row for row in relevant if row["relation"] == "opposite_outcome_buy"]

        for relation, rows, reason in (
            ("tracked_outcome_sell", sell_events, "source address sold tracked outcome"),
            ("opposite_outcome_buy", flip_events, "source address flipped to opposite outcome"),
        ):
            single = next((row for row in rows if safe_float(row.get("usdc_size")) >= single_threshold), None)
            total = sum(safe_float(row.get("usdc_size")) for row in rows)
            if single or total >= cumulative_threshold:
                return self._decision_from_trigger(
                    position=position,
                    relation=relation,
                    reason=reason,
                    single_threshold=single_threshold,
                    cumulative_threshold=cumulative_threshold,
                    cumulative_usdc=total,
                    trigger_event=single or (rows[0] if rows else {}),
                    events=rows,
                )

        return {
            "action": "hold",
            "reason": "no material source-address exit or flip after entry",
            "single_threshold_usdc": round(single_threshold, 4),
            "cumulative_threshold_usdc": round(cumulative_threshold, 4),
            "events": relevant[:20],
        }

    def _managed_execution_mode(self, position: Dict[str, Any]) -> bool:
        mode = str(position.get("execution_mode") or "").lower()
        if self.executor.config.dry_run:
            return self.executor.persist_dry_run_state and mode == "dry-run"
        return mode == "live"

    def run(self) -> Dict[str, Any]:
        if not self.config.enabled:
            return {"success": True, "enabled": False, "checked": 0, "exits": 0}

        positions = [
            position
            for position in self.executor.get_open_positions()
            if self._managed_execution_mode(position)
            and self._position_state(position) not in {"EXIT_PENDING", "CLOSED", "SETTLED_REDEEMABLE", "TERMINAL_LOSS"}
        ][: self.config.max_positions_per_run]

        results: List[Dict[str, Any]] = []
        exits = 0
        failed_exits = 0
        for position in positions:
            decision = self._decision_for_position(position)
            item = {
                "position_id": position.get("position_id"),
                "market_slug": position.get("market_slug"),
                "market": position.get("market_title"),
                "outcome": position.get("outcome"),
                "source_address": position.get("source_address"),
                "decision": decision.get("action"),
                "reason": decision.get("reason"),
                "cumulative_usdc": decision.get("cumulative_usdc", 0.0),
                "price_context": decision.get("price_context") or {},
                "events": decision.get("events", []),
            }
            if decision.get("action") == "exit_now":
                review = {
                    "source_sentinel": True,
                    "force_exit": False,
                    "decision": decision,
                }
                result = self.executor.execute_exit(position, str(decision.get("reason") or "source address exit"), review)
                item["exit_success"] = bool(result.get("success"))
                item["exit_ref"] = str(result.get("tx_hash") or result.get("order_id") or "")
                item["error"] = str(result.get("error") or "")
                exits += int(bool(result.get("success")))
                failed_exits += int(not bool(result.get("success")))
                self._audit({**item, "trigger": decision.get("trigger_event") or {}})
            elif (self.config.audit_all_holds or decision.get("audit")) and decision.get("events"):
                self._audit(item)
            results.append(item)

        return {
            "success": True,
            "enabled": True,
            "checked": len(positions),
            "exits": exits,
            "failed_exits": failed_exits,
            "results": results,
        }


def run_source_address_sentinel(data_dir: str = "data", cache: Optional[PolymarketDataCache] = None) -> Dict[str, Any]:
    return SourceAddressSentinel(data_dir=data_dir, cache=cache).run()
