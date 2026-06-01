from __future__ import annotations

import glob
import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from insider_analyzer import InsiderMoneyAnalyzer
from pipeline_utils import safe_float
from rule_review_analyzer import RuleReviewAnalyzer
from trade_executor import TradeConfig, TradeExecutor


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _bool_env(name: str, default: bool) -> bool:
    raw = str(os.getenv(name, "1" if default else "0")).strip().lower()
    if raw in {"1", "true", "yes", "on"}:
        return True
    if raw in {"0", "false", "no", "off"}:
        return False
    return default


def _int_env(name: str, default: int) -> int:
    try:
        return int(float(os.getenv(name, str(default))))
    except (TypeError, ValueError):
        return default


@dataclass(frozen=True)
class LivePositionSentinelConfig:
    enabled: bool = True
    max_positions_per_run: int = 120
    exit_pending_retry_seconds: int = 180
    execute_source_sell_exits: bool = False
    audit_all_reviews: bool = False

    @classmethod
    def from_env(cls) -> "LivePositionSentinelConfig":
        return cls(
            enabled=_bool_env("POLYMARKET_LIVE_POSITION_SENTINEL_ENABLED", True),
            max_positions_per_run=max(1, _int_env("POLYMARKET_LIVE_POSITION_SENTINEL_MAX_POSITIONS", 120)),
            exit_pending_retry_seconds=max(
                30,
                _int_env("POLYMARKET_LIVE_POSITION_SENTINEL_EXIT_PENDING_RETRY_SECONDS", 180),
            ),
            execute_source_sell_exits=_bool_env("POLYMARKET_LIVE_POSITION_SENTINEL_SOURCE_SELL_EXITS", False),
            audit_all_reviews=_bool_env("POLYMARKET_LIVE_POSITION_SENTINEL_AUDIT_ALL", False),
        )


class LivePositionSentinel:
    """Minute-level execution guard for positions managed in the active mode.

    The insider scanner owns discovery and entries. This sentinel owns current
    position lifecycle checks: price stops, terminal cleanup, quarantine,
    and profit-protection state transitions. It intentionally does not open
    positions, and by default it does not accelerate source-sell exits; the
    source-address sentinel handles directional flips separately.
    """

    CLOSED_STATES = {"CLOSED", "SETTLED_REDEEMABLE", "TERMINAL_LOSS"}

    def __init__(
        self,
        *,
        data_dir: str = "data",
        executor: Optional[TradeExecutor] = None,
        analyzer: Optional[InsiderMoneyAnalyzer] = None,
        reviewer: Optional[RuleReviewAnalyzer] = None,
        config: Optional[LivePositionSentinelConfig] = None,
    ):
        self.data_dir = data_dir
        self.config = config or LivePositionSentinelConfig.from_env()
        self.executor = executor or TradeExecutor(TradeConfig.from_env(data_dir=data_dir))
        project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        self.analyzer = analyzer or InsiderMoneyAnalyzer(project_root=project_root)
        self.reviewer = reviewer or RuleReviewAnalyzer(data_dir=data_dir)

    def _audit_path(self) -> Path:
        root = Path(self.data_dir) / "live-position-sentinel-events"
        root.mkdir(parents=True, exist_ok=True)
        return root / f"live-position-sentinel-{_utc_now().strftime('%Y-%m')}.jsonl"

    def _audit(self, event: Dict[str, Any]) -> None:
        payload = {
            "recorded_at": _utc_now().isoformat(),
            "version": 1,
            **event,
        }
        with self._audit_path().open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(payload, ensure_ascii=False, sort_keys=True) + "\n")

    def _latest_signals(self) -> List[Dict[str, Any]]:
        files = sorted(glob.glob(os.path.join(self.data_dir, "insider-signals-*.json")))
        if not files:
            return []
        try:
            with open(files[-1], "r", encoding="utf-8") as handle:
                payload = json.load(handle)
        except (OSError, json.JSONDecodeError):
            return []
        if isinstance(payload, dict):
            signals = payload.get("signals") or payload.get("items") or []
        elif isinstance(payload, list):
            signals = payload
        else:
            signals = []
        return [row for row in signals if isinstance(row, dict)]

    @classmethod
    def _position_state(cls, position: Dict[str, Any]) -> str:
        return str(position.get("position_lifecycle_state") or position.get("lifecycle_state") or "").upper()

    @classmethod
    def _parse_timestamp(cls, value: Any) -> Optional[datetime]:
        if not value:
            return None
        if isinstance(value, datetime):
            timestamp = value
        else:
            try:
                timestamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            except ValueError:
                return None
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)
        return timestamp.astimezone(timezone.utc)

    def _exit_pending_age_seconds(self, position: Dict[str, Any]) -> Optional[float]:
        pending_timestamp = self._exit_pending_event_timestamp(position)
        timestamp = pending_timestamp or (
            self._parse_timestamp(position.get("position_lifecycle_updated_at"))
            or self._parse_timestamp(position.get("updated_at"))
            or self._parse_timestamp(position.get("opened_at"))
            or self._parse_timestamp(position.get("created_at"))
        )
        if not timestamp:
            return None
        return max(0.0, (_utc_now() - timestamp).total_seconds())

    def _exit_pending_event_timestamp(self, position: Dict[str, Any]) -> Optional[datetime]:
        position_id = str(position.get("position_id") or "")
        token_id = str(position.get("token_id") or "")
        candidates: List[datetime] = []
        for event in self.executor.trade_state.get("pending_lifecycle_events", []) or []:
            if str(event.get("state") or "").upper() != "EXIT_PENDING":
                continue
            if str(event.get("status") or "pending").lower() not in {"pending", "unconfirmed"}:
                continue
            event_position_id = str(event.get("position_id") or "")
            event_token_id = str(event.get("token_id") or "")
            if position_id and event_position_id == position_id:
                timestamp = self._parse_timestamp(event.get("created_at") or event.get("updated_at"))
            elif token_id and event_token_id == token_id:
                timestamp = self._parse_timestamp(event.get("created_at") or event.get("updated_at"))
            else:
                timestamp = None
            if timestamp:
                candidates.append(timestamp)
        if not candidates:
            return None
        return min(candidates)

    def _should_review_position(self, position: Dict[str, Any]) -> bool:
        state = self._position_state(position)
        if state in self.CLOSED_STATES:
            return False
        no_orderbook_retry_after = self._parse_timestamp(position.get("no_orderbook_next_retry_after"))
        if no_orderbook_retry_after and _utc_now() < no_orderbook_retry_after:
            return False
        if state == "EXIT_PENDING":
            age_seconds = self._exit_pending_age_seconds(position)
            return age_seconds is None or age_seconds >= self.config.exit_pending_retry_seconds
        return True

    def _managed_execution_mode(self, position: Dict[str, Any]) -> bool:
        mode = str(position.get("execution_mode") or "").lower()
        if self.executor.config.dry_run:
            return self.executor.persist_dry_run_state and mode == "dry-run"
        return mode == "live"

    def _review_position(self, position, signals):
        snapshot = self.executor.get_position_market_snapshot(position)
        current_price = safe_float(snapshot.get("reference_price"))
        matching_signal = self.analyzer._matching_insider_proxy_for_position(position, signals)
        exit_signal = None
        if self.config.execute_source_sell_exits:
            exit_signal = self.analyzer._tracked_source_sell_exit_signal(position, signals)
        review = self.reviewer.review_open_position(position, current_price, matching_signal, exit_signal)

        account_lifecycle_state = self._position_state(position)
        if account_lifecycle_state == "QUARANTINED" and review.action == "hold":
            review.action = "exit_now"
            review.reason = "quarantined live account position; source unclear, exit-only lifecycle state"
            review.risk_note = f"{review.risk_note} | quarantine exit"
        elif account_lifecycle_state == "EXIT_PENDING" and review.action == "hold":
            review.action = "exit_now"
            review.reason = "stale exit pending; retry live exit confirmation"
            review.risk_note = f"{review.risk_note} | exit pending retry"

        terminal_reason = ""
        if snapshot.get("market_closed") or snapshot.get("market_archived"):
            terminal_reason = "market closed or archived; reconcile live position"
        elif snapshot.get("market_end_passed") and not snapshot.get("market_accepting_orders"):
            terminal_reason = "market end date passed and no longer accepts orders"
        elif snapshot.get("terminal_price"):
            terminal_reason = "terminal market price reached"
        if terminal_reason and review.action == "hold":
            review.action = "exit_now"
            review.reason = terminal_reason
            review.risk_note = f"{review.risk_note} | terminal cleanup"

        return {
            "snapshot": snapshot,
            "review": review,
            "matching_signal": bool(matching_signal),
        }

    @staticmethod
    def _mark_to_market_updates(position: Dict[str, Any], reviewed: Dict[str, Any]) -> Dict[str, Any]:
        """Persist the price observation used by lifecycle decisions."""
        review = reviewed["review"]
        snapshot = reviewed.get("snapshot") or {}
        updates = dict(getattr(review, "state_updates", {}) or {})
        current_price = safe_float(getattr(review, "current_price", 0.0))
        if current_price <= 0:
            return updates

        share_size = safe_float(position.get("share_size"))
        entry_amount = safe_float(position.get("entry_amount"))
        entry_price = safe_float(position.get("entry_price"))
        if share_size > 0:
            market_value = round(share_size * current_price, 2)
        elif entry_price > 0:
            market_value = round(entry_amount * (current_price / entry_price), 2)
        else:
            market_value = round(entry_amount, 2)
        updates.update(
            {
                "current_price": round(current_price, 6),
                "market_value_usdc": market_value,
                "mark_price_source": str(snapshot.get("price_source") or ""),
                "mark_price_quality": str(snapshot.get("price_quality") or ""),
                "mark_price_fallback": bool(snapshot.get("price_fallback")),
            }
        )
        return updates

    def run(self) -> Dict[str, Any]:
        if not self.config.enabled:
            return {"success": True, "enabled": False, "checked": 0, "exits": 0, "failed_exits": 0}

        signals = self._latest_signals()
        positions = [
            position
            for position in self.executor.get_open_positions()
            if self._managed_execution_mode(position)
            and self._should_review_position(position)
        ][: self.config.max_positions_per_run]

        results: List[Dict[str, Any]] = []
        exits = 0
        failed_exits = 0
        updates = 0
        errors = 0
        for position in positions:
            item = {
                "position_id": position.get("position_id"),
                "market": position.get("market_title"),
                "market_slug": position.get("market_slug"),
                "outcome": position.get("outcome"),
                "action": "hold",
                "reason": "",
                "exit_success": False,
                "exit_ref": "",
            }
            try:
                reviewed = self._review_position(position, signals)
                review = reviewed["review"]
                state_updates = self._mark_to_market_updates(position, reviewed)
                item.update(
                    {
                        "action": review.action,
                        "reason": review.reason,
                        "current_price": review.current_price,
                        "pnl_pct": review.pnl_pct,
                        "matching_signal": reviewed.get("matching_signal", False),
                    }
                )
                if review.action == "exit_now":
                    result = self.executor.execute_exit(position, review.reason, review.__dict__)
                    item["exit_success"] = bool(result.get("success"))
                    item["exit_ref"] = str(result.get("tx_hash") or result.get("order_id") or "")
                    item["error"] = str(result.get("error") or "")
                    exits += int(bool(result.get("success")))
                    failed_exits += int(not bool(result.get("success")))
                    self._audit(item)
                elif review.action == "protect_profit":
                    payload = dict(review.__dict__)
                    payload["partial_exit"] = True
                    result = self.executor.execute_exit(position, review.reason, payload)
                    item["exit_success"] = bool(result.get("success"))
                    item["exit_ref"] = str(result.get("tx_hash") or result.get("order_id") or "")
                    item["error"] = str(result.get("error") or "")
                    exits += int(bool(result.get("success")))
                    failed_exits += int(not bool(result.get("success")))
                    self._audit(item)
                elif state_updates:
                    self.executor.update_open_position_state(str(position.get("position_id") or ""), state_updates)
                    updates += 1
                    if self.config.audit_all_reviews:
                        self._audit({**item, "state_updates": state_updates})
                elif self.config.audit_all_reviews:
                    self._audit(item)
            except Exception as exc:
                errors += 1
                item["action"] = "error"
                item["reason"] = str(exc)
            results.append(item)

        return {
            "success": errors == 0,
            "enabled": True,
            "checked": len(positions),
            "signals": len(signals),
            "exits": exits,
            "failed_exits": failed_exits,
            "updates": updates,
            "state_updates": updates,
            "errors": errors,
            "results": results,
        }


def run_live_position_sentinel(data_dir: str = "data") -> Dict[str, Any]:
    return LivePositionSentinel(data_dir=data_dir).run()
