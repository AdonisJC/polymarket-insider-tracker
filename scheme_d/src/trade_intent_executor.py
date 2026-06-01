#!/usr/bin/env python3
"""
trade_intent_executor.py — SchemeD+PPI 入场意图执行桥

职责：
  trade_intent(READY/RETRY) → TradeExecutor.execute_trade(signal)

设计原则：
  - 不重新筛选内幕钱；筛选只在 trade_decision.py 完成
  - 不另建账本；复用现有 TradeExecutor / trade-state / ledger / sentinel
  - 幂等、可审计、可重试；先抢占 lease，再执行，再落状态
"""

from __future__ import annotations

import json
import os
import socket
import sys
import time
import traceback
from typing import Any, Dict, Iterable, Optional

from data_cache import PolymarketDataCache
from execution_control_plane import (
    ActionabilityChecker,
    EconomicExecutionGate,
    IntentReconciler,
    IntentStore,
    PortfolioTruthLayer,
    PositionIntentRegistry,
)
from trade_executor import TradeConfig, TradeExecutor, safe_float

SOURCE_PIPELINE = "scheme_d_ppi"
EXECUTOR_VERSION = "trade_intent_executor_scheme_g_v1"
LEASE_SECONDS = int(float(os.getenv("POLYMARKET_TRADE_INTENT_LEASE_SECONDS", "240")))
MAX_BATCH = int(float(os.getenv("POLYMARKET_TRADE_INTENT_EXECUTOR_BATCH", "5")))
MAX_ATTEMPTS = int(float(os.getenv("POLYMARKET_TRADE_INTENT_MAX_ATTEMPTS", "3")))
PRICE_SLIPPAGE_CAP = float(os.getenv("POLYMARKET_TRADE_INTENT_PRICE_SLIPPAGE_CAP", "0.03"))
ENTRY_SOFT_STOP_PCT = float(os.getenv("POLYMARKET_TRADE_INTENT_SOFT_STOP_PCT", "0.20"))
if ENTRY_SOFT_STOP_PCT > 1:
    ENTRY_SOFT_STOP_PCT /= 100.0
ENTRY_SOFT_STOP_PCT = max(0.01, min(ENTRY_SOFT_STOP_PCT, 0.95))

TRADE_INTENT_BASE_DDL = """
CREATE TABLE IF NOT EXISTS trade_intent (
    intent_id INTEGER PRIMARY KEY AUTOINCREMENT,
    decision_id INTEGER NOT NULL,
    asset_id TEXT NOT NULL,
    market_slug TEXT NOT NULL,
    outcome TEXT NOT NULL,
    direction TEXT NOT NULL,
    entry_price REAL NOT NULL,
    amount_usdc REAL NOT NULL,
    insider_score REAL NOT NULL,
    insider_tier TEXT NOT NULL,
    source_addresses TEXT,
    w_current REAL,
    edge REAL,
    kelly_f REAL,
    created_at INTEGER NOT NULL,
    executed_at INTEGER,
    executed_status TEXT,
    executed_tx TEXT,
    UNIQUE(decision_id)
);
"""

EXTRA_COLUMNS = {
    "intent_key": "TEXT",
    "source_pipeline": f"TEXT NOT NULL DEFAULT '{SOURCE_PIPELINE}'",
    "source_signal_id": "INTEGER",
    "source_decision_id": "INTEGER",
    "strategy_version": "TEXT",
    "ppi": "REAL",
    "ppi_min": "REAL",
    "ppi_fill_count": "INTEGER",
    "ppi_hourly_count": "INTEGER",
    "ppi_size_mult": "REAL",
    "ppi_action": "TEXT",
    "ppi_reason": "TEXT",
    "base_amount_usdc": "REAL",
    "status": "TEXT NOT NULL DEFAULT 'READY'",
    "status_reason": "TEXT",
    "last_error": "TEXT",
    "attempt_count": "INTEGER NOT NULL DEFAULT 0",
    "max_attempts": f"INTEGER NOT NULL DEFAULT {MAX_ATTEMPTS}",
    "next_attempt_at": "INTEGER NOT NULL DEFAULT 0",
    "lease_owner": "TEXT",
    "lease_until": "INTEGER",
    "claimed_at": "INTEGER",
    "claimed_by_pid": "INTEGER",
    "submitted_at": "INTEGER",
    "order_id": "TEXT",
    "tx_hash": "TEXT",
    "execution_mode": "TEXT",
    "confirmed_at": "INTEGER",
    "confirmed_share_size": "REAL",
    "confirmation_status": "TEXT",
    "payload_json": "TEXT",
    "execution_result_json": "TEXT",
    "updated_at": "INTEGER",
    "executor_version": "TEXT",
}


def _json_dumps(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, default=str)


def _load_json_maybe(value: Any, default: Any) -> Any:
    if value is None or value == "":
        return default
    if isinstance(value, (list, dict)):
        return value
    try:
        return json.loads(str(value))
    except Exception:
        return default


def _row_to_dict(cursor, row) -> Dict[str, Any]:
    names = [d[0] for d in cursor.description]
    return dict(zip(names, row))


class TradeIntentExecutor:
    def __init__(self, cache: Optional[PolymarketDataCache] = None):
        self.cache = cache or PolymarketDataCache.default()
        self.owner = f"{socket.gethostname()}:{os.getpid()}:{int(time.time())}"
        self.executor = TradeExecutor(TradeConfig.from_env(data_dir="data"))
        self.store = IntentStore(
            self.cache,
            owner=self.owner,
            executor_version=EXECUTOR_VERSION,
            lease_seconds=LEASE_SECONDS,
            max_attempts=MAX_ATTEMPTS,
        )
        self.registry = PositionIntentRegistry(
            self.store,
            self._open_positions,
            dry_run=self.executor.config.dry_run,
        )
        self.economic_gate = EconomicExecutionGate(
            getattr(self.executor.config, "clob_min_order_usdc", 0.0)
        )
        self.actionability = ActionabilityChecker(self.executor)
        self.intent_reconciler = IntentReconciler(
            self.store,
            PortfolioTruthLayer(self.executor.state_path),
        )

    def ensure_schema(self) -> None:
        now = int(time.time())
        with self.cache._lock, self.cache._connect() as conn:
            existing = {r[1] for r in conn.execute("PRAGMA table_info(trade_intent)").fetchall()}
            indexes = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'trade_intent'"
                ).fetchall()
            }
        required_indexes = {"ux_trade_intent_key", "idx_trade_intent_ready", "idx_trade_intent_asset_status"}
        if set(EXTRA_COLUMNS).issubset(existing) and required_indexes.issubset(indexes):
            return

        def migrate(conn) -> None:
            conn.executescript(TRADE_INTENT_BASE_DDL)
            existing = {r[1] for r in conn.execute("PRAGMA table_info(trade_intent)").fetchall()}
            for name, ddl in EXTRA_COLUMNS.items():
                if name not in existing:
                    conn.execute(f"ALTER TABLE trade_intent ADD COLUMN {name} {ddl}")
            conn.execute(
                "UPDATE trade_intent SET intent_key = "
                "source_pipeline || ':legacy:' || decision_id "
                "WHERE intent_key IS NULL OR intent_key = ''"
            )
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS ux_trade_intent_key "
                "ON trade_intent(intent_key) WHERE intent_key IS NOT NULL"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_trade_intent_ready "
                "ON trade_intent(status, next_attempt_at, created_at)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_trade_intent_asset_status "
                "ON trade_intent(asset_id, market_slug, outcome, direction, status)"
            )
            conn.execute(
                "UPDATE trade_intent SET status = CASE "
                "WHEN executed_at IS NOT NULL AND COALESCE(executed_status,'') IN ('success','CONFIRMED') THEN 'CONFIRMED' "
                "WHEN executed_at IS NOT NULL THEN COALESCE(NULLIF(executed_status,''),'FAILED_FINAL') "
                "ELSE 'READY' END WHERE status IS NULL OR status = ''"
            )
            conn.execute(
                "UPDATE trade_intent SET source_pipeline = ?, updated_at = COALESCE(updated_at, ?) "
                "WHERE source_pipeline IS NULL OR source_pipeline = ''",
                (SOURCE_PIPELINE, now),
            )
        self.store._write(migrate)

    def run(self, limit: int = MAX_BATCH) -> Dict[str, Any]:
        self.ensure_schema()
        self.store.ensure_schema()
        reconciliation = self.intent_reconciler.run()
        results = []
        for _ in range(max(1, limit)):
            intent = self.claim_one()
            if not intent:
                break
            results.append(self.execute_claimed(intent))
        return {
            "status": "ok",
            "owner": self.owner,
            "processed": len(results),
            "results": results,
            "dry_run": self.executor.config.dry_run,
            "scheme_e_reconciliation": reconciliation,
        }

    def claim_one(self) -> Optional[Dict[str, Any]]:
        return self.store.claim_one()

    def execute_claimed(self, intent: Dict[str, Any]) -> Dict[str, Any]:
        intent_id = int(intent["intent_id"])
        now = int(time.time())
        try:
            registry_decision = self.registry.evaluate(intent)
            if not registry_decision.allowed:
                self._finish(intent_id, registry_decision.status, registry_decision.reason, executed_at=now)
                return {"intent_id": intent_id, "status": registry_decision.status, "reason": registry_decision.reason}

            economic_decision = self.economic_gate.evaluate(intent)
            if not economic_decision.allowed:
                self._finish(
                    intent_id,
                    economic_decision.status,
                    economic_decision.reason,
                    executed_at=now,
                    executed_status="not_executable",
                    economic_min_usdc=self.economic_gate.minimum_usdc,
                    economic_checked_at=now,
                    economic_gate_result="rejected",
                    economic_min_source=self.economic_gate.minimum_source,
                )
                return {"intent_id": intent_id, "status": economic_decision.status, "reason": economic_decision.reason}

            signal = self._build_signal(intent)
            self._update_status(
                intent_id,
                "PREFLIGHT_OK",
                "signal_built_after_economic_gate",
                payload_json=_json_dumps(signal),
                economic_min_usdc=self.economic_gate.minimum_usdc,
                economic_checked_at=now,
                economic_gate_result="passed",
                economic_min_source=self.economic_gate.minimum_source,
            )
            actionability = self.actionability.evaluate(signal, safe_float(intent.get("amount_usdc")))
            if not actionability.allowed:
                if actionability.status == "RETRY":
                    return self._retry_or_fail(
                        intent,
                        f"actionability check temporarily unavailable: {actionability.reason}",
                    )
                self._finish(
                    intent_id,
                    actionability.status,
                    actionability.reason,
                    executed_at=now,
                    executed_status="not_actionable",
                    actionability_checked_at=now,
                )
                return {"intent_id": intent_id, "status": actionability.status, "reason": actionability.reason}
            signal["_scheme_e_resolved_market"] = actionability.resolved_market
            self._update_status(intent_id, "SUBMITTING", "calling_trade_executor", submitted_at=now)
            result = self.executor.execute_trade(signal)
            return self._handle_result(intent, result)
        except Exception as exc:
            err = f"{exc}\n{traceback.format_exc()}"
            return self._retry_or_fail(intent, err)

    def _build_signal(self, intent: Dict[str, Any]) -> Dict[str, Any]:
        amount = round(max(0.0, safe_float(intent.get("amount_usdc"))), 2)
        entry_price = safe_float(intent.get("entry_price"))
        score = safe_float(intent.get("insider_score"))
        source_addresses = _load_json_maybe(intent.get("source_addresses"), [])
        intent_key = intent.get("intent_key") or self._fallback_intent_key(intent)
        total_size = round(amount / 0.15, 6) if amount > 0 else 0.0
        max_entry_price = 0.0
        if entry_price > 0:
            max_entry_price = min(0.99, round(entry_price + PRICE_SLIPPAGE_CAP, 4))
        stop_loss_price = max(0.01, round(entry_price * (1.0 - ENTRY_SOFT_STOP_PCT), 4)) if entry_price > 0 else 0.0

        signal = {
            "trade_intent": "entry",
            "signal_source": SOURCE_PIPELINE,
            "intent_id": int(intent.get("intent_id") or 0),
            "intent_key": intent_key,
            "insider_signal_id": str(intent.get("decision_id") or intent.get("intent_id") or ""),
            "address": ",".join([str(x) for x in source_addresses[:3]]) if isinstance(source_addresses, list) else "",
            "market_slug": str(intent.get("market_slug") or ""),
            "outcome": str(intent.get("outcome") or ""),
            "direction": str(intent.get("direction") or "BUY").upper(),
            "token_id": str(intent.get("asset_id") or ""),
            "asset_id": str(intent.get("asset_id") or ""),
            "avg_price": entry_price,
            "price": entry_price,
            "entry_price": entry_price,
            "lean_entry_price": entry_price,
            "lean_tier": str(intent.get("insider_tier") or ""),
            "lean_score": score,
            "lean_market_type": "other",
            "lean_allow": False,
            "position_sizing_owner": "scheme_d_v16_allocator",
            "approved_position_amount_usdc": amount,
            "total_size": total_size,
            "trend_strength": max(score, 85.0),
            "position_multiplier": 1.0,
            "position_cap_usdc": amount,
            "initial_cap_usdc": amount,
            "target_cap_usdc": amount,
            "max_loss_usdc": amount,
            "execution_position_cap_usdc": amount,
            "stop_loss_pct": ENTRY_SOFT_STOP_PCT,
            "stop_loss_price": stop_loss_price,
            "take_profit_pct": 0.0,
            "take_profit_price": 0.0,
            "max_entry_price": max_entry_price,
            "insider_score": score,
            "insider_tier": str(intent.get("insider_tier") or ""),
            "insider_addresses": source_addresses if isinstance(source_addresses, list) else [],
            "insider_market_type": "other",
            "rule_review_decision": "enter_now",
            "rule_review_score": score,
            "rule_review_reason": (
                "SchemeD+v16 accepted; market allocator sizing; PPI audit only; "
                f"ppi={intent.get('ppi')}; ppi_action={intent.get('ppi_action')}; "
                f"ppi_size_mult={intent.get('ppi_size_mult')}; base_amount={intent.get('base_amount_usdc')}; "
                f"edge={intent.get('edge')}; w_current={intent.get('w_current')}; kelly_f={intent.get('kelly_f')}"
            ),
            "trade_decision": {
                "source": SOURCE_PIPELINE,
                "intent_id": int(intent.get("intent_id") or 0),
                "decision_id": int(intent.get("decision_id") or 0),
                "ppi": safe_float(intent.get("ppi")),
                "ppi_min": safe_float(intent.get("ppi_min")),
                "ppi_size_mult": safe_float(intent.get("ppi_size_mult"), 1.0),
                "ppi_action": str(intent.get("ppi_action") or ""),
                "ppi_reason": str(intent.get("ppi_reason") or ""),
                "base_amount_usdc": safe_float(intent.get("base_amount_usdc")),
                "edge": safe_float(intent.get("edge")),
                "w_current": safe_float(intent.get("w_current")),
                "kelly_f": safe_float(intent.get("kelly_f")),
            },
            "scheme_d": {
                "asset_id": str(intent.get("asset_id") or ""),
                "source_pipeline": SOURCE_PIPELINE,
                "intent_key": intent_key,
                "ppi": safe_float(intent.get("ppi")),
                "ppi_min": safe_float(intent.get("ppi_min")),
                "ppi_fill_count": int(intent.get("ppi_fill_count") or 0),
                "ppi_hourly_count": int(intent.get("ppi_hourly_count") or 0),
                "ppi_size_mult": safe_float(intent.get("ppi_size_mult"), 1.0),
                "ppi_action": str(intent.get("ppi_action") or ""),
                "ppi_reason": str(intent.get("ppi_reason") or ""),
                "base_amount_usdc": safe_float(intent.get("base_amount_usdc")),
                "w_current": safe_float(intent.get("w_current")),
                "edge": safe_float(intent.get("edge")),
                "kelly_f": safe_float(intent.get("kelly_f")),
            },
        }
        return signal

    def _handle_result(self, intent: Dict[str, Any], result: Dict[str, Any]) -> Dict[str, Any]:
        intent_id = int(intent["intent_id"])
        now = int(time.time())
        status_reason = str(result.get("error") or "ok")[:500]
        result_json = _json_dumps(result)
        execution_mode = str(result.get("execution_mode") or "")
        order_id = str(result.get("order_id") or "")
        tx_hash = str(result.get("tx_hash") or "")
        share_size = safe_float(result.get("share_size"))

        if result.get("success"):
            self._finish(
                intent_id,
                "CONFIRMED",
                "trade_executor_success",
                executed_at=now,
                executed_status="success",
                executed_tx=tx_hash or order_id,
                tx_hash=tx_hash,
                order_id=order_id,
                execution_mode=execution_mode,
                confirmed_at=now,
                confirmed_share_size=share_size,
                confirmation_status="confirmed",
                execution_result_json=result_json,
            )
            return {"intent_id": intent_id, "status": "CONFIRMED", "amount": result.get("amount"), "mode": execution_mode}

        if result.get("skipped") and "trading paused" in status_reason.lower():
            self._finish(
                intent_id,
                "PAUSED",
                status_reason,
                executed_status="paused",
                execution_result_json=result_json,
                next_attempt_at=now + 300,
            )
            return {"intent_id": intent_id, "status": "PAUSED", "reason": status_reason}

        if self._is_final_skip(status_reason):
            final_status = self._control_skip_status(status_reason)
            self._finish(
                intent_id,
                final_status,
                status_reason,
                executed_at=now,
                executed_status="not_actionable" if final_status.startswith("NOT_ACTIONABLE") else "skipped",
                execution_result_json=result_json,
            )
            return {"intent_id": intent_id, "status": final_status, "reason": status_reason}

        return self._retry_or_fail(intent, status_reason, execution_result_json=result_json)

    @staticmethod
    def _is_final_skip(reason: str) -> bool:
        r = reason.lower()
        final_markers = [
            "computed position size is zero",
            "trend strength is below",
            "above rule-review entry cap",
            "not currently accepting orders",
            "market resolution failed",
            "conflict",
            "market exposure cap would be exceeded",
            "daily trading cap would be exceeded",
            "exceeds effective single-trade cap",
        ]
        return any(x in r for x in final_markers)

    @staticmethod
    def _control_skip_status(reason: str) -> str:
        lowered = reason.lower()
        if "not currently accepting orders" in lowered:
            return "NOT_ACTIONABLE_NOT_ACCEPTING"
        if "market resolution failed" in lowered:
            return "NOT_ACTIONABLE"
        if "conflict" in lowered:
            return "NOT_ACTIONABLE_CONFLICTING_POSITION"
        return "SKIPPED"

    def _retry_or_fail(self, intent: Dict[str, Any], error: str, execution_result_json: Optional[str] = None) -> Dict[str, Any]:
        intent_id = int(intent["intent_id"])
        attempts = int(intent.get("attempt_count") or 1)
        max_attempts = int(intent.get("max_attempts") or MAX_ATTEMPTS or 3)
        now = int(time.time())
        if attempts >= max_attempts:
            self._finish(
                intent_id,
                "FAILED_FINAL",
                error[:500],
                executed_at=now,
                executed_status="failed",
                last_error=error[:4000],
                execution_result_json=execution_result_json,
            )
            return {"intent_id": intent_id, "status": "FAILED_FINAL", "reason": error[:300]}
        delay = min(900, 60 * max(1, attempts))
        self._finish(
            intent_id,
            "RETRY",
            error[:500],
            last_error=error[:4000],
            execution_result_json=execution_result_json,
            next_attempt_at=now + delay,
        )
        return {"intent_id": intent_id, "status": "RETRY", "next_attempt_at": now + delay, "reason": error[:300]}

    def _finish(self, intent_id: int, status: str, reason: str, **fields: Any) -> None:
        self.store.finish(intent_id, status, reason, **fields)

    def _update_status(self, intent_id: int, status: str, reason: str, **fields: Any) -> None:
        self.store.transition(intent_id, status, reason, **fields)

    def _update_columns(self, intent_id: int, assignments: Dict[str, Any]) -> None:
        self.store.update_columns(intent_id, assignments)

    def _open_positions(self) -> Iterable[Dict[str, Any]]:
        state = getattr(self.executor, "trade_state", {}) or {}
        positions = state.get("open_positions") or []
        return positions if isinstance(positions, list) else []

    @staticmethod
    def _fallback_intent_key(intent: Dict[str, Any]) -> str:
        created = int(intent.get("created_at") or time.time())
        bucket = created // 600 * 600
        return ":".join([
            SOURCE_PIPELINE,
            "v1",
            str(intent.get("asset_id") or ""),
            str(intent.get("market_slug") or ""),
            str(intent.get("outcome") or ""),
            str(intent.get("direction") or "BUY"),
            str(bucket),
        ])


if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")

    print("Trade Intent Executor — Consume trade_intent → TradeExecutor")
    print(f"Started at: {time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime())}")
    runner = TradeIntentExecutor()
    result = runner.run()
    print("Result:", result)
