"""Scheme E execution controls for SchemeD intents.

This module deliberately starts after V16/PPI sizing.  It does not decide
whether a signal has alpha and it does not implement position exit rules.
It keeps order execution recoverable, actionable, economically meaningful,
and auditable against the canonical position state.
"""

from __future__ import annotations

import json
import os
import sqlite3
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional


CONTROL_VERSION = "scheme_e_v1"
DEFAULT_LEASE_SECONDS = int(float(os.getenv("POLYMARKET_TRADE_INTENT_LEASE_SECONDS", "240")))
DEFAULT_MAX_ATTEMPTS = int(float(os.getenv("POLYMARKET_TRADE_INTENT_MAX_ATTEMPTS", "3")))
UNKNOWN_GRACE_SECONDS = int(float(os.getenv("POLYMARKET_INTENT_UNKNOWN_GRACE_SECONDS", "900")))
DB_WRITE_RETRIES = max(1, int(float(os.getenv("POLYMARKET_INTENT_DB_WRITE_RETRIES", "4"))))

IN_FLIGHT_STATUSES = {
    "CLAIMED",
    "PREFLIGHT_OK",
    "SUBMITTING",
    "SUBMITTED",
    "SUBMITTED_UNKNOWN",
}
CLAIMABLE_STATUSES = {"READY", "RETRY", "PAUSED"}
TERMINAL_STATUSES = {
    "CONFIRMED",
    "SKIPPED",
    "FAILED_FINAL",
    "DUPLICATE_SUPPRESSED",
    "NOT_ACTIONABLE",
    "NOT_ACTIONABLE_MARKET_CLOSED",
    "NOT_ACTIONABLE_NOT_ACCEPTING",
    "NOT_ACTIONABLE_NO_ORDERBOOK",
    "NOT_ACTIONABLE_CONFLICTING_POSITION",
    "NOT_ECONOMIC_SIZE",
    "EXPIRED",
    "RECONCILED_UNKNOWN",
}

CONTROL_COLUMNS = {
    "control_stage": "TEXT",
    "control_reason": "TEXT",
    "actionability_checked_at": "INTEGER",
    "economic_min_usdc": "REAL",
    "economic_checked_at": "INTEGER",
    "economic_gate_result": "TEXT",
    "economic_min_source": "TEXT",
    "reconciled_at": "INTEGER",
    "reconciliation_evidence": "TEXT",
}


def _json_dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _row_to_dict(cursor: sqlite3.Cursor, row: Any) -> Dict[str, Any]:
    return dict(zip([item[0] for item in cursor.description], row))


class IntentStore:
    """The sole state-transition API for SchemeE trade intents."""

    def __init__(
        self,
        cache: Any,
        *,
        owner: str = "",
        executor_version: str = CONTROL_VERSION,
        lease_seconds: int = DEFAULT_LEASE_SECONDS,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    ):
        self.cache = cache
        self.owner = owner
        self.executor_version = executor_version
        self.lease_seconds = max(30, int(lease_seconds))
        self.max_attempts = max(1, int(max_attempts))

    def _write(self, callback):
        for attempt in range(DB_WRITE_RETRIES):
            try:
                with self.cache._lock, self.cache._connect() as conn:
                    return callback(conn)
            except sqlite3.OperationalError as exc:
                if "locked" not in str(exc).lower() or attempt + 1 >= DB_WRITE_RETRIES:
                    raise
                time.sleep(0.1 * (2**attempt))

    def ensure_schema(self) -> None:
        with self.cache._lock, self.cache._connect() as conn:
            existing = {row[1] for row in conn.execute("PRAGMA table_info(trade_intent)").fetchall()}
            indexes = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'trade_intent'"
                ).fetchall()
            }
        if set(CONTROL_COLUMNS).issubset(existing) and "idx_trade_intent_lease" in indexes:
            return

        def apply(conn: sqlite3.Connection) -> None:
            existing = {row[1] for row in conn.execute("PRAGMA table_info(trade_intent)").fetchall()}
            for name, ddl in CONTROL_COLUMNS.items():
                if name not in existing:
                    conn.execute(f"ALTER TABLE trade_intent ADD COLUMN {name} {ddl}")
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_trade_intent_lease "
                "ON trade_intent(status, lease_until, updated_at)"
            )
        self._write(apply)

    def claim_one(self) -> Optional[Dict[str, Any]]:
        now = int(time.time())
        lease_until = now + self.lease_seconds

        def claim(conn: sqlite3.Connection) -> Optional[Dict[str, Any]]:
            conn.execute("BEGIN IMMEDIATE")
            try:
                cursor = conn.execute(
                    """
                    SELECT * FROM trade_intent
                    WHERE status IN ('READY','RETRY','PAUSED')
                      AND COALESCE(next_attempt_at, 0) <= ?
                      AND (lease_until IS NULL OR lease_until < ?)
                    ORDER BY created_at ASC, intent_id ASC
                    LIMIT 1
                    """,
                    (now, now),
                )
                row = cursor.fetchone()
                if not row:
                    conn.execute("COMMIT")
                    return None
                intent = _row_to_dict(cursor, row)
                updated = conn.execute(
                    """
                    UPDATE trade_intent
                    SET status = 'CLAIMED', status_reason = 'claimed_by_executor',
                        control_stage = 'CLAIMED', control_reason = 'claimed_by_executor',
                        lease_owner = ?, lease_until = ?, claimed_at = ?, claimed_by_pid = ?,
                        attempt_count = COALESCE(attempt_count, 0) + 1,
                        max_attempts = COALESCE(max_attempts, ?),
                        updated_at = ?, executor_version = ?
                    WHERE intent_id = ?
                      AND status IN ('READY','RETRY','PAUSED')
                      AND (lease_until IS NULL OR lease_until < ?)
                    """,
                    (
                        self.owner,
                        lease_until,
                        now,
                        os.getpid(),
                        self.max_attempts,
                        now,
                        self.executor_version,
                        intent["intent_id"],
                        now,
                    ),
                )
                if updated.rowcount != 1:
                    conn.execute("ROLLBACK")
                    return None
                conn.execute("COMMIT")
                intent["status"] = "CLAIMED"
                intent["attempt_count"] = int(intent.get("attempt_count") or 0) + 1
                intent["lease_owner"] = self.owner
                intent["lease_until"] = lease_until
                return intent
            except Exception:
                conn.execute("ROLLBACK")
                raise

        return self._write(claim)

    def transition(self, intent_id: int, status: str, reason: str, **fields: Any) -> None:
        data = {
            "status": status,
            "status_reason": reason[:500],
            "control_stage": status,
            "control_reason": reason[:500],
            "updated_at": int(time.time()),
            "executor_version": self.executor_version,
        }
        data.update(fields)
        self.update_columns(intent_id, data)

    def finish(self, intent_id: int, status: str, reason: str, **fields: Any) -> None:
        fields.update({"lease_owner": None, "lease_until": None})
        self.transition(intent_id, status, reason, **fields)

    def update_columns(self, intent_id: int, assignments: Dict[str, Any]) -> None:
        allowed = {
            "status", "status_reason", "control_stage", "control_reason",
            "lease_owner", "lease_until", "claimed_at", "claimed_by_pid",
            "attempt_count", "max_attempts", "updated_at", "executor_version",
            "submitted_at", "order_id", "tx_hash", "execution_mode",
            "confirmed_at", "confirmed_share_size", "confirmation_status",
            "payload_json", "execution_result_json", "last_error",
            "next_attempt_at", "executed_at", "executed_status", "executed_tx",
            "actionability_checked_at", "economic_min_usdc",
            "economic_checked_at", "economic_gate_result", "economic_min_source",
            "reconciled_at", "reconciliation_evidence",
        }
        values = {key: value for key, value in assignments.items() if key in allowed}
        if not values:
            return
        keys = list(values)
        sql = "UPDATE trade_intent SET " + ", ".join(f"{key} = ?" for key in keys) + " WHERE intent_id = ?"

        def update(conn: sqlite3.Connection) -> None:
            conn.execute(sql, [values[key] for key in keys] + [intent_id])
        self._write(update)

    def recover_expired_in_flight(self) -> List[Dict[str, Any]]:
        now = int(time.time())
        with self.cache._lock, self.cache._connect() as conn:
            cursor = conn.execute(
                """
                SELECT intent_id, status, lease_until, updated_at, submitted_at, order_id, tx_hash
                FROM trade_intent
                WHERE status IN ('CLAIMED','PREFLIGHT_OK','SUBMITTING','SUBMITTED')
                  AND lease_until IS NOT NULL AND lease_until < ?
                ORDER BY intent_id
                """,
                (now,),
            )
            rows = [_row_to_dict(cursor, row) for row in cursor.fetchall()]
        recovered = []
        for row in rows:
            intent_id = int(row["intent_id"])
            previous = str(row.get("status") or "")
            if previous in {"CLAIMED", "PREFLIGHT_OK"}:
                next_status = "RETRY"
                reason = f"lease expired before submission from {previous.lower()}"
                self.finish(intent_id, next_status, reason, next_attempt_at=now)
            else:
                next_status = "SUBMITTED_UNKNOWN"
                reason = f"lease expired during submission from {previous.lower()}; reconciliation required"
                self.finish(intent_id, next_status, reason)
            recovered.append({"intent_id": intent_id, "from": previous, "to": next_status})
        return recovered

    def unknown_intents(self) -> List[Dict[str, Any]]:
        with self.cache._lock, self.cache._connect() as conn:
            cursor = conn.execute(
                "SELECT * FROM trade_intent WHERE status = 'SUBMITTED_UNKNOWN' ORDER BY updated_at, intent_id"
            )
            return [_row_to_dict(cursor, row) for row in cursor.fetchall()]

    def active_inflight_duplicate(self, intent: Dict[str, Any]) -> str:
        now = int(time.time())
        with self.cache._lock, self.cache._connect() as conn:
            row = conn.execute(
                """
                SELECT intent_id, status FROM trade_intent
                WHERE intent_id <> ?
                  AND asset_id = ? AND market_slug = ? AND outcome = ? AND direction = ?
                  AND (
                    (status IN ('CLAIMED','PREFLIGHT_OK','SUBMITTING','SUBMITTED')
                     AND COALESCE(lease_until, 0) >= ?)
                    OR status = 'SUBMITTED_UNKNOWN'
                    OR status = 'PAUSED'
                  )
                ORDER BY created_at ASC, intent_id ASC LIMIT 1
                """,
                (
                    int(intent.get("intent_id") or 0),
                    str(intent.get("asset_id") or ""),
                    str(intent.get("market_slug") or ""),
                    str(intent.get("outcome") or ""),
                    str(intent.get("direction") or "BUY"),
                    now,
                ),
            ).fetchone()
        if row:
            return f"in-flight intent #{row[0]} status={row[1]}"
        return ""


@dataclass
class ControlDecision:
    allowed: bool
    status: str = ""
    reason: str = ""
    resolved_market: Optional[Dict[str, Any]] = None


class EconomicExecutionGate:
    """Single entry-order execution contract after V16/PPI sizing.

    The configured minimum is a deployment-level final execution contract
    calibrated from live-ledger economics. It is applied to the post-PPI
    entry amount only; explicit lifecycle exits remain outside this gate.
    """

    def __init__(self, exchange_min_usdc: float = 0.0):
        configured = _safe_float(os.getenv("POLYMARKET_EXECUTION_ECONOMIC_MIN_USDC"), 0.0)
        exchange_min = max(0.0, _safe_float(exchange_min_usdc))
        self.minimum_usdc = max(0.0, configured, exchange_min)
        if configured > exchange_min and configured > 0:
            self.minimum_source = "configured_execution_requirement"
        elif exchange_min > 0:
            self.minimum_source = "exchange_execution_requirement"
        else:
            self.minimum_source = "no_documented_execution_minimum"

    def evaluate(self, intent: Dict[str, Any]) -> ControlDecision:
        purpose = str(
            intent.get("intent_kind")
            or intent.get("execution_purpose")
            or "ENTRY"
        ).upper()
        # A SELL-direction alpha can still be a new entry.  Only explicit
        # lifecycle exits are outside this entry-order contract.
        if purpose in {"EXIT", "CLOSE", "REDEEM", "SETTLE"}:
            return ControlDecision(True)
        amount = round(max(0.0, _safe_float(intent.get("amount_usdc"))), 2)
        if self.minimum_usdc > 0 and amount < self.minimum_usdc:
            return ControlDecision(
                False,
                "NOT_ECONOMIC_SIZE",
                f"post-PPI amount ${amount:.2f} is below economic execution minimum ${self.minimum_usdc:.2f}",
            )
        return ControlDecision(True)


# Compatibility name for code outside the single intent entry bridge.
EconomicOrderFilter = EconomicExecutionGate


class PositionIntentRegistry:
    """Classifies existing exposure separately from stale execution state."""

    def __init__(self, store: IntentStore, positions_provider, *, dry_run: bool):
        self.store = store
        self.positions_provider = positions_provider
        self.dry_run = bool(dry_run)

    def _managed_positions(self) -> Iterable[Dict[str, Any]]:
        for position in self.positions_provider() or []:
            mode = str(position.get("execution_mode") or "").lower()
            if self.dry_run:
                if not mode.startswith("dry-run"):
                    continue
            elif mode != "live":
                continue
            if str(position.get("status") or "open").lower() == "open":
                yield position

    def evaluate(self, intent: Dict[str, Any]) -> ControlDecision:
        reason = self.store.active_inflight_duplicate(intent)
        if reason:
            return ControlDecision(False, "DUPLICATE_SUPPRESSED", reason)
        asset_id = str(intent.get("asset_id") or "")
        market_slug = str(intent.get("market_slug") or "")
        outcome = str(intent.get("outcome") or "").lower()
        for position in self._managed_positions():
            position_token = str(position.get("token_id") or "")
            position_market = str(position.get("market_slug") or "")
            position_outcome = str(position.get("outcome") or "").lower()
            if asset_id and position_token == asset_id:
                return ControlDecision(
                    False,
                    "DUPLICATE_SUPPRESSED",
                    f"active position already exists for token_id {asset_id[:16]}",
                )
            if market_slug and position_market == market_slug:
                if position_outcome == outcome:
                    return ControlDecision(
                        False,
                        "DUPLICATE_SUPPRESSED",
                        f"active position already exists for {market_slug}/{intent.get('outcome')}",
                    )
                return ControlDecision(
                    False,
                    "NOT_ACTIONABLE_CONFLICTING_POSITION",
                    f"conflicting active position exists for market {market_slug}",
                )
        return ControlDecision(True)


class ActionabilityChecker:
    """Checks objective market tradability immediately before submission."""

    def __init__(self, executor: Any):
        self.executor = executor

    def evaluate(self, signal: Dict[str, Any], amount: float) -> ControlDecision:
        try:
            resolved = self.executor.resolve_market(signal)
        except Exception as exc:
            reason = str(exc)
            lowered = reason.lower()
            if "not currently accepting orders" in lowered:
                status = "NOT_ACTIONABLE_NOT_ACCEPTING"
            elif "missing token metadata" in lowered or "not present in market" in lowered:
                status = "NOT_ACTIONABLE"
            else:
                status = "RETRY"
            return ControlDecision(False, status, reason)
        if resolved.get("terminal_price"):
            return ControlDecision(False, "NOT_ACTIONABLE_MARKET_CLOSED", "market reference price is terminal")
        check_order = getattr(self.executor, "_clob_market_order_block_reason", None)
        if callable(check_order):
            reason = str(check_order(resolved, amount) or "")
            if reason:
                status = "NOT_ECONOMIC_SIZE" if "below minimum" in reason.lower() else "NOT_ACTIONABLE"
                return ControlDecision(False, status, reason, resolved)
        return ControlDecision(True, resolved_market=resolved)


class PortfolioTruthLayer:
    """Reads execution evidence already persisted by the position lifecycle."""

    def __init__(self, state_path: str):
        self.state_path = state_path

    def _state(self) -> Dict[str, Any]:
        try:
            with open(self.state_path, "r", encoding="utf-8") as handle:
                value = json.load(handle)
            return value if isinstance(value, dict) else {}
        except (OSError, json.JSONDecodeError):
            return {}

    @staticmethod
    def _matches(intent: Dict[str, Any], row: Dict[str, Any]) -> bool:
        intent_key = str(intent.get("intent_key") or "")
        row_decision = row.get("trade_decision") if isinstance(row.get("trade_decision"), dict) else {}
        row_intent_key = str(row.get("intent_key") or row_decision.get("intent_key") or "")
        intent_id = str(intent.get("intent_id") or "")
        row_intent_id = str(row.get("intent_id") or row_decision.get("intent_id") or "")
        if intent_id and row_intent_id:
            return intent_id == row_intent_id
        if intent_key and row_intent_key:
            return intent_key == row_intent_key
        asset_id = str(intent.get("asset_id") or "")
        same_legacy_position = (
            asset_id
            and asset_id == str(row.get("token_id") or "")
            and str(intent.get("market_slug") or "") == str(row.get("market_slug") or "")
            and str(intent.get("outcome") or "").lower() == str(row.get("outcome") or "").lower()
            and abs(_safe_float(intent.get("amount_usdc")) - _safe_float(row.get("entry_amount"))) < 0.02
        )
        if not same_legacy_position:
            return False
        entered_at = str(row.get("entered_at") or "")
        try:
            entered_ts = int(datetime.fromisoformat(entered_at.replace("Z", "+00:00")).timestamp())
        except (TypeError, ValueError):
            return False
        submitted_ts = int(intent.get("submitted_at") or intent.get("created_at") or 0)
        return bool(submitted_ts and submitted_ts - 120 <= entered_ts <= submitted_ts + UNKNOWN_GRACE_SECONDS)

    def evidence_for_intent(self, intent: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        state = self._state()
        for source in ("open_positions", "closed_positions", "live_residual_positions"):
            for row in state.get(source, []) or []:
                if isinstance(row, dict) and self._matches(intent, row):
                    return {
                        "source": source,
                        "position_id": row.get("position_id"),
                        "token_id": row.get("token_id"),
                        "market_slug": row.get("market_slug"),
                        "outcome": row.get("outcome"),
                        "status": row.get("status"),
                        "lifecycle_state": row.get("position_lifecycle_state"),
                    }
        return None


class IntentReconciler:
    """Recovers all non-terminal intents using persisted position truth."""

    def __init__(self, store: IntentStore, truth: PortfolioTruthLayer):
        self.store = store
        self.truth = truth

    def run(self) -> Dict[str, Any]:
        now = int(time.time())
        recovered = self.store.recover_expired_in_flight()
        confirmed: List[int] = []
        resolved_unknown: List[int] = []
        for intent in self.store.unknown_intents():
            intent_id = int(intent["intent_id"])
            evidence = self.truth.evidence_for_intent(intent)
            if evidence:
                self.store.finish(
                    intent_id,
                    "CONFIRMED",
                    f"submission reconciled from {evidence['source']}",
                    executed_at=now,
                    executed_status="success",
                    confirmation_status="reconciled_position_truth",
                    confirmed_at=now,
                    reconciled_at=now,
                    reconciliation_evidence=_json_dumps(evidence),
                )
                confirmed.append(intent_id)
                continue
            last_updated = int(intent.get("submitted_at") or intent.get("updated_at") or intent.get("created_at") or 0)
            if last_updated and now - last_updated >= UNKNOWN_GRACE_SECONDS:
                self.store.finish(
                    intent_id,
                    "RECONCILED_UNKNOWN",
                    "no position evidence after reconciliation grace window",
                    executed_at=now,
                    executed_status="unknown",
                    confirmation_status="no_position_evidence",
                    reconciled_at=now,
                )
                resolved_unknown.append(intent_id)
        return {
            "recovered_in_flight": recovered,
            "confirmed_from_truth": confirmed,
            "resolved_unknown": resolved_unknown,
        }
