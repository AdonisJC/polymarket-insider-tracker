"""Durable v5 quote intents, lifecycle decisions, and execution outbox.

This control plane deliberately references the existing maker order ledger.
It does not project fills, inventory, or PnL and therefore cannot become a
second accounting authority.
"""

from __future__ import annotations

from datetime import datetime
from enum import Enum
import json
from typing import Any, Mapping

from .contracts import ExecutionMode, iso_utc, parse_utc, stable_id, stable_json, utc_now
from .maker_market_phase import MarketPhase
from .database import TradingCoreDB
from .maker_order_lifecycle import (
    OrderLifecycleDecision,
    OrderLifecycleState,
    decide_order_lifecycle,
)
from .maker_quote_intent import PriceTickRange, QuoteIntent, QuotePurpose


class ImmutableControlConflict(RuntimeError):
    """An idempotency identity was reused with different immutable content."""


class ExecutionCommandType(str, Enum):
    SUBMIT = "SUBMIT"
    CANCEL = "CANCEL"
    CANCEL_ALL = "CANCEL_ALL"
    RECONCILE = "RECONCILE"


class ExecutionCommandStatus(str, Enum):
    PENDING = "PENDING"
    DISPATCHING = "DISPATCHING"
    ACKED = "ACKED"
    UNKNOWN = "UNKNOWN"
    FAILED = "FAILED"


_UNRESOLVED_COMMAND_STATUSES = (
    ExecutionCommandStatus.PENDING.value,
    ExecutionCommandStatus.DISPATCHING.value,
    ExecutionCommandStatus.UNKNOWN.value,
)


def _maker_mode(mode: ExecutionMode | str) -> ExecutionMode:
    try:
        normalized = mode if isinstance(mode, ExecutionMode) else ExecutionMode(str(mode).lower())
    except ValueError as exc:
        raise ValueError("maker control mode must be shadow or live") from exc
    if normalized not in {ExecutionMode.SHADOW, ExecutionMode.LIVE}:
        raise ValueError("maker control mode must be shadow or live")
    return normalized


def _required_text(value: object, name: str) -> str:
    text = str(value or "").strip()
    if not text:
        raise ValueError(f"{name} is required")
    return text


def _optional_bool(value: bool | None) -> int | None:
    return None if value is None else int(value)


def _state_payload(state: OrderLifecycleState) -> dict[str, Any]:
    envelope = None
    if state.intent is not None:
        envelope = {
            "min_price": state.intent.min_price,
            "preferred_price": state.intent.preferred_price,
            "max_price": state.intent.max_price,
            "min_remaining_size": state.intent.min_remaining_size,
            "preferred_size": state.intent.preferred_size,
            "max_remaining_size": state.intent.max_remaining_size,
        }
    return {
        "health": state.health.value,
        "has_working_order": state.has_working_order,
        "venue_state_known": state.venue_state_known,
        "intent": envelope,
        "order_price": state.order_price,
        "remaining_size": state.remaining_size,
        "emergency_stop": state.emergency_stop,
        "market_terminal": state.market_terminal,
        "strategy_compatible": state.strategy_compatible,
        "evidence_compatible": state.evidence_compatible,
        "risk_limit_breached": state.risk_limit_breached,
        "keep_value_lcb": state.keep_value_lcb,
        "keep_value_ucb": state.keep_value_ucb,
        "replacement_value_lcb": state.replacement_value_lcb,
        "replacement_advantage_lcb": state.replacement_advantage_lcb,
        "minimum_replacement_advantage": state.minimum_replacement_advantage,
        "replacement_signal_confirmed": state.replacement_signal_confirmed,
        "replacement_allowed": state.replacement_allowed,
        "add_allowed": state.add_allowed,
    }


class MakerOrderControlStore:
    """Transactional store for the v5 order-control plane."""

    def __init__(self, db: TradingCoreDB):
        self.db = db

    def record_quote_intent(
        self,
        *,
        mode: ExecutionMode | str,
        intent: QuoteIntent,
        metadata: Mapping[str, Any] | None = None,
    ) -> str:
        normalized_mode = _maker_mode(mode)
        if not isinstance(intent, QuoteIntent):
            raise ValueError("intent must be a QuoteIntent")
        metadata_payload = dict(metadata or {})
        if "placement_price" in metadata_payload:
            raise ValueError("placement_price is reserved QuoteIntent metadata")
        payload_json = stable_json({
            **metadata_payload,
            "placement_price": intent.placement_price,
        })
        values = (
            intent.revision_id,
            intent.intent_id,
            normalized_mode.value,
            intent.strategy_version,
            intent.evidence_version,
            intent.market_id,
            intent.event_id,
            intent.token_id,
            intent.complement_token_id,
            intent.side,
            intent.purpose.value,
            intent.price_range.minimum,
            intent.price_range.maximum,
            intent.price_range.tick_size,
            intent.minimum_remaining_size,
            intent.target_remaining_size,
            intent.maximum_remaining_size,
            intent.expected_net_ev_lcb_usdc,
            intent.market_phase,
            intent.watermark_identity,
            iso_utc(intent.issued_at),
            iso_utc(intent.valid_until),
            payload_json,
        )
        with self.db.transaction() as conn:
            existing = conn.execute(
                "SELECT * FROM maker_quote_intent WHERE revision_id=?",
                (intent.revision_id,),
            ).fetchone()
            if existing is not None:
                if tuple(existing[key] for key in (
                    "revision_id", "intent_id", "mode", "strategy_version",
                    "evidence_version", "market_id", "event_id", "token_id",
                    "complement_token_id", "side", "purpose", "minimum_price",
                    "maximum_price", "tick_size", "minimum_remaining_size",
                    "target_remaining_size", "maximum_remaining_size",
                    "expected_net_ev_lcb_usdc", "market_phase", "watermark_identity",
                    "issued_at", "valid_until", "payload_json",
                )) != values:
                    raise ImmutableControlConflict("quote intent revision content changed")
                return intent.revision_id
            conn.execute(
                """INSERT INTO maker_quote_intent(
                       revision_id,intent_id,mode,strategy_version,evidence_version,
                       market_id,event_id,token_id,complement_token_id,side,purpose,
                       minimum_price,maximum_price,tick_size,minimum_remaining_size,
                       target_remaining_size,maximum_remaining_size,
                       expected_net_ev_lcb_usdc,market_phase,watermark_identity,
                       issued_at,valid_until,payload_json
                   ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                values,
            )
        return intent.revision_id

    def record_decision(
        self,
        *,
        mode: ExecutionMode | str,
        strategy_version: str,
        evidence_version: str,
        state: OrderLifecycleState,
        decision: OrderLifecycleDecision,
        observed_at: datetime,
        intent_revision_id: str | None = None,
        order_id: str | None = None,
        details: Mapping[str, Any] | None = None,
    ) -> str:
        normalized_mode = _maker_mode(mode)
        strategy = _required_text(strategy_version, "strategy_version")
        evidence = _required_text(evidence_version, "evidence_version")
        if not isinstance(state, OrderLifecycleState):
            raise ValueError("state must be an OrderLifecycleState")
        if not isinstance(decision, OrderLifecycleDecision):
            raise ValueError("decision must be an OrderLifecycleDecision")
        if decision != decide_order_lifecycle(state):
            raise ValueError("decision does not match the deterministic lifecycle policy")
        intent_ref = str(intent_revision_id or "").strip() or None
        order_ref = str(order_id or "").strip() or None
        if state.intent is not None and intent_ref is None:
            raise ValueError("an active lifecycle intent requires its persisted revision")
        if state.has_working_order != (order_ref is not None):
            raise ValueError("working-order state and order_id must agree")

        state_json = stable_json(_state_payload(state))
        state_hash = stable_id("maker_order_lifecycle_state", json.loads(state_json))
        details_json = stable_json(dict(details or {}))
        observed = iso_utc(observed_at)
        decision_id = stable_id("maker_order_decision", {
            "mode": normalized_mode.value,
            "strategy_version": strategy,
            "evidence_version": evidence,
            "intent_revision_id": intent_ref or "",
            "order_id": order_ref or "",
            "state_hash": state_hash,
            "action": decision.action.value,
            "reason": decision.reason.value,
            "observed_at": observed,
            "details": json.loads(details_json),
        })
        values = (
            decision_id,
            intent_ref,
            order_ref,
            normalized_mode.value,
            strategy,
            evidence,
            decision.action.value,
            decision.reason.value,
            state_hash,
            _optional_bool(decision.price_within_intent),
            _optional_bool(decision.size_within_intent),
            decision.keep_value_lcb,
            decision.replacement_value_lcb,
            decision.replacement_advantage_lcb,
            observed,
            state_json,
            details_json,
        )
        with self.db.transaction() as conn:
            if intent_ref is not None:
                intent_row = conn.execute(
                    """SELECT mode,strategy_version,evidence_version
                         FROM maker_quote_intent WHERE revision_id=?""",
                    (intent_ref,),
                ).fetchone()
                if intent_row is None:
                    raise KeyError(intent_ref)
                if tuple(intent_row) != (normalized_mode.value, strategy, evidence):
                    raise ValueError("intent evidence partition does not match decision")
            if order_ref is not None:
                order_row = conn.execute(
                    """SELECT mode,strategy_version,data_quality_version
                         FROM maker_order WHERE order_id=?""",
                    (order_ref,),
                ).fetchone()
                if order_row is None:
                    raise KeyError(order_ref)
                if tuple(order_row) != (normalized_mode.value, strategy, evidence):
                    raise ValueError("order evidence partition does not match decision")
            existing = conn.execute(
                "SELECT * FROM maker_order_decision WHERE decision_id=?",
                (decision_id,),
            ).fetchone()
            if existing is None:
                conn.execute(
                    """INSERT INTO maker_order_decision(
                           decision_id,intent_revision_id,order_id,mode,strategy_version,
                           evidence_version,action,reason,state_hash,price_within_intent,
                           size_within_intent,keep_value_lcb,replacement_value_lcb,
                           replacement_advantage_lcb,observed_at,state_json,details_json
                       ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    values,
                )
            elif tuple(existing[key] for key in (
                "decision_id", "intent_revision_id", "order_id", "mode",
                "strategy_version", "evidence_version", "action", "reason",
                "state_hash", "price_within_intent", "size_within_intent",
                "keep_value_lcb", "replacement_value_lcb",
                "replacement_advantage_lcb", "observed_at", "state_json", "details_json",
            )) != values:
                raise ImmutableControlConflict("order decision content changed")
        return decision_id

    def quote_intent(self, revision_id: str) -> QuoteIntent | None:
        """Load one immutable intent revision for incumbent maintenance."""

        conn = self.db.connect_read_only()
        try:
            row = conn.execute(
                "SELECT * FROM maker_quote_intent WHERE revision_id=?",
                (_required_text(revision_id, "revision_id"),),
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            return None
        try:
            payload = json.loads(str(row["payload_json"] or "{}"))
        except (TypeError, json.JSONDecodeError):
            payload = {}
        return QuoteIntent(
            market_id=str(row["market_id"]),
            event_id=str(row["event_id"]),
            token_id=str(row["token_id"]),
            complement_token_id=str(row["complement_token_id"]),
            side=str(row["side"]),
            purpose=QuotePurpose(str(row["purpose"])),
            price_range=PriceTickRange(
                float(row["minimum_price"]),
                float(row["maximum_price"]),
                float(row["tick_size"]),
            ),
            minimum_remaining_size=float(row["minimum_remaining_size"]),
            target_remaining_size=float(row["target_remaining_size"]),
            maximum_remaining_size=float(row["maximum_remaining_size"]),
            expected_net_ev_lcb_usdc=float(row["expected_net_ev_lcb_usdc"]),
            condition_risk_permitted=True,
            portfolio_risk_permitted=True,
            market_phase=MarketPhase(str(row["market_phase"])),
            issued_at=parse_utc(str(row["issued_at"])),
            valid_until=parse_utc(str(row["valid_until"])),
            strategy_version=str(row["strategy_version"]),
            evidence_version=str(row["evidence_version"]),
            watermark_identity=str(row["watermark_identity"]),
            placement_price=(
                float(payload["placement_price"])
                if payload.get("placement_price") is not None
                else None
            ),
        )

    def create_command(
        self,
        *,
        decision_id: str,
        command_type: ExecutionCommandType | str,
        idempotency_key: str,
        order_id: str | None = None,
        payload: Mapping[str, Any] | None = None,
        now: datetime | None = None,
    ) -> str:
        decision_ref = _required_text(decision_id, "decision_id")
        key = _required_text(idempotency_key, "idempotency_key")
        try:
            kind = (
                command_type
                if isinstance(command_type, ExecutionCommandType)
                else ExecutionCommandType(str(command_type).upper())
            )
        except ValueError as exc:
            raise ValueError("unsupported maker execution command type") from exc
        order_ref = str(order_id or "").strip() or None
        payload_json = stable_json(dict(payload or {}))
        timestamp = iso_utc(now or utc_now())
        command_id = stable_id("maker_execution_command", {"idempotency_key": key})

        with self.db.transaction() as conn:
            decision_row = conn.execute(
                """SELECT order_id,mode,strategy_version,evidence_version,action
                     FROM maker_order_decision WHERE decision_id=?""",
                (decision_ref,),
            ).fetchone()
            if decision_row is None:
                raise KeyError(decision_ref)
            decision_order = str(decision_row["order_id"] or "").strip() or None
            allowed_commands = {
                "add": {ExecutionCommandType.SUBMIT},
                "cancel": {ExecutionCommandType.CANCEL, ExecutionCommandType.CANCEL_ALL},
                "cancel_then_replace": {
                    ExecutionCommandType.CANCEL, ExecutionCommandType.CANCEL_ALL,
                },
                "reconcile_unknown": {
                    ExecutionCommandType.RECONCILE, ExecutionCommandType.CANCEL_ALL,
                },
                "keep": set(),
                "freeze": set(),
            }
            if kind not in allowed_commands[str(decision_row["action"])]:
                raise ValueError("execution command is incompatible with lifecycle action")
            if kind is ExecutionCommandType.CANCEL and (
                decision_order is None or order_ref != decision_order
            ):
                raise ValueError("CANCEL must target the order in its lifecycle decision")
            if kind is ExecutionCommandType.SUBMIT and order_ref is None:
                raise ValueError("SUBMIT must bind a prepared maker order")
            if order_ref is not None:
                order_row = conn.execute(
                    "SELECT mode,strategy_version,data_quality_version FROM maker_order WHERE order_id=?",
                    (order_ref,),
                ).fetchone()
                if order_row is None:
                    raise KeyError(order_ref)
                if tuple(order_row) != tuple(decision_row[key] for key in (
                    "mode", "strategy_version", "evidence_version",
                )):
                    raise ValueError("command order evidence partition does not match decision")
            existing = conn.execute(
                "SELECT * FROM maker_execution_command WHERE command_id=? OR idempotency_key=?",
                (command_id, key),
            ).fetchone()
            immutable = (command_id, decision_ref, order_ref, kind.value, key, payload_json)
            if existing is not None:
                current = tuple(existing[field] for field in (
                    "command_id", "decision_id", "order_id", "command_type",
                    "idempotency_key", "payload_json",
                ))
                if current != immutable:
                    raise ImmutableControlConflict("execution command idempotency key was reused")
                return str(existing["command_id"])
            conn.execute(
                """INSERT INTO maker_execution_command(
                       command_id,decision_id,order_id,command_type,idempotency_key,
                       status,attempt_count,created_at,updated_at,payload_json
                   ) VALUES(?,?,?,?,?,'PENDING',0,?,?,?)""",
                (command_id, decision_ref, order_ref, kind.value, key, timestamp, timestamp, payload_json),
            )
        return command_id

    def transition_command(
        self,
        command_id: str,
        status: ExecutionCommandStatus | str,
        *,
        error: str = "",
        response: Mapping[str, Any] | None = None,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        command_ref = _required_text(command_id, "command_id")
        try:
            target = (
                status
                if isinstance(status, ExecutionCommandStatus)
                else ExecutionCommandStatus(str(status).upper())
            )
        except ValueError as exc:
            raise ValueError("unsupported maker execution command status") from exc
        if target in {ExecutionCommandStatus.UNKNOWN, ExecutionCommandStatus.FAILED} and not error.strip():
            raise ValueError(f"{target.value} commands require an error or reconciliation reason")
        timestamp = iso_utc(now or utc_now())
        response_json = stable_json(dict(response or {}))
        with self.db.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM maker_execution_command WHERE command_id=?",
                (command_ref,),
            ).fetchone()
            if row is None:
                raise KeyError(command_ref)
            if str(row["status"]) == target.value:
                return dict(row)
            attempts = int(row["attempt_count"]) + int(target is ExecutionCommandStatus.DISPATCHING)
            conn.execute(
                """UPDATE maker_execution_command
                      SET status=?,attempt_count=?,updated_at=?,last_error=?,response_json=?
                    WHERE command_id=?""",
                (target.value, attempts, timestamp, error[:1000], response_json, command_ref),
            )
            updated = conn.execute(
                "SELECT * FROM maker_execution_command WHERE command_id=?",
                (command_ref,),
            ).fetchone()
            assert updated is not None
            return dict(updated)

    def unresolved_commands(
        self,
        *,
        mode: ExecutionMode | str,
        strategy_version: str,
        evidence_version: str,
        limit: int | None = None,
        exclude_command_id: str = "",
    ) -> list[dict[str, Any]]:
        """Return unresolved commands from exactly one execution partition."""

        normalized_mode = _maker_mode(mode)
        strategy = _required_text(strategy_version, "strategy_version")
        evidence = _required_text(evidence_version, "evidence_version")
        if limit is not None and (isinstance(limit, bool) or limit <= 0):
            raise ValueError("limit must be a positive integer")
        marks = ",".join("?" for _ in _UNRESOLVED_COMMAND_STATUSES)
        sql = (
            "SELECT c.* FROM maker_execution_command c "
            "JOIN maker_order_decision d ON d.decision_id=c.decision_id "
            f"WHERE c.status IN ({marks}) AND d.mode=? "
            "AND d.strategy_version=? AND d.evidence_version=? "
        )
        params: list[Any] = [
            *_UNRESOLVED_COMMAND_STATUSES,
            normalized_mode.value,
            strategy,
            evidence,
        ]
        if exclude_command_id:
            sql += "AND c.command_id<>? "
            params.append(str(exclude_command_id))
        sql += "ORDER BY c.created_at,c.command_id"
        if limit is not None:
            sql += " LIMIT ?"
            params.append(int(limit))
        conn = self.db.connect_read_only()
        try:
            return [dict(row) for row in conn.execute(sql, params)]
        finally:
            conn.close()

    def latest_decision_signature(self, order_id: str) -> tuple[str, str] | None:
        """Return the last persisted action/reason transition for one order."""

        conn = self.db.connect_read_only()
        try:
            row = conn.execute(
                """SELECT action,reason FROM maker_order_decision
                     WHERE order_id=? ORDER BY observed_at DESC,decision_id DESC LIMIT 1""",
                (_required_text(order_id, "order_id"),),
            ).fetchone()
            return (str(row["action"]), str(row["reason"])) if row is not None else None
        finally:
            conn.close()

    def command(self, command_id: str) -> dict[str, Any] | None:
        conn = self.db.connect_read_only()
        try:
            row = conn.execute(
                "SELECT * FROM maker_execution_command WHERE command_id=?",
                (command_id,),
            ).fetchone()
            return dict(row) if row is not None else None
        finally:
            conn.close()
