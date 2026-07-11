"""Immutable intents, double live gating, book preflight and idempotent orders."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Mapping, Optional, Protocol

from .contracts import (
    ExecutionMode,
    IntentStatus,
    TradeIntent,
    LIVE_BLOCKING_POSITION_STATUSES,
    iso_utc,
    parse_utc,
    stable_id,
    stable_json,
)
from .database import TradingCoreDB
from .coverage_policy import required_projection_status


class ExecutionBlocked(ValueError):
    """Fail-closed execution rejection."""


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True, slots=True)
class BookLevel:
    price: float
    shares: float


@dataclass(frozen=True, slots=True)
class PreflightResult:
    allowed: bool
    reason: str
    best_price: float = 0.0
    vwap: float = 0.0
    worst_price: float = 0.0
    executable_shares: float = 0.0
    executable_notional_usdc: float = 0.0
    slippage_bps: float = 0.0


class OrderBookPreflight:
    """Walk actual executable levels; reference prices are never sufficient."""

    def evaluate(
        self,
        intent: TradeIntent,
        levels: Iterable[BookLevel],
        *,
        requested_sell_shares: Optional[float] = None,
    ) -> PreflightResult:
        side = intent.side
        clean = [row for row in levels if 0 < row.price < 1 and row.shares > 0]
        clean.sort(key=lambda row: row.price, reverse=(side == "SELL"))
        if not clean:
            return PreflightResult(False, "executable order book is empty")
        best = clean[0].price

        filled = notional = 0.0
        worst = 0.0
        if side == "BUY":
            remaining_usdc = intent.amount_usdc
            for level in clean:
                if remaining_usdc <= 1e-12:
                    break
                take_shares = min(level.shares, remaining_usdc / level.price)
                take_usdc = take_shares * level.price
                filled += take_shares
                notional += take_usdc
                remaining_usdc -= take_usdc
                worst = level.price
            complete = remaining_usdc <= 1e-9
        else:
            target = float(requested_sell_shares or intent.metadata.get("requested_shares") or 0.0)
            if target <= 0:
                return PreflightResult(False, "SELL preflight requires immutable requested_shares")
            remaining_shares = target
            for level in clean:
                if remaining_shares <= 1e-12:
                    break
                take_shares = min(level.shares, remaining_shares)
                filled += take_shares
                notional += take_shares * level.price
                remaining_shares -= take_shares
                worst = level.price
            complete = remaining_shares <= 1e-9

        if not complete or filled <= 0:
            return PreflightResult(
                False,
                "insufficient executable depth for a full FOK order",
                best_price=best,
                executable_shares=filled,
                executable_notional_usdc=notional,
            )
        vwap = notional / filled
        if side == "BUY":
            slippage = max(0.0, (vwap - best) / best * 10_000.0)
            price_ok = worst <= intent.max_price + 1e-12
            price_reason = "worst ask exceeds max_price"
        else:
            slippage = max(0.0, (best - vwap) / best * 10_000.0)
            min_price = float(intent.metadata.get("min_price") or 0.0)
            price_ok = min_price <= 0 or worst + 1e-12 >= min_price
            price_reason = "worst bid is below min_price"
        result = PreflightResult(
            True,
            "ok",
            best,
            vwap,
            worst,
            filled,
            notional,
            slippage,
        )
        if not price_ok:
            return replace(result, allowed=False, reason=price_reason)
        if slippage > intent.max_slippage_bps + 1e-9:
            return replace(result, allowed=False, reason="VWAP slippage exceeds max_slippage_bps")
        return result


@dataclass(frozen=True, slots=True)
class LiveGateDecision:
    allowed: bool
    reason: str
    arm_id: str = ""


class DoubleLiveGate:
    """Live requires configuration, evidence admission, clean truth, and an arm."""

    MODE_ENV = "POLYMARKET_CORE_MODE"
    LIVE_ENABLED_ENV = "POLYMARKET_CORE_LIVE_ENABLED"

    def __init__(
        self,
        db: TradingCoreDB,
        environment: Optional[Mapping[str, str]] = None,
        max_arm_ttl_seconds: int = 3600,
    ):
        self.db = db
        self.environment = environment if environment is not None else os.environ
        self.max_arm_ttl_seconds = max(1, int(max_arm_ttl_seconds))

    def evaluate(self, intent: TradeIntent, now: Optional[datetime] = None) -> LiveGateDecision:
        now = now or utc_now()
        configured = str(self.environment.get(self.MODE_ENV, "shadow")).strip().lower()
        if intent.mode is not ExecutionMode.LIVE:
            return LiveGateDecision(True, "non-live intent uses the simulated venue")
        if configured != ExecutionMode.LIVE.value:
            return LiveGateDecision(False, "core mode defaults to shadow and is not live")
        enabled = str(self.environment.get(self.LIVE_ENABLED_ENV, "0")).strip().lower()
        if enabled not in {"1", "true", "yes", "on"}:
            return LiveGateDecision(False, "core live-enabled boundary is off")
        conn = self.db.connect()
        try:
            admission = conn.execute(
                """
                SELECT admission_id FROM admission_run
                 WHERE passed=1 AND mode='shadow' AND model_version=? AND expires_at > ?
                 ORDER BY created_at DESC LIMIT 1
                """,
                (intent.model_version, iso_utc(now)),
            ).fetchone()
            if admission is None:
                return LiveGateDecision(False, "no current passed shadow admission for this model")
            blocking_statuses = tuple(status.value for status in LIVE_BLOCKING_POSITION_STATUSES)
            blockers = conn.execute(
                """
                SELECT
                  (SELECT COUNT(*) FROM reconciliation_break b WHERE status='OPEN'
                    AND NOT EXISTS(SELECT 1 FROM reconciliation_break_resolution r WHERE r.break_id=b.break_id)) AS breaks,
                  (SELECT COUNT(*) FROM core_trade_intent WHERE status='ACK_UNKNOWN') AS unknowns,
                  (SELECT COUNT(*) FROM root_position
                    WHERE status IN ("""
                + ",".join("?" for _ in blocking_statuses)
                + """)) AS unlinked,
                  (SELECT COUNT(*) FROM account_snapshot
                    WHERE observed_at >= ?) AS fresh_truth
                """,
                (*blocking_statuses, iso_utc(now - timedelta(seconds=600))),
            ).fetchone()
            if int(blockers["breaks"]) or int(blockers["unknowns"]) or int(blockers["unlinked"]):
                return LiveGateDecision(False, "account/execution reconciliation is not clean")
            if not all(status.healthy for status in required_projection_status(conn, now)):
                return LiveGateDecision(False, "source coverage is incomplete or stale")
            if not int(blockers["fresh_truth"]):
                return LiveGateDecision(False, "external account truth is stale or missing")
            row = conn.execute(
                """
                SELECT * FROM live_arm
                 WHERE revoked_at IS NULL AND expires_at > ?
                 ORDER BY issued_at DESC LIMIT 1
                """,
                (iso_utc(now),),
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            return LiveGateDecision(False, "no unexpired database live arm")
        issued_at = parse_utc(str(row["issued_at"]))
        expires_at = parse_utc(str(row["expires_at"]))
        if issued_at > now or (expires_at - issued_at).total_seconds() > self.max_arm_ttl_seconds:
            return LiveGateDecision(False, "database live arm is not short-lived")
        if intent.amount_usdc > float(row["max_order_usdc"]) + 1e-9:
            return LiveGateDecision(False, "intent exceeds database arm order cap")
        if float(row["consumed_usdc"]) + intent.amount_usdc > float(row["max_total_usdc"]) + 1e-9:
            return LiveGateDecision(False, "database arm total budget is exhausted")
        return LiveGateDecision(True, "double live gate passed", str(row["arm_id"]))

    def consume_arm_budget(self, arm_id: str, amount_usdc: float, now: Optional[datetime] = None) -> None:
        """Atomically charge live authorization before the network side effect."""
        now = now or utc_now()
        with self.db.transaction(immediate=True) as conn:
            updated = conn.execute(
                """
                UPDATE live_arm
                   SET consumed_usdc = consumed_usdc + ?
                 WHERE arm_id=? AND revoked_at IS NULL AND expires_at > ?
                   AND consumed_usdc + ? <= max_total_usdc
                   AND ? <= max_order_usdc
                """,
                (amount_usdc, arm_id, iso_utc(now), amount_usdc, amount_usdc),
            )
            if updated.rowcount != 1:
                raise ExecutionBlocked("database live arm changed before submission")


INTENT_TRANSITIONS = {
    IntentStatus.PROPOSED: frozenset({IntentStatus.RISK_RESERVED, IntentStatus.REJECTED, IntentStatus.EXPIRED}),
    IntentStatus.RISK_RESERVED: frozenset({IntentStatus.PREFLIGHT_OK, IntentStatus.REJECTED, IntentStatus.EXPIRED}),
    IntentStatus.PREFLIGHT_OK: frozenset({IntentStatus.SUBMITTING, IntentStatus.REJECTED, IntentStatus.EXPIRED}),
    IntentStatus.SUBMITTING: frozenset(
        {IntentStatus.RESTING, IntentStatus.ACKNOWLEDGED, IntentStatus.ACK_UNKNOWN, IntentStatus.PARTIAL, IntentStatus.FILLED, IntentStatus.REJECTED}
    ),
    IntentStatus.RESTING: frozenset(
        {IntentStatus.PARTIAL, IntentStatus.FILLED, IntentStatus.CANCELED, IntentStatus.ACK_UNKNOWN, IntentStatus.REJECTED}
    ),
    IntentStatus.ACKNOWLEDGED: frozenset(
        {IntentStatus.PARTIAL, IntentStatus.FILLED, IntentStatus.ACK_UNKNOWN, IntentStatus.CANCELED, IntentStatus.REJECTED}
    ),
    IntentStatus.ACK_UNKNOWN: frozenset(
        {IntentStatus.ACKNOWLEDGED, IntentStatus.PARTIAL, IntentStatus.FILLED, IntentStatus.CANCELED, IntentStatus.REJECTED, IntentStatus.RECONCILED}
    ),
    IntentStatus.PARTIAL: frozenset({IntentStatus.FILLED, IntentStatus.CANCELED, IntentStatus.ACK_UNKNOWN, IntentStatus.RECONCILED}),
    IntentStatus.FILLED: frozenset({IntentStatus.RECONCILED}),
    IntentStatus.REJECTED: frozenset(),
    IntentStatus.CANCELED: frozenset({IntentStatus.RECONCILED}),
    IntentStatus.EXPIRED: frozenset(),
    IntentStatus.RECONCILED: frozenset(),
}


class IntentStore:
    """Persist immutable economics and append-only state transitions."""

    def __init__(self, db: TradingCoreDB):
        self.db = db

    def create(self, intent: TradeIntent) -> TradeIntent:
        payload = self._payload(intent)
        with self.db.transaction(immediate=True) as conn:
            existing = conn.execute(
                "SELECT payload_json FROM core_trade_intent WHERE idempotency_key=?",
                (intent.idempotency_key,),
            ).fetchone()
            if existing is not None:
                persisted = self._from_payload(json.loads(existing["payload_json"]))
                if self._economic_payload(persisted) != self._economic_payload(intent):
                    raise ExecutionBlocked("idempotency key reused with different immutable economics")
                return self.get(persisted.intent_id, conn=conn)
            conn.execute(
                """
                INSERT INTO core_trade_intent(
                    intent_id, signal_id, reservation_id, idempotency_key, mode,
                    status, market_id, token_id, event_cluster_id, created_at,
                    expires_at, payload_json
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    intent.intent_id,
                    intent.signal_id,
                    intent.risk_reservation_id,
                    intent.idempotency_key,
                    intent.mode.value,
                    intent.status.value,
                    intent.market_id,
                    intent.token_id,
                    intent.event_cluster_id,
                    iso_utc(intent.created_at),
                    iso_utc(intent.expires_at),
                    stable_json(payload),
                ),
            )
            conn.execute(
                """
                INSERT INTO intent_transition(intent_id,from_status,to_status,occurred_at,reason,details_json)
                VALUES(?,NULL,?,?,?,'{}')
                """,
                (intent.intent_id, intent.status.value, iso_utc(intent.created_at), "immutable intent created"),
            )
        return intent

    def get(self, intent_id: str, *, conn=None) -> TradeIntent:
        owns = conn is None
        conn = conn or self.db.connect()
        try:
            row = conn.execute(
                "SELECT status,payload_json FROM core_trade_intent WHERE intent_id=?",
                (intent_id,),
            ).fetchone()
            if row is None:
                raise ExecutionBlocked("intent does not exist")
            base = self._from_payload(json.loads(row["payload_json"]))
            return replace(base, status=IntentStatus(str(row["status"])))
        finally:
            if owns:
                conn.close()

    def transition(self, intent_id: str, target: IntentStatus, reason: str, details: Optional[Mapping[str, Any]] = None) -> TradeIntent:
        with self.db.transaction(immediate=True) as conn:
            current = self.get(intent_id, conn=conn)
            if current.status is target:
                return current
            if target not in INTENT_TRANSITIONS.get(current.status, frozenset()):
                raise ExecutionBlocked(f"invalid intent transition {current.status.value} -> {target.value}")
            updated = conn.execute(
                "UPDATE core_trade_intent SET status=? WHERE intent_id=? AND status=?",
                (target.value, intent_id, current.status.value),
            )
            if updated.rowcount != 1:
                raise ExecutionBlocked("intent state changed concurrently")
            conn.execute(
                """
                INSERT INTO intent_transition(intent_id,from_status,to_status,occurred_at,reason,details_json)
                VALUES(?,?,?,?,?,?)
                """,
                (
                    intent_id,
                    current.status.value,
                    target.value,
                    iso_utc(utc_now()),
                    reason,
                    stable_json(dict(details or {})),
                ),
            )
            return replace(current, status=target)

    def assert_active_reservation(self, intent: TradeIntent, now: datetime) -> None:
        conn = self.db.connect()
        try:
            row = conn.execute(
                """
                SELECT signal_id,amount_usdc,max_loss_usdc,status,expires_at
                  FROM risk_reservation WHERE reservation_id=?
                """,
                (intent.risk_reservation_id,),
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            raise ExecutionBlocked("risk reservation does not exist")
        if str(row["signal_id"]) != intent.signal_id:
            raise ExecutionBlocked("risk reservation belongs to another signal")
        if str(row["status"]) != "ACTIVE" or parse_utc(str(row["expires_at"])) <= now:
            raise ExecutionBlocked("risk reservation is inactive or expired")
        if abs(float(row["amount_usdc"]) - intent.amount_usdc) > 1e-9:
            raise ExecutionBlocked("intent amount differs from reserved cash")
        if abs(float(row["max_loss_usdc"]) - intent.max_loss_usdc) > 1e-9:
            raise ExecutionBlocked("intent loss differs from reserved loss")

    @staticmethod
    def _payload(intent: TradeIntent) -> Mapping[str, Any]:
        return {
            "intent_id": intent.intent_id,
            "signal_id": intent.signal_id,
            "risk_reservation_id": intent.risk_reservation_id,
            "idempotency_key": intent.idempotency_key,
            "mode": intent.mode.value,
            "market_id": intent.market_id,
            "token_id": intent.token_id,
            "outcome": intent.outcome,
            "side": intent.side,
            "amount_usdc": intent.amount_usdc,
            "max_price": intent.max_price,
            "max_slippage_bps": intent.max_slippage_bps,
            "max_loss_usdc": intent.max_loss_usdc,
            "created_at": iso_utc(intent.created_at),
            "expires_at": iso_utc(intent.expires_at),
            "model_version": intent.model_version,
            "decision_snapshot_id": intent.decision_snapshot_id,
            "event_cluster_id": intent.event_cluster_id,
            "metadata": dict(intent.metadata),
        }

    @classmethod
    def _from_payload(cls, value: Mapping[str, Any]) -> TradeIntent:
        return TradeIntent(
            intent_id=str(value["intent_id"]),
            signal_id=str(value["signal_id"]),
            risk_reservation_id=str(value["risk_reservation_id"]),
            idempotency_key=str(value["idempotency_key"]),
            mode=ExecutionMode(str(value["mode"])),
            market_id=str(value["market_id"]),
            token_id=str(value["token_id"]),
            outcome=str(value["outcome"]),
            side=str(value["side"]),
            amount_usdc=float(value["amount_usdc"]),
            max_price=float(value["max_price"]),
            max_slippage_bps=int(value["max_slippage_bps"]),
            max_loss_usdc=float(value["max_loss_usdc"]),
            created_at=parse_utc(str(value["created_at"])),
            expires_at=parse_utc(str(value["expires_at"])),
            model_version=str(value["model_version"]),
            decision_snapshot_id=str(value["decision_snapshot_id"]),
            event_cluster_id=str(value.get("event_cluster_id") or ""),
            metadata=dict(value.get("metadata") or {}),
        )

    @classmethod
    def _economic_payload(cls, intent: TradeIntent) -> str:
        return stable_json(cls._payload(replace(intent, status=IntentStatus.PROPOSED)))


class ExecutionVenue(Protocol):
    def submit_fok(self, intent: TradeIntent, preflight: PreflightResult, attempt_id: str) -> Mapping[str, Any]: ...


class ExecutionService:
    """No blind retry: submission ambiguity is durably ACK_UNKNOWN."""

    def __init__(self, store: IntentStore, gate: DoubleLiveGate, preflight: OrderBookPreflight, venue: ExecutionVenue):
        self.store = store
        self.gate = gate
        self.preflight = preflight
        self.venue = venue

    def submit(self, intent: TradeIntent, levels: Iterable[BookLevel], now: Optional[datetime] = None) -> TradeIntent:
        now = now or utc_now()
        current = self.store.create(intent)
        if current.status in {
            IntentStatus.SUBMITTING,
            IntentStatus.ACKNOWLEDGED,
            IntentStatus.ACK_UNKNOWN,
            IntentStatus.PARTIAL,
            IntentStatus.FILLED,
            IntentStatus.RECONCILED,
        }:
            return current
        if current.status in {IntentStatus.REJECTED, IntentStatus.CANCELED, IntentStatus.EXPIRED}:
            return current
        if current.expires_at <= now:
            return self.store.transition(current.intent_id, IntentStatus.EXPIRED, "intent expired")
        gate = self.gate.evaluate(current, now)
        if not gate.allowed:
            raise ExecutionBlocked(gate.reason)
        self.store.assert_active_reservation(current, now)
        if current.status is IntentStatus.PROPOSED:
            current = self.store.transition(current.intent_id, IntentStatus.RISK_RESERVED, "risk reservation linked")
        checked = self.preflight.evaluate(current, levels)
        if not checked.allowed:
            return self.store.transition(current.intent_id, IntentStatus.REJECTED, checked.reason)
        if current.status is IntentStatus.RISK_RESERVED:
            current = self.store.transition(
                current.intent_id,
                IntentStatus.PREFLIGHT_OK,
                "executable order book accepted",
                details={"vwap": checked.vwap, "worst_price": checked.worst_price, "slippage_bps": checked.slippage_bps},
            )
        attempt_id = stable_id("attempt", {"intent_id": current.intent_id, "idempotency_key": current.idempotency_key})
        current = self.store.transition(current.intent_id, IntentStatus.SUBMITTING, "venue submission started", {"attempt_id": attempt_id})
        if current.mode is ExecutionMode.LIVE:
            try:
                self.gate.consume_arm_budget(gate.arm_id, current.amount_usdc, now)
            except ExecutionBlocked as exc:
                return self.store.transition(current.intent_id, IntentStatus.REJECTED, str(exc))
        try:
            response = self.venue.submit_fok(current, checked, attempt_id)
        except Exception as exc:
            return self.store.transition(current.intent_id, IntentStatus.ACK_UNKNOWN, str(exc), {"attempt_id": attempt_id})
        raw_status = str(response.get("status") or "ACKNOWLEDGED").upper()
        target = {
            "ACKNOWLEDGED": IntentStatus.ACKNOWLEDGED,
            "PARTIAL": IntentStatus.PARTIAL,
            "PARTIALLY_FILLED": IntentStatus.PARTIAL,
            "FILLED": IntentStatus.FILLED,
            "REJECTED": IntentStatus.REJECTED,
        }.get(raw_status, IntentStatus.ACK_UNKNOWN)
        return self.store.transition(
            current.intent_id,
            target,
            "venue response recorded",
            {"attempt_id": attempt_id, "exchange_order_id": str(response.get("order_id") or response.get("orderID") or "")},
        )
