"""Fill-driven positions, external quarantine, exits and redemption."""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Any, Mapping, Optional

from .contracts import ExecutionMode, Fill, PositionStatus, iso_utc, parse_utc, stable_id, stable_json
from .database import TradingCoreDB


class LifecycleViolation(ValueError):
    """A position transition would violate the fill-driven lifecycle."""


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


POSITION_TRANSITIONS = {
    PositionStatus.OPEN: frozenset(
        {PositionStatus.EXIT_PLANNED, PositionStatus.REDEEMABLE, PositionStatus.RECONCILE_REQUIRED}
    ),
    PositionStatus.EXIT_PLANNED: frozenset(
        {PositionStatus.EXIT_SUBMITTING, PositionStatus.OPEN, PositionStatus.QUARANTINED_EXIT_ONLY}
    ),
    PositionStatus.EXIT_SUBMITTING: frozenset(
        {PositionStatus.OPEN, PositionStatus.CLOSED, PositionStatus.QUARANTINED_EXIT_ONLY, PositionStatus.RECONCILE_REQUIRED}
    ),
    PositionStatus.EXTERNAL_UNLINKED: frozenset(
        {PositionStatus.QUARANTINED_EXIT_ONLY, PositionStatus.REDEEMABLE, PositionStatus.RECONCILE_REQUIRED}
    ),
    PositionStatus.QUARANTINED_EXIT_ONLY: frozenset(
        {PositionStatus.EXIT_PLANNED, PositionStatus.REDEEMABLE, PositionStatus.RECONCILE_REQUIRED}
    ),
    PositionStatus.RECONCILE_REQUIRED: frozenset(
        {PositionStatus.OPEN, PositionStatus.QUARANTINED_EXIT_ONLY, PositionStatus.REDEEMABLE, PositionStatus.CLOSED}
    ),
    PositionStatus.REDEEMABLE: frozenset({PositionStatus.REDEEMING}),
    PositionStatus.REDEEMING: frozenset(
        {PositionStatus.REDEEMABLE, PositionStatus.SETTLED, PositionStatus.RECONCILE_REQUIRED}
    ),
    PositionStatus.CLOSED: frozenset(),
    PositionStatus.SETTLED: frozenset(),
    PositionStatus.CENSORED: frozenset(),
}


@dataclass(frozen=True, slots=True)
class PositionView:
    root_position_id: str
    strategy_version: str
    mode: ExecutionMode
    market_id: str
    token_id: str
    event_cluster_id: str
    status: PositionStatus
    opened_at: Optional[datetime]
    closed_at: Optional[datetime]
    shares: float
    cost_basis_usdc: float
    realized_pnl_usdc: float
    updated_at: datetime


class PositionLifecycleService:
    """Project account state only from confirmed fills or explicit snapshots."""

    def __init__(self, db: TradingCoreDB):
        self.db = db

    def apply_fill(
        self,
        fill: Fill,
        *,
        strategy_version: str,
        mode: ExecutionMode,
        event_cluster_id: str,
    ) -> PositionView:
        position_id = stable_id(
            "position",
            {
                "strategy_version": strategy_version,
                "mode": mode.value,
                "market_id": fill.market_id,
                "token_id": fill.token_id,
                "event_cluster_id": event_cluster_id,
            },
        )
        with self.db.transaction(immediate=True) as conn:
            duplicate = conn.execute("SELECT 1 FROM core_fill WHERE fill_id=?", (fill.fill_id,)).fetchone()
            if duplicate is not None:
                linked = conn.execute(
                    "SELECT root_position_id FROM position_event WHERE external_ref=? LIMIT 1",
                    (fill.fill_id,),
                ).fetchone()
                if linked is None:
                    raise LifecycleViolation("duplicate fill exists without a position projection")
                return self._get(str(linked["root_position_id"]), conn)
            intent = conn.execute(
                "SELECT reservation_id,market_id,token_id,payload_json FROM core_trade_intent WHERE intent_id=?",
                (fill.intent_id,),
            ).fetchone()
            if intent is None:
                raise LifecycleViolation("confirmed fill is not linked to an immutable intent")
            intent_payload = json.loads(str(intent["payload_json"]))
            if str(intent["market_id"]) != fill.market_id or str(intent["token_id"]) != fill.token_id:
                raise LifecycleViolation("fill market/token differs from immutable intent")
            if str(intent_payload.get("side") or "") != fill.side:
                raise LifecycleViolation("fill side differs from immutable intent")

            current_row = conn.execute(
                "SELECT * FROM root_position WHERE root_position_id=?",
                (position_id,),
            ).fetchone()
            current = self._from_row(current_row) if current_row is not None else None
            if fill.side == "BUY":
                updated = self._apply_buy(current, position_id, fill, strategy_version, mode, event_cluster_id)
            else:
                updated = self._apply_sell(current, fill)

            conn.execute(
                """
                INSERT INTO core_fill(fill_id,intent_id,order_attempt_id,exchange_order_id,token_id,occurred_at,payload_json)
                VALUES(?,?,?,?,?,?,?)
                """,
                (
                    fill.fill_id,
                    fill.intent_id,
                    fill.order_attempt_id,
                    fill.exchange_order_id,
                    fill.token_id,
                    iso_utc(fill.occurred_at),
                    stable_json(self._fill_payload(fill)),
                ),
            )
            self._upsert_position(conn, updated)
            self._append_event(
                conn,
                updated.root_position_id,
                "ENTRY_FILL" if fill.side == "BUY" else "EXIT_FILL",
                fill.occurred_at,
                fill.fill_id,
                self._fill_payload(fill),
            )
            if fill.side == "BUY":
                conn.execute(
                    "UPDATE risk_reservation SET status='CONSUMED', released_at=NULL WHERE reservation_id=?",
                    (str(intent["reservation_id"]),),
                )
            elif updated.status is PositionStatus.CLOSED:
                self._release_position_reservations(conn, updated)
            return updated

    def import_external_position(
        self,
        *,
        external_ref: str,
        market_id: str,
        token_id: str,
        shares: float,
        cost_basis_usdc: float,
        event_cluster_id: str,
        observed_at: Optional[datetime] = None,
    ) -> PositionView:
        if not external_ref or shares <= 0 or cost_basis_usdc < 0:
            raise LifecycleViolation("invalid external position snapshot")
        observed_at = observed_at or utc_now()
        position_id = stable_id("external_position", {"external_ref": external_ref, "token_id": token_id})
        with self.db.transaction(immediate=True) as conn:
            existing = conn.execute(
                "SELECT * FROM root_position WHERE root_position_id=?",
                (position_id,),
            ).fetchone()
            if existing is not None:
                return self._from_row(existing)
            view = PositionView(
                position_id,
                "external_unlinked",
                ExecutionMode.LIVE,
                market_id,
                token_id,
                event_cluster_id,
                PositionStatus.EXTERNAL_UNLINKED,
                observed_at,
                None,
                shares,
                cost_basis_usdc,
                0.0,
                observed_at,
            )
            self._upsert_position(conn, view)
            self._append_event(conn, position_id, "EXTERNAL_IMPORT", observed_at, external_ref, {})
            return view

    def quarantine_external(self, position_id: str, reason: str) -> PositionView:
        return self.transition(
            position_id,
            PositionStatus.QUARANTINED_EXIT_ONLY,
            "QUARANTINE",
            reason,
        )

    def plan_exit(self, position_id: str, reason: str) -> PositionView:
        return self.transition(position_id, PositionStatus.EXIT_PLANNED, "EXIT_PLANNED", reason)

    def mark_exit_submitting(self, position_id: str, order_attempt_id: str) -> PositionView:
        return self.transition(
            position_id,
            PositionStatus.EXIT_SUBMITTING,
            "EXIT_SUBMITTING",
            "exit order submitted",
            external_ref=order_attempt_id,
        )

    def exit_submission_failed(self, position_id: str, reason: str) -> PositionView:
        current = self.get(position_id)
        target = (
            PositionStatus.QUARANTINED_EXIT_ONLY
            if current.strategy_version == "external_unlinked"
            else PositionStatus.OPEN
        )
        return self.transition(position_id, target, "EXIT_FAILED", reason)

    def mark_redeemable(self, position_id: str, resolution_ref: str) -> PositionView:
        return self.transition(
            position_id,
            PositionStatus.REDEEMABLE,
            "REDEEMABLE",
            "external resolution confirmed",
            external_ref=resolution_ref,
        )

    def begin_redeem(self, position_id: str, redeem_attempt_id: str) -> PositionView:
        return self.transition(
            position_id,
            PositionStatus.REDEEMING,
            "REDEEM_SUBMITTING",
            "redeem submission started",
            external_ref=redeem_attempt_id,
        )

    def redeem_failed(self, position_id: str, reason: str) -> PositionView:
        return self.transition(position_id, PositionStatus.REDEEMABLE, "REDEEM_FAILED", reason)

    def settle_redeem(
        self,
        position_id: str,
        *,
        payout_usdc: float,
        external_ref: str,
        occurred_at: Optional[datetime] = None,
    ) -> PositionView:
        occurred_at = occurred_at or utc_now()
        if payout_usdc < 0:
            raise LifecycleViolation("redeem payout cannot be negative")
        with self.db.transaction(immediate=True) as conn:
            current = self._get(position_id, conn)
            self._assert_transition(current.status, PositionStatus.SETTLED)
            updated = replace(
                current,
                status=PositionStatus.SETTLED,
                closed_at=occurred_at,
                shares=0.0,
                realized_pnl_usdc=current.realized_pnl_usdc + payout_usdc - current.cost_basis_usdc,
                cost_basis_usdc=0.0,
                updated_at=occurred_at,
            )
            self._upsert_position(conn, updated)
            self._append_event(
                conn,
                position_id,
                "REDEEM_SETTLED",
                occurred_at,
                external_ref,
                {"payout_usdc": payout_usdc},
            )
            self._release_position_reservations(conn, updated)
            return updated

    def transition(
        self,
        position_id: str,
        target: PositionStatus,
        event_type: str,
        reason: str,
        *,
        external_ref: str = "",
    ) -> PositionView:
        now = utc_now()
        with self.db.transaction(immediate=True) as conn:
            current = self._get(position_id, conn)
            if current.status is target:
                return current
            self._assert_transition(current.status, target)
            updated = PositionView(
                current.root_position_id,
                current.strategy_version,
                current.mode,
                current.market_id,
                current.token_id,
                current.event_cluster_id,
                target,
                current.opened_at,
                current.closed_at,
                current.shares,
                current.cost_basis_usdc,
                current.realized_pnl_usdc,
                now,
            )
            self._upsert_position(conn, updated)
            self._append_event(conn, position_id, event_type, now, external_ref, {"reason": reason})
            return updated

    def get(self, position_id: str) -> PositionView:
        conn = self.db.connect()
        try:
            return self._get(position_id, conn)
        finally:
            conn.close()

    @staticmethod
    def _apply_buy(
        current: Optional[PositionView],
        position_id: str,
        fill: Fill,
        strategy_version: str,
        mode: ExecutionMode,
        cluster: str,
    ) -> PositionView:
        if current is None:
            return PositionView(
                position_id,
                strategy_version,
                mode,
                fill.market_id,
                fill.token_id,
                cluster,
                PositionStatus.OPEN,
                fill.occurred_at,
                None,
                fill.shares,
                fill.notional_usdc + fill.fee_usdc,
                0.0,
                fill.occurred_at,
            )
        if fill.occurred_at < current.updated_at:
            raise LifecycleViolation("out-of-order BUY fill requires deterministic replay")
        if current.status not in {PositionStatus.OPEN, PositionStatus.RECONCILE_REQUIRED}:
            raise LifecycleViolation(f"BUY fill cannot update {current.status.value} position")
        return PositionView(
            current.root_position_id,
            current.strategy_version,
            current.mode,
            current.market_id,
            current.token_id,
            current.event_cluster_id,
            PositionStatus.OPEN,
            current.opened_at,
            None,
            current.shares + fill.shares,
            current.cost_basis_usdc + fill.notional_usdc + fill.fee_usdc,
            current.realized_pnl_usdc,
            fill.occurred_at,
        )

    @staticmethod
    def _apply_sell(current: Optional[PositionView], fill: Fill) -> PositionView:
        if current is None:
            raise LifecycleViolation("SELL fill has no matching position")
        if fill.occurred_at < current.updated_at:
            raise LifecycleViolation("out-of-order SELL fill requires deterministic replay")
        if current.status not in {
            PositionStatus.OPEN,
            PositionStatus.EXIT_PLANNED,
            PositionStatus.EXIT_SUBMITTING,
            PositionStatus.QUARANTINED_EXIT_ONLY,
            PositionStatus.RECONCILE_REQUIRED,
        }:
            raise LifecycleViolation(f"SELL fill cannot update {current.status.value} position")
        if fill.shares > current.shares + 1e-9:
            raise LifecycleViolation("SELL fill exceeds confirmed position shares")
        average_cost = current.cost_basis_usdc / current.shares if current.shares > 0 else 0.0
        allocated_cost = average_cost * fill.shares
        remaining = max(0.0, current.shares - fill.shares)
        realized = current.realized_pnl_usdc + fill.notional_usdc - fill.fee_usdc - allocated_cost
        closed = remaining <= 1e-9
        next_status = PositionStatus.CLOSED if closed else (
            PositionStatus.QUARANTINED_EXIT_ONLY
            if current.strategy_version == "external_unlinked"
            else PositionStatus.OPEN
        )
        return PositionView(
            current.root_position_id,
            current.strategy_version,
            current.mode,
            current.market_id,
            current.token_id,
            current.event_cluster_id,
            next_status,
            current.opened_at,
            fill.occurred_at if closed else None,
            remaining,
            max(0.0, current.cost_basis_usdc - allocated_cost),
            realized,
            fill.occurred_at,
        )

    @staticmethod
    def _assert_transition(current: PositionStatus, target: PositionStatus) -> None:
        if target not in POSITION_TRANSITIONS.get(current, frozenset()):
            raise LifecycleViolation(f"invalid position transition {current.value} -> {target.value}")

    @staticmethod
    def _fill_payload(fill: Fill) -> Mapping[str, Any]:
        return {
            "fill_id": fill.fill_id,
            "intent_id": fill.intent_id,
            "order_attempt_id": fill.order_attempt_id,
            "exchange_order_id": fill.exchange_order_id,
            "market_id": fill.market_id,
            "token_id": fill.token_id,
            "side": fill.side,
            "shares": fill.shares,
            "price": fill.price,
            "fee_usdc": fill.fee_usdc,
            "occurred_at": iso_utc(fill.occurred_at),
            "tx_hash": fill.tx_hash,
            "external_ref": fill.external_ref,
        }

    @staticmethod
    def _append_event(conn, position_id: str, event_type: str, occurred_at: datetime, external_ref: str, payload: Mapping[str, Any]) -> None:
        event_id = stable_id(
            "position_event",
            {
                "position_id": position_id,
                "event_type": event_type,
                "external_ref": external_ref,
                "occurred_at": iso_utc(occurred_at),
            },
        )
        conn.execute(
            """
            INSERT OR IGNORE INTO position_event(position_event_id,root_position_id,event_type,occurred_at,external_ref,payload_json)
            VALUES(?,?,?,?,?,?)
            """,
            (event_id, position_id, event_type, iso_utc(occurred_at), external_ref, stable_json(dict(payload))),
        )

    @staticmethod
    def _upsert_position(conn, position: PositionView) -> None:
        conn.execute(
            """
            INSERT INTO root_position(
                root_position_id,strategy_version,mode,market_id,token_id,event_cluster_id,
                status,opened_at,closed_at,shares,cost_basis_usdc,realized_pnl_usdc,updated_at
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(root_position_id) DO UPDATE SET
                status=excluded.status, closed_at=excluded.closed_at, shares=excluded.shares,
                cost_basis_usdc=excluded.cost_basis_usdc,
                realized_pnl_usdc=excluded.realized_pnl_usdc, updated_at=excluded.updated_at
            """,
            (
                position.root_position_id,
                position.strategy_version,
                position.mode.value,
                position.market_id,
                position.token_id,
                position.event_cluster_id,
                position.status.value,
                iso_utc(position.opened_at) if position.opened_at else None,
                iso_utc(position.closed_at) if position.closed_at else None,
                position.shares,
                position.cost_basis_usdc,
                position.realized_pnl_usdc,
                iso_utc(position.updated_at),
            ),
        )

    @staticmethod
    def _release_position_reservations(conn, position: PositionView) -> None:
        conn.execute(
            """
            UPDATE risk_reservation SET status='RELEASED', released_at=?
             WHERE status IN ('ACTIVE','CONSUMED') AND reservation_id IN (
                SELECT DISTINCT intent.reservation_id
                  FROM core_trade_intent AS intent
                  JOIN core_fill AS fill ON fill.intent_id = intent.intent_id
                  JOIN position_event AS event ON event.external_ref = fill.fill_id
                 WHERE event.root_position_id=?
             )
            """,
            (iso_utc(position.updated_at), position.root_position_id),
        )

    @classmethod
    def _get(cls, position_id: str, conn) -> PositionView:
        row = conn.execute(
            "SELECT * FROM root_position WHERE root_position_id=?",
            (position_id,),
        ).fetchone()
        if row is None:
            raise LifecycleViolation("position does not exist")
        return cls._from_row(row)

    @staticmethod
    def _from_row(row) -> PositionView:
        return PositionView(
            root_position_id=str(row["root_position_id"]),
            strategy_version=str(row["strategy_version"]),
            mode=ExecutionMode(str(row["mode"])),
            market_id=str(row["market_id"]),
            token_id=str(row["token_id"]),
            event_cluster_id=str(row["event_cluster_id"]),
            status=PositionStatus(str(row["status"])),
            opened_at=parse_utc(str(row["opened_at"])) if row["opened_at"] else None,
            closed_at=parse_utc(str(row["closed_at"])) if row["closed_at"] else None,
            shares=float(row["shares"]),
            cost_basis_usdc=float(row["cost_basis_usdc"]),
            realized_pnl_usdc=float(row["realized_pnl_usdc"] or 0.0),
            updated_at=parse_utc(str(row["updated_at"])),
        )
