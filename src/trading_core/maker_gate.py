"""Fail-closed live gate shared by all maker order submissions."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
import json
import os
from typing import Mapping

from .contracts import LIVE_BLOCKING_POSITION_STATUSES, iso_utc, parse_utc, stable_id, utc_now
from .coverage_policy import required_projection_status
from .database import TradingCoreDB
from .sqlite_runtime import runtime_report


@dataclass(frozen=True, slots=True)
class MakerGateDecision:
    allowed: bool
    reason: str
    arm_id: str = ""


class MakerLiveGate:
    def __init__(
        self,
        db: TradingCoreDB,
        strategy_version: str,
        data_quality_version: str = "maker-feed-v5",
        environment: Mapping[str, str] | None = None,
        max_arm_ttl_seconds: int = 3600,
    ):
        self.db = db
        self.strategy_version = strategy_version
        self.data_quality_version = data_quality_version
        self.environment = environment if environment is not None else os.environ
        self.max_arm_ttl_seconds = max(1, int(max_arm_ttl_seconds))

    def evaluate(
        self,
        amount_usdc: float,
        now: datetime | None = None,
        *,
        exclude_command_id: str = "",
    ) -> MakerGateDecision:
        now = now or utc_now()
        if str(self.environment.get("POLYMARKET_CORE_MODE", "shadow")).lower() != "live":
            return MakerGateDecision(False, "maker core is not configured for live mode")
        if str(self.environment.get("POLYMARKET_CORE_LIVE_ENABLED", "0")).lower() not in {"1", "true", "yes", "on"}:
            return MakerGateDecision(False, "global live boundary is disabled")
        if str(self.environment.get("POLYMARKET_CORE_MAKER_LIVE_READY", "0")).lower() not in {"1", "true", "yes", "on"}:
            return MakerGateDecision(False, "maker-specific live boundary is disabled")
        sqlite_runtime = runtime_report()
        if not sqlite_runtime["wal_reset_safe"]:
            return MakerGateDecision(
                False,
                f"SQLite {sqlite_runtime['version']} lacks the required WAL-reset safety fix",
            )
        conn = self.db.connect()
        try:
            admission = conn.execute(
                """SELECT admission_id FROM admission_run
                     WHERE mode='shadow' AND passed=1 AND model_version=?
                       AND feature_version=? AND expires_at>?
                     ORDER BY created_at DESC LIMIT 1""",
                (
                    self.strategy_version,
                    f"maker-forward-event-v5:{self.data_quality_version}",
                    iso_utc(now),
                ),
            ).fetchone()
            if admission is None:
                return MakerGateDecision(False, "no current passed maker shadow admission")
            statuses = tuple(value.value for value in LIVE_BLOCKING_POSITION_STATUSES)
            placeholders = ",".join("?" for _ in statuses)
            blockers = conn.execute(
                f"""SELECT
                    (SELECT COUNT(*) FROM reconciliation_break b WHERE b.status='OPEN'
                      AND NOT EXISTS(SELECT 1 FROM reconciliation_break_resolution r WHERE r.break_id=b.break_id)) breaks,
                    (SELECT COUNT(*) FROM maker_order WHERE mode='live' AND status='ACK_UNKNOWN') unknowns,
                    (SELECT COUNT(*) FROM maker_order WHERE mode='live'
                      AND status IN ('PENDING','RESTING','PARTIAL','CANCEL_PENDING','ACK_UNKNOWN')
                      AND (strategy_version<>? OR data_quality_version<>?)) stale_generation_orders,
                    (SELECT COUNT(*) FROM root_position WHERE status IN ({placeholders})) positions,
                    (SELECT COUNT(*) FROM account_snapshot WHERE observed_at>=?) fresh_truth,
                    (SELECT COUNT(*) FROM maker_execution_command c
                      JOIN maker_order_decision d ON d.decision_id=c.decision_id
                     WHERE c.status IN ('PENDING','DISPATCHING','UNKNOWN')
                       AND d.mode='live' AND c.command_id<>?) unresolved_commands""",
                (
                    self.strategy_version,
                    self.data_quality_version,
                    *statuses,
                    iso_utc(now - timedelta(seconds=600)),
                    str(exclude_command_id or ""),
                ),
            ).fetchone()
            if (
                int(blockers["breaks"])
                or int(blockers["unknowns"])
                or int(blockers["stale_generation_orders"])
                or int(blockers["positions"])
                or int(blockers["unresolved_commands"])
            ):
                return MakerGateDecision(False, "account, position, or maker reconciliation is not clean")
            if not int(blockers["fresh_truth"]):
                return MakerGateDecision(False, "account truth is stale")
            geoblock = conn.execute(
                """SELECT complete,checked_at,details_json FROM source_watermark
                     WHERE source='polymarket_geoblock' AND stream='trading_egress'"""
            ).fetchone()
            if geoblock is None or parse_utc(str(geoblock["checked_at"])) < now - timedelta(minutes=10):
                return MakerGateDecision(False, "Polymarket trading-egress eligibility is stale")
            try:
                geoblock_details = json.loads(str(geoblock["details_json"] or "{}"))
            except json.JSONDecodeError:
                return MakerGateDecision(False, "Polymarket trading-egress eligibility is malformed")
            if not int(geoblock["complete"]) or bool(geoblock_details.get("blocked", True)):
                return MakerGateDecision(False, "Polymarket blocks opening orders from this trading egress")
            capital = conn.execute(
                """SELECT
                    (SELECT cash_usdc FROM account_snapshot ORDER BY observed_at DESC LIMIT 1) cash,
                    (SELECT COALESCE(SUM(price*(size-filled_size)),0) FROM maker_order
                      WHERE mode='live' AND side='BUY'
                        AND status IN ('PENDING','RESTING','PARTIAL','CANCEL_PENDING','ACK_UNKNOWN')) reserved"""
            ).fetchone()
            if amount_usdc > float(capital["cash"] or 0) - float(capital["reserved"] or 0) + 1e-9:
                return MakerGateDecision(False, "confirmed free cash is insufficient")
            if not all(status.healthy for status in required_projection_status(conn, now)):
                return MakerGateDecision(False, "required source coverage is stale or incomplete")
            user_stream = conn.execute(
                """SELECT complete,checked_at FROM source_watermark
                     WHERE source='clob_user_ws' AND stream='maker'"""
            ).fetchone()
            if (
                user_stream is None
                or not int(user_stream["complete"])
                or parse_utc(str(user_stream["checked_at"])) < now - timedelta(seconds=30)
            ):
                return MakerGateDecision(False, "authenticated maker user stream is not fresh")
            arm = conn.execute(
                """SELECT * FROM live_arm WHERE revoked_at IS NULL AND expires_at>?
                     ORDER BY issued_at DESC LIMIT 1""",
                (iso_utc(now),),
            ).fetchone()
        finally:
            conn.close()
        if arm is None:
            return MakerGateDecision(False, "no unexpired database live arm")
        if parse_utc(str(arm["issued_at"])) > now:
            return MakerGateDecision(False, "live arm starts in the future")
        if (parse_utc(str(arm["expires_at"])) - parse_utc(str(arm["issued_at"]))).total_seconds() > self.max_arm_ttl_seconds:
            return MakerGateDecision(False, "live arm duration exceeds policy")
        remaining = float(arm["max_total_usdc"]) - float(arm["consumed_usdc"])
        if amount_usdc > float(arm["max_order_usdc"]) + 1e-9 or amount_usdc > remaining + 1e-9:
            return MakerGateDecision(False, "live arm budget is insufficient")
        return MakerGateDecision(True, "maker live gates passed", str(arm["arm_id"]))

    def consume(self, arm_id: str, amount_usdc: float, now: datetime | None = None) -> None:
        now = now or utc_now()
        with self.db.transaction() as conn:
            changed = conn.execute(
                """UPDATE live_arm SET consumed_usdc=consumed_usdc+?
                     WHERE arm_id=? AND revoked_at IS NULL AND expires_at>?
                       AND consumed_usdc+?<=max_total_usdc AND ?>0 AND ?<=max_order_usdc""",
                (amount_usdc, arm_id, iso_utc(now), amount_usdc, amount_usdc, amount_usdc),
            )
            if changed.rowcount != 1:
                raise RuntimeError("live arm budget changed concurrently")

    def reserve(
        self,
        arm_id: str,
        order_id: str,
        amount_usdc: float,
        now: datetime | None = None,
    ) -> str:
        """Atomically reserve arm budget for one prepared Live order."""

        now = now or utc_now()
        amount = float(amount_usdc)
        if amount <= 0:
            raise ValueError("live arm reservation amount must be positive")
        reservation_id = stable_id("maker_live_arm_reservation", {
            "arm_id": arm_id, "order_id": order_id,
        })
        with self.db.transaction() as conn:
            existing = conn.execute(
                "SELECT * FROM maker_live_arm_reservation WHERE reservation_id=?",
                (reservation_id,),
            ).fetchone()
            if existing is not None:
                if (
                    str(existing["arm_id"]) != arm_id
                    or str(existing["order_id"]) != order_id
                    or abs(float(existing["amount_usdc"]) - amount) > 1e-9
                ):
                    raise RuntimeError("live arm reservation identity conflict")
                return reservation_id
            order = conn.execute(
                "SELECT mode FROM maker_order WHERE order_id=?", (order_id,),
            ).fetchone()
            if order is None or str(order["mode"]) != "live":
                raise ValueError("live arm reservations require a prepared Live order")
            changed = conn.execute(
                """UPDATE live_arm SET consumed_usdc=consumed_usdc+?
                     WHERE arm_id=? AND revoked_at IS NULL AND expires_at>?
                       AND consumed_usdc+?<=max_total_usdc
                       AND ?<=max_order_usdc""",
                (amount, arm_id, iso_utc(now), amount, amount),
            )
            if changed.rowcount != 1:
                raise RuntimeError("live arm budget changed concurrently")
            timestamp = iso_utc(now)
            conn.execute(
                """INSERT INTO maker_live_arm_reservation(
                       reservation_id,arm_id,order_id,amount_usdc,status,
                       created_at,updated_at,reason
                   ) VALUES(?,?,?,?,'RESERVED',?,?,'')""",
                (reservation_id, arm_id, order_id, amount, timestamp, timestamp),
            )
        return reservation_id

    def finalize_reservation(
        self, reservation_id: str, now: datetime | None = None,
    ) -> None:
        with self.db.transaction() as conn:
            changed = conn.execute(
                """UPDATE maker_live_arm_reservation
                      SET status='CONSUMED',updated_at=?
                    WHERE reservation_id=? AND status='RESERVED'""",
                (iso_utc(now or utc_now()), reservation_id),
            )
            if changed.rowcount != 1:
                row = conn.execute(
                    "SELECT status FROM maker_live_arm_reservation WHERE reservation_id=?",
                    (reservation_id,),
                ).fetchone()
                if row is None or str(row["status"]) != "CONSUMED":
                    raise RuntimeError("live arm reservation cannot be finalized")

    def release_reservation(
        self,
        *,
        reservation_id: str = "",
        order_id: str = "",
        reason: str,
        now: datetime | None = None,
    ) -> bool:
        """Release an undispatched/rejected reservation and return its budget."""

        if not reservation_id and not order_id:
            raise ValueError("reservation_id or order_id is required")
        selector = "reservation_id=?" if reservation_id else "order_id=?"
        value = reservation_id or order_id
        timestamp = iso_utc(now or utc_now())
        with self.db.transaction() as conn:
            row = conn.execute(
                f"SELECT * FROM maker_live_arm_reservation WHERE {selector}", (value,),
            ).fetchone()
            if row is None or str(row["status"]) == "RELEASED":
                return False
            if str(row["status"]) != "RESERVED":
                raise RuntimeError("consumed live arm reservation cannot be released")
            changed = conn.execute(
                """UPDATE live_arm SET consumed_usdc=consumed_usdc-?
                     WHERE arm_id=? AND consumed_usdc>=?""",
                (float(row["amount_usdc"]), str(row["arm_id"]), float(row["amount_usdc"])),
            )
            if changed.rowcount != 1:
                raise RuntimeError("live arm budget could not be released atomically")
            conn.execute(
                """UPDATE maker_live_arm_reservation
                      SET status='RELEASED',updated_at=?,reason=?
                    WHERE reservation_id=? AND status='RESERVED'""",
                (timestamp, reason[:1000], str(row["reservation_id"])),
            )
        return True
