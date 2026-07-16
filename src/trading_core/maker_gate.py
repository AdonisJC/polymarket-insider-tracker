"""Fail-closed live gate shared by all maker order submissions."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
import json
import os
from typing import Mapping

from .contracts import LIVE_BLOCKING_POSITION_STATUSES, iso_utc, parse_utc, utc_now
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
        data_quality_version: str = "maker-feed-v4",
        environment: Mapping[str, str] | None = None,
        max_arm_ttl_seconds: int = 3600,
    ):
        self.db = db
        self.strategy_version = strategy_version
        self.data_quality_version = data_quality_version
        self.environment = environment if environment is not None else os.environ
        self.max_arm_ttl_seconds = max(1, int(max_arm_ttl_seconds))

    def evaluate(self, amount_usdc: float, now: datetime | None = None) -> MakerGateDecision:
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
                    f"maker-forward-event-v4:{self.data_quality_version}",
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
                    (SELECT COUNT(*) FROM root_position WHERE status IN ({placeholders})) positions,
                    (SELECT COUNT(*) FROM account_snapshot WHERE observed_at>=?) fresh_truth""",
                (*statuses, iso_utc(now - timedelta(seconds=600))),
            ).fetchone()
            if int(blockers["breaks"]) or int(blockers["unknowns"]) or int(blockers["positions"]):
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
