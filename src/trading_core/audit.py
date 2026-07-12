"""Second-pass invariant audit for runtime state and release gates."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Mapping

from .contracts import LIVE_BLOCKING_POSITION_STATUSES, iso_utc, utc_now
from .coverage_policy import REQUIRED_PROJECTIONS, required_projection_status
from .database import TradingCoreDB
from .sqlite_runtime import runtime_report


@dataclass(frozen=True, slots=True)
class AuditCheck:
    name: str
    passed: bool
    value: Any
    requirement: str


@dataclass(frozen=True, slots=True)
class SystemAuditReport:
    passed: bool
    live_eligible: bool
    checks: tuple[AuditCheck, ...]

    @property
    def failures(self) -> tuple[str, ...]:
        return tuple(check.name for check in self.checks if not check.passed)


class SystemAuditor:
    """Reports facts; it never repairs or suppresses a failing invariant."""

    def __init__(self, db: TradingCoreDB):
        self.db = db

    def run(self, *, freshness_seconds: int = 300) -> SystemAuditReport:
        now = utc_now()
        conn = self.db.connect()
        try:
            quick_check = self.db.quick_check()
            checks = [AuditCheck("sqlite_quick_check", quick_check == "ok", quick_check, "ok")]
            sqlite_runtime = runtime_report()
            checks.append(AuditCheck(
                "sqlite_wal_runtime_safe",
                bool(sqlite_runtime["wal_reset_safe"]),
                sqlite_runtime["version"],
                str(sqlite_runtime["minimum"]),
            ))
            unsealed_batches = conn.execute(
                """
                SELECT COUNT(*) FROM ledger_batch b
                 WHERE NOT EXISTS(
                    SELECT 1 FROM ledger_batch_seal s WHERE s.batch_id=b.batch_id
                 )
                """
            ).fetchone()[0]
            checks.append(AuditCheck("unsealed_ledger_batches", unsealed_batches == 0, unsealed_batches, "0"))

            open_breaks = conn.execute(
                """SELECT COUNT(*) FROM reconciliation_break b
                    WHERE b.status='OPEN' AND NOT EXISTS(
                        SELECT 1 FROM reconciliation_break_resolution r WHERE r.break_id=b.break_id
                    )"""
            ).fetchone()[0]
            checks.append(AuditCheck("open_reconciliation_breaks", open_breaks == 0, open_breaks, "0"))

            ack_unknown = conn.execute(
                "SELECT COUNT(*) FROM core_trade_intent WHERE status='ACK_UNKNOWN'"
            ).fetchone()[0]
            checks.append(AuditCheck("ack_unknown_intents", ack_unknown == 0, ack_unknown, "0"))
            maker_unknown = conn.execute(
                "SELECT COUNT(*) FROM maker_order WHERE status='ACK_UNKNOWN'"
            ).fetchone()[0]
            checks.append(AuditCheck("ack_unknown_maker_orders", maker_unknown == 0, maker_unknown, "0"))

            blocking_statuses = tuple(status.value for status in LIVE_BLOCKING_POSITION_STATUSES)
            unlinked = conn.execute(
                "SELECT COUNT(*) FROM root_position WHERE status IN ("
                + ",".join("?" for _ in blocking_statuses)
                + ")",
                blocking_statuses,
            ).fetchone()[0]
            checks.append(AuditCheck("unlinked_positions", unlinked == 0, unlinked, "0"))

            duplicate_source = conn.execute(
                """
                SELECT COUNT(*) FROM (
                    SELECT source,source_id FROM canonical_event
                    GROUP BY source,source_id HAVING COUNT(*) > 1
                )
                """
            ).fetchone()[0]
            checks.append(AuditCheck("duplicate_source_events", duplicate_source == 0, duplicate_source, "0"))

            projection_status = required_projection_status(conn, now)
            incomplete_watermarks = sum(
                1 for status in projection_status if not status.present or not status.complete
            )
            checks.append(AuditCheck("incomplete_watermarks", incomplete_watermarks == 0, incomplete_watermarks, "0"))

            watermark_count = sum(status.present for status in projection_status)
            checks.append(AuditCheck(
                "source_watermarks_present",
                watermark_count == len(REQUIRED_PROJECTIONS),
                watermark_count,
                str(len(REQUIRED_PROJECTIONS)),
            ))

            stale_before = iso_utc(now - timedelta(seconds=freshness_seconds))
            stale_watermarks = sum(
                1 for status in projection_status if status.present and not status.fresh
            )
            checks.append(AuditCheck("stale_watermarks", stale_watermarks == 0, stale_watermarks, "0"))

            live_arms = conn.execute(
                "SELECT COUNT(*) FROM live_arm WHERE revoked_at IS NULL AND expires_at > ?",
                (iso_utc(now),),
            ).fetchone()[0]
            checks.append(AuditCheck("active_live_arms", live_arms == 0, live_arms, "0 before explicit activation"))

            core_facts = conn.execute("SELECT COUNT(*) FROM canonical_event").fetchone()[0]
            snapshots = conn.execute("SELECT COUNT(*) FROM account_snapshot").fetchone()[0]
            checks.append(AuditCheck("canonical_facts_present", core_facts > 0, core_facts, ">0"))
            checks.append(AuditCheck("external_account_snapshot_present", snapshots > 0, snapshots, ">0"))
            fresh_snapshots = conn.execute(
                "SELECT COUNT(*) FROM account_snapshot WHERE observed_at >= ?",
                (stale_before,),
            ).fetchone()[0]
            checks.append(AuditCheck("fresh_external_account_snapshot", fresh_snapshots > 0, fresh_snapshots, ">0"))
        finally:
            conn.close()
        safety_names = {
            "sqlite_quick_check",
            "sqlite_wal_runtime_safe",
            "unsealed_ledger_batches",
            "open_reconciliation_breaks",
            "ack_unknown_intents",
            "ack_unknown_maker_orders",
            "unlinked_positions",
            "duplicate_source_events",
            "incomplete_watermarks",
            "stale_watermarks",
            "source_watermarks_present",
            "canonical_facts_present",
            "external_account_snapshot_present",
            "fresh_external_account_snapshot",
        }
        live_eligible = all(check.passed for check in checks if check.name in safety_names)
        return SystemAuditReport(
            passed=all(check.passed for check in checks),
            live_eligible=live_eligible,
            checks=tuple(checks),
        )


def report_dict(report: SystemAuditReport) -> Mapping[str, Any]:
    return {
        "passed": report.passed,
        "live_eligible": report.live_eligible,
        "failures": report.failures,
        "checks": [
            {
                "name": check.name,
                "passed": check.passed,
                "value": check.value,
                "requirement": check.requirement,
            }
            for check in report.checks
        ],
    }
