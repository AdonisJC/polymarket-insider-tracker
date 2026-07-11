"""Immutable resolution evidence for reconciliation breaks."""

from __future__ import annotations

from .contracts import ContractError, iso_utc, stable_id, utc_now
from .database import TradingCoreDB


class ReconciliationResolutionService:
    def __init__(self, db: TradingCoreDB):
        self.db = db

    def resolve(self, *, break_id: str, evidence_snapshot_id: str, explanation: str) -> str:
        if not break_id or not evidence_snapshot_id or not explanation.strip():
            raise ContractError("break, evidence snapshot, and explanation are required")
        now = utc_now()
        resolution_id = stable_id(
            "reconciliation_resolution",
            {"break_id": break_id, "snapshot_id": evidence_snapshot_id, "explanation": explanation.strip()},
        )
        with self.db.transaction() as conn:
            broken = conn.execute(
                """
                SELECT b.detected_at,o.observed_at
                  FROM reconciliation_break b
                  JOIN account_reconciliation_observation o ON o.snapshot_id=b.snapshot_id
                 WHERE b.break_id=?
                """,
                (break_id,),
            ).fetchone()
            evidence = conn.execute(
                """
                SELECT s.observed_at,o.status
                  FROM account_snapshot s
                  JOIN account_reconciliation_observation o ON o.snapshot_id=s.snapshot_id
                 WHERE s.snapshot_id=?
                """,
                (evidence_snapshot_id,),
            ).fetchone()
            if broken is None or evidence is None:
                raise ContractError("break or evidence snapshot does not exist")
            if str(evidence["status"]) != "OK":
                raise ContractError("only an OK reconciliation snapshot can resolve a break")
            if str(evidence["observed_at"]) <= str(broken["observed_at"]):
                raise ContractError("resolution evidence must be newer than the break")
            conn.execute(
                """
                INSERT OR IGNORE INTO reconciliation_break_resolution(
                    resolution_id,break_id,evidence_snapshot_id,resolved_at,explanation
                ) VALUES(?,?,?,?,?)
                """,
                (resolution_id, break_id, evidence_snapshot_id, iso_utc(now), explanation.strip()),
            )
        return resolution_id
