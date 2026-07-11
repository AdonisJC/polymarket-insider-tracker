"""Point-in-time feature snapshots with explicit coverage requirements."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Mapping, Sequence

from .contracts import ContractError, iso_utc, stable_id, stable_json, utc_now
from .database import TradingCoreDB


@dataclass(frozen=True, slots=True)
class CoverageRequirement:
    source: str
    stream: str
    covered_from: datetime
    covered_until: datetime


class FeatureStore:
    def __init__(self, db: TradingCoreDB):
        self.db = db

    def assert_coverage(self, requirements: Sequence[CoverageRequirement]) -> None:
        conn = self.db.connect()
        try:
            for requirement in requirements:
                row = conn.execute(
                    "SELECT * FROM source_watermark WHERE source=? AND stream=?",
                    (requirement.source, requirement.stream),
                ).fetchone()
                if not row or not bool(row["complete"]):
                    raise ContractError(
                        f"incomplete source coverage: {requirement.source}/{requirement.stream}"
                    )
                if row["covered_from"] > iso_utc(requirement.covered_from):
                    raise ContractError(f"coverage starts too late: {requirement.source}/{requirement.stream}")
                if row["covered_until"] < iso_utc(requirement.covered_until):
                    raise ContractError(f"coverage ends too early: {requirement.source}/{requirement.stream}")
        finally:
            conn.close()

    def create_snapshot(
        self,
        *,
        as_of: datetime,
        market_id: str,
        token_id: str,
        feature_version: str,
        event_ids: Sequence[str],
        features: Mapping[str, Any],
        coverage: Sequence[CoverageRequirement] = (),
    ) -> str:
        if not market_id or not token_id or not feature_version:
            raise ContractError("market_id, token_id, and feature_version are required")
        self.assert_coverage(coverage)
        ordered_ids = tuple(sorted(set(event_ids)))
        with self.db.transaction(immediate=False) as conn:
            if ordered_ids:
                placeholders = ",".join("?" for _ in ordered_ids)
                rows = conn.execute(
                    f"SELECT event_id, available_at, ingested_at FROM canonical_event "
                    f"WHERE event_id IN ({placeholders})",
                    ordered_ids,
                ).fetchall()
                if len(rows) != len(ordered_ids):
                    found = {row["event_id"] for row in rows}
                    missing = sorted(set(ordered_ids) - found)
                    raise ContractError(f"snapshot references missing events: {missing[:5]}")
                decision_iso = iso_utc(as_of)
                violations = [
                    row["event_id"]
                    for row in rows
                    if row["available_at"] > decision_iso or row["ingested_at"] > decision_iso
                ]
                if violations:
                    raise ContractError(f"point-in-time violation: {violations[:5]}")

            identity = {
                "as_of": iso_utc(as_of),
                "market_id": market_id,
                "token_id": token_id,
                "feature_version": feature_version,
                "event_ids": ordered_ids,
                "features": features,
            }
            snapshot_id = stable_id("snapshot", identity)
            conn.execute(
                """
                INSERT OR IGNORE INTO feature_snapshot(
                    snapshot_id,as_of,market_id,token_id,feature_version,
                    inputs_hash,features_json,created_at
                ) VALUES(?,?,?,?,?,?,?,?)
                """,
                (
                    snapshot_id,
                    iso_utc(as_of),
                    market_id,
                    token_id,
                    feature_version,
                    stable_id("inputs", {"event_ids": ordered_ids}),
                    stable_json(dict(features)),
                    iso_utc(utc_now()),
                ),
            )
            conn.executemany(
                "INSERT OR IGNORE INTO feature_snapshot_event(snapshot_id,event_id) VALUES(?,?)",
                ((snapshot_id, event_id) for event_id in ordered_ids),
            )
        return snapshot_id
