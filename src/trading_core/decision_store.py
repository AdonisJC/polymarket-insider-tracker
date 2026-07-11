"""Immutable signal and intention-to-trade persistence."""

from __future__ import annotations

from dataclasses import asdict
from typing import Any, Mapping

from .contracts import ContractError, ExecutionMode, SignalDecision, iso_utc, stable_json
from .database import TradingCoreDB


class DecisionStore:
    def __init__(self, db: TradingCoreDB):
        self.db = db

    def record_signal(self, signal: SignalDecision, mode: ExecutionMode) -> None:
        payload = asdict(signal)
        payload["as_of"] = iso_utc(signal.as_of)
        payload["expires_at"] = iso_utc(signal.expires_at)
        with self.db.transaction() as conn:
            snapshot = conn.execute(
                "SELECT as_of FROM feature_snapshot WHERE snapshot_id=?",
                (signal.feature_snapshot_id,),
            ).fetchone()
            if snapshot is None:
                raise ContractError("signal references a missing feature snapshot")
            if str(snapshot["as_of"]) != iso_utc(signal.as_of):
                raise ContractError("signal as_of differs from immutable feature snapshot")
            existing = conn.execute(
                "SELECT payload_json,mode FROM signal_decision WHERE signal_id=?",
                (signal.signal_id,),
            ).fetchone()
            encoded = stable_json(payload)
            if existing is not None:
                if str(existing["payload_json"]) != encoded or str(existing["mode"]) != mode.value:
                    raise ContractError("signal identity reused with different content")
                return
            conn.execute(
                """
                INSERT INTO signal_decision(
                    signal_id,snapshot_id,model_version,mode,decision,event_cluster_id,
                    as_of,expires_at,payload_json
                ) VALUES(?,?,?,?,?,?,?,?,?)
                """,
                (
                    signal.signal_id,
                    signal.feature_snapshot_id,
                    signal.model_version,
                    mode.value,
                    signal.decision,
                    signal.event_cluster_id,
                    iso_utc(signal.as_of),
                    iso_utc(signal.expires_at),
                    encoded,
                ),
            )
    def record_candidate(
        self,
        *,
        candidate_id: str,
        mode: ExecutionMode,
        outcome: str,
        reason: str,
        occurred_at,
        signal_id: str | None = None,
        payload: Mapping[str, Any] | None = None,
    ) -> None:
        with self.db.transaction() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO intention_to_trade(
                    candidate_id,signal_id,mode,outcome,reason,occurred_at,payload_json
                ) VALUES(?,?,?,?,?,?,?)
                """,
                (
                    candidate_id,
                    signal_id,
                    mode.value,
                    outcome,
                    reason,
                    iso_utc(occurred_at),
                    stable_json(dict(payload or {})),
                ),
            )
