"""Close the loop from immutable decision evidence to forward evaluation."""

from __future__ import annotations

from dataclasses import asdict, is_dataclass
from datetime import timedelta
from enum import Enum
import json
from typing import Any, Mapping

from .contracts import ContractError, iso_utc, stable_id, stable_json, utc_now
from .database import TradingCoreDB
from .validation import AdmissionThresholds, build_admission_report


def _jsonable(value: Any) -> Any:
    if is_dataclass(value):
        return {key: _jsonable(item) for key, item in asdict(value).items()}
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_jsonable(item) for item in value]
    return value


class EvaluationStore:
    def __init__(self, db: TradingCoreDB):
        self.db = db

    def finalize_position(
        self,
        root_position_id: str,
        *,
        outcome: int | None,
        resolved_at,
        market_cohort: str,
        censored_reason: str = "",
    ) -> None:
        if outcome not in {None, 0, 1}:
            raise ContractError("outcome must be 0, 1, or None")
        with self.db.transaction() as conn:
            position = conn.execute(
                "SELECT * FROM root_position WHERE root_position_id=?",
                (root_position_id,),
            ).fetchone()
            if position is None:
                raise ContractError("root position does not exist")
            status = str(position["status"])
            if outcome is None:
                status = "CENSORED"
            elif status not in {"CLOSED", "SETTLED"}:
                raise ContractError("resolved evaluation requires a closed or settled position")
            evidence = conn.execute(
                """
                SELECT sd.payload_json AS signal_payload, sd.model_version,
                       fs.feature_version, fs.as_of,
                       MIN(ce.event_time) AS event_time,
                       MAX(ce.available_at) AS available_at,
                       MAX(ce.ingested_at) AS ingested_at
                  FROM position_event pe
                  JOIN core_fill cf ON cf.fill_id=pe.external_ref
                  JOIN core_trade_intent ti ON ti.intent_id=cf.intent_id
                  JOIN signal_decision sd ON sd.signal_id=ti.signal_id
                  JOIN feature_snapshot fs ON fs.snapshot_id=sd.snapshot_id
                  JOIN feature_snapshot_event fse ON fse.snapshot_id=fs.snapshot_id
                  JOIN canonical_event ce ON ce.event_id=fse.event_id
                 WHERE pe.root_position_id=? AND pe.event_type='ENTRY_FILL'
                 GROUP BY sd.signal_id
                 ORDER BY pe.occurred_at LIMIT 1
                """,
                (root_position_id,),
            ).fetchone()
            if evidence is None or evidence["event_time"] is None:
                raise ContractError("position lacks immutable point-in-time decision evidence")
            signal = json.loads(str(evidence["signal_payload"]))
            fees = conn.execute(
                """
                SELECT COALESCE(SUM(json_extract(cf.payload_json,'$.fee_usdc')),0)
                  FROM position_event pe JOIN core_fill cf ON cf.fill_id=pe.external_ref
                 WHERE pe.root_position_id=?
                """,
                (root_position_id,),
            ).fetchone()[0]
            payload = {"censored_reason": censored_reason} if censored_reason else {}
            conn.execute(
                """
                INSERT INTO evaluation_record(
                    root_position_id,strategy_version,feature_version,mode,market_id,
                    market_cohort,event_cluster_id,event_time,decision_at,available_at,
                    ingested_at,resolved_at,status,outcome,predicted_probability,
                    market_probability,pnl_usdc,fee_usdc,payload_json,created_at
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    root_position_id,
                    str(evidence["model_version"]),
                    str(evidence["feature_version"]),
                    str(position["mode"]),
                    str(position["market_id"]),
                    market_cohort or "Other",
                    str(position["event_cluster_id"]),
                    str(evidence["event_time"]),
                    str(evidence["as_of"]),
                    str(evidence["available_at"]),
                    str(evidence["ingested_at"]),
                    iso_utc(resolved_at),
                    status,
                    outcome,
                    float(signal["model_probability"]),
                    float(signal["market_probability"]),
                    None if outcome is None else float(position["realized_pnl_usdc"]),
                    float(fees or 0),
                    stable_json(payload),
                    iso_utc(utc_now()),
                ),
            )

    def records(self, *, mode: str, model_version: str) -> list[dict[str, Any]]:
        conn = self.db.connect()
        try:
            return [
                dict(row)
                for row in conn.execute(
                    "SELECT * FROM evaluation_record WHERE mode=? AND strategy_version=? ORDER BY decision_at",
                    (mode, model_version),
                ).fetchall()
            ]
        finally:
            conn.close()

    def run_admission(
        self,
        *,
        model_version: str,
        feature_version: str,
        initial_equity: float,
        thresholds: AdmissionThresholds | None = None,
        iterations: int = 5000,
        validity_days: int = 7,
    ):
        rows = self.records(mode="shadow", model_version=model_version)
        report = build_admission_report(
            rows,
            expected_mode="shadow",
            expected_strategy_version=model_version,
            initial_equity=initial_equity,
            thresholds=thresholds,
            bootstrap_iterations=iterations,
            seed=20260711,
        )
        cohorts = {str(row["market_cohort"]) for row in rows}
        clusters: dict[str, float] = {}
        for row in rows:
            if row["pnl_usdc"] is not None:
                key = str(row["event_cluster_id"])
                clusters[key] = clusters.get(key, 0.0) + float(row["pnl_usdc"])
        positive_total = sum(max(0.0, value) for value in clusters.values())
        concentration = max((max(0.0, value) for value in clusters.values()), default=0.0) / max(positive_total, 1e-9)
        extra_checks = {
            "market_cohort_count": len(cohorts) >= 3,
            "single_cluster_profit_concentration": concentration <= 0.20,
            "feature_version_exclusive": bool(rows)
            and {str(row["feature_version"]) for row in rows} == {feature_version},
        }
        passed = report.passed and all(extra_checks.values())
        now = utc_now()
        period_start = min((row["decision_at"] for row in rows), default=iso_utc(now))
        period_end = max((row["resolved_at"] for row in rows), default=iso_utc(now))
        payload = {
            "statistical_report": _jsonable(report),
            "extra_checks": extra_checks,
            "market_cohorts": sorted(cohorts),
            "single_cluster_profit_concentration": concentration,
        }
        admission_id = stable_id(
            "admission",
            {"model_version": model_version, "feature_version": feature_version, "period_end": period_end},
        )
        with self.db.transaction() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO admission_run(
                    admission_id,model_version,feature_version,mode,period_start,period_end,
                    root_position_count,passed,report_json,created_at,expires_at
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    admission_id,
                    model_version,
                    feature_version,
                    "shadow",
                    period_start,
                    period_end,
                    len({row["root_position_id"] for row in rows}),
                    int(passed),
                    stable_json(payload),
                    iso_utc(now),
                    iso_utc(now + timedelta(days=validity_days)),
                ),
            )
        return passed, payload
