"""Immutable JSON model registry; no pickle or executable artifacts."""

from __future__ import annotations

import json
from typing import Any, Mapping

from .contracts import ContractError, iso_utc, stable_json, utc_now
from .database import TradingCoreDB
from .model import MarketFeatureLogisticModel


class ModelRepository:
    def __init__(self, db: TradingCoreDB):
        self.db = db

    def save(
        self,
        *,
        model_version: str,
        feature_version: str,
        model: MarketFeatureLogisticModel,
        training_start,
        training_end,
        metrics: Mapping[str, Any] | None = None,
    ) -> None:
        artifact = stable_json(model.export_artifact())
        with self.db.transaction() as conn:
            existing = conn.execute(
                "SELECT artifact_json,feature_version FROM model_artifact WHERE model_version=?",
                (model_version,),
            ).fetchone()
            if existing is not None:
                if str(existing["artifact_json"]) != artifact or str(existing["feature_version"]) != feature_version:
                    raise ContractError("model version reused with different immutable artifact")
                return
            conn.execute(
                """
                INSERT INTO model_artifact(
                    model_version,feature_version,training_mode,training_start,training_end,
                    sample_count,artifact_json,metrics_json,created_at
                ) VALUES(?,?,'shadow',?,?,?,?,?,?)
                """,
                (
                    model_version,
                    feature_version,
                    iso_utc(training_start),
                    iso_utc(training_end),
                    model.fit_summary.sample_count,
                    artifact,
                    stable_json(dict(metrics or {})),
                    iso_utc(utc_now()),
                ),
            )

    def load(self, model_version: str) -> MarketFeatureLogisticModel:
        conn = self.db.connect()
        try:
            row = conn.execute(
                "SELECT artifact_json FROM model_artifact WHERE model_version=?",
                (model_version,),
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            raise ContractError(f"model artifact not found: {model_version}")
        return MarketFeatureLogisticModel.from_artifact(json.loads(str(row["artifact_json"])))
