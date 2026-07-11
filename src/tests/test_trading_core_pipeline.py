from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import unittest

from trading_core.accounting import AccountingLedger
from trading_core.config import CoreConfig
from trading_core.contracts import CanonicalEvent, ExecutionMode
from trading_core.database import TradingCoreDB
from trading_core.evaluation import EvaluationStore
from trading_core.event_store import EventStore
from trading_core.execution import BookLevel
from trading_core.feature_store import CoverageRequirement
from trading_core.model import FeatureLogisticConfig, MarketFeatureLogisticModel
from trading_core.model_repository import ModelRepository
from trading_core.pipeline import Candidate, TradingCorePipeline
from trading_core.venues import ShadowVenue


UTC = timezone.utc
NOW = datetime(2026, 7, 11, 9, 0, tzinfo=UTC)


class TradingCorePipelineTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = TradingCoreDB(Path(self.tmp.name) / "core.sqlite3")
        self.db.migrate()
        self.store = EventStore(self.db)
        self.store.record_watermark(
            source="clob",
            stream="fills",
            covered_from=NOW - timedelta(hours=1),
            covered_until=NOW,
            observed_count=200,
            cursor="200",
            complete=True,
            checked_at=NOW,
        )
        ledger = AccountingLedger(self.db)
        ledger.post_cashflow(
            external_ref="deposit-1",
            kind="DEPOSIT",
            occurred_at=NOW - timedelta(minutes=1),
            mode=ExecutionMode.SHADOW,
            amount_usdc=10_000,
        )
        result = ledger.reconcile_snapshot(
            snapshot_id="truth-1",
            source="test_external",
            observed_at=NOW,
            cash_usdc=10_000,
            positions_value_usdc=0,
            equity_usdc=10_000,
            internal_positions_value_usdc=0,
        )
        self.assertEqual(result.status, "OK")

    def tearDown(self):
        self.tmp.cleanup()

    def model(self):
        model = MarketFeatureLogisticModel(
            FeatureLogisticConfig(feature_names=("flow_depth_ratio", "signal_age_seconds"))
        )
        model.fit(
            {
                "outcome": 1,
                "market_probability": 0.40,
                "market_key": "sports",
                "features": {"flow_depth_ratio": 1.0, "signal_age_seconds": 5.0},
            }
            for _ in range(200)
        )
        return model

    def test_model_artifact_round_trip(self):
        model = self.model()
        repository = ModelRepository(self.db)
        repository.save(
            model_version="model-v1",
            feature_version="features-v1",
            model=model,
            training_start=NOW - timedelta(days=30),
            training_end=NOW - timedelta(days=1),
        )
        restored = repository.load("model-v1")
        before = model.predict(0.4, "sports", {"flow_depth_ratio": 1, "signal_age_seconds": 5})
        after = restored.predict(0.4, "sports", {"flow_depth_ratio": 1, "signal_age_seconds": 5})
        self.assertAlmostEqual(before.probability, after.probability)
        self.assertAlmostEqual(before.standard_error, after.standard_error)

    def test_shadow_pipeline_closes_the_evidence_loop(self):
        event = CanonicalEvent(
            event_id="event-1",
            source="clob",
            source_id="trade-1",
            event_time=NOW - timedelta(seconds=10),
            available_at=NOW - timedelta(seconds=9),
            ingested_at=NOW - timedelta(seconds=8),
            event_type="ORDER_FILLED",
            market_id="market-1",
            token_id="token-1",
            actor="0xabc",
            economic_side="BUY",
            shares=200,
            notional_usdc=80,
            price=0.40,
        )
        config = CoreConfig(
            mode=ExecutionMode.SHADOW,
            model_version="model-v1",
            feature_version="features-v1",
            min_probability_edge_positive=0.90,
            min_economic_profit_usdc=0.01,
        )
        pipeline = TradingCorePipeline(db=self.db, config=config, model=self.model(), venue=ShadowVenue())
        result = pipeline.evaluate(
            Candidate(
                candidate_id="candidate-1",
                market_id="market-1",
                token_id="token-1",
                outcome="YES",
                market_cohort="sports",
                event_cluster_id="event-cluster-1",
                decision_at=NOW,
                source_trade_price=0.40,
                market_probability=0.40,
                best_bid=0.39,
                best_ask=0.42,
                ask_levels=(BookLevel(0.42, 100),),
                events=(event,),
                coverage=(
                    CoverageRequirement("clob", "fills", NOW - timedelta(minutes=5), NOW),
                ),
            )
        )
        self.assertEqual(result.action, "FILLED")
        self.assertTrue(result.position_id)
        position = pipeline.lifecycle.mark_redeemable(result.position_id, "resolution-1")
        pipeline.lifecycle.begin_redeem(position.root_position_id, "redeem-1")
        settled = pipeline.lifecycle.settle_redeem(
            position.root_position_id,
            payout_usdc=5.0,
            external_ref="redeem-tx-1",
            occurred_at=NOW + timedelta(days=1),
        )
        EvaluationStore(self.db).finalize_position(
            settled.root_position_id,
            outcome=1,
            resolved_at=NOW + timedelta(days=1),
            market_cohort="sports",
        )
        rows = EvaluationStore(self.db).records(mode="shadow", model_version="model-v1")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["status"], "SETTLED")
        self.assertGreater(rows[0]["pnl_usdc"], 0)


if __name__ == "__main__":
    unittest.main()
