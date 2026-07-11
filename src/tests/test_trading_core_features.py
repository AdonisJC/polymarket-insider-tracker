from __future__ import annotations

from datetime import datetime, timedelta, timezone
import unittest

from trading_core.causal_features import BookState, CausalFeatureBuilder
from trading_core.contracts import CanonicalEvent, ContractError
from trading_core.wallet_intelligence import WalletObservation, WalletProfiler, cluster_addresses


UTC = timezone.utc


class TradingCoreFeatureTests(unittest.TestCase):
    def event(self, now, actor="0xa", side="BUY", amount=100.0):
        return CanonicalEvent(
            event_id=f"{actor}-{side}-{amount}",
            source="clob",
            source_id=f"{actor}-{side}-{amount}",
            event_time=now - timedelta(seconds=5),
            available_at=now - timedelta(seconds=4),
            ingested_at=now - timedelta(seconds=3),
            event_type="ORDER_FILLED",
            market_id="m1",
            token_id="t1",
            actor=actor,
            economic_side=side,
            notional_usdc=amount,
            shares=amount / 0.5,
            price=0.5,
        )

    def test_clusters_are_independent_sources(self):
        self.assertEqual(cluster_addresses(["0xA", "0xB"], {"0xa": "fund-1", "0xb": "fund-1"}), ("fund-1",))

    def test_feature_builder_uses_ordered_causal_data(self):
        now = datetime.now(UTC)
        result = CausalFeatureBuilder().build(
            events=[self.event(now, "0xa", "BUY", 100), self.event(now, "0xb", "SELL", 20)],
            decision_at=now,
            book=BookState(0.49, 0.51, 200, now - timedelta(seconds=1)),
            source_trade_price=0.50,
        )
        self.assertAlmostEqual(result["flow_depth_ratio"], 0.4)
        self.assertEqual(result["independent_cluster_count"], 2)
        self.assertAlmostEqual(result["spread"], 0.02)

    def test_future_event_is_rejected(self):
        now = datetime.now(UTC)
        future = CanonicalEvent(
            event_id="future",
            source="clob",
            source_id="future",
            event_time=now,
            available_at=now + timedelta(seconds=1),
            ingested_at=now + timedelta(seconds=2),
            event_type="ORDER_FILLED",
            economic_side="BUY",
        )
        with self.assertRaises(ContractError):
            CausalFeatureBuilder().build(
                events=[future],
                decision_at=now,
                book=BookState(0.49, 0.51, 100, now),
                source_trade_price=0.50,
            )

    def test_wallet_unresolved_history_does_not_become_loss(self):
        now = datetime.now(UTC)
        rows = [
            WalletObservation("cluster", "m1", "t1", "BUY", 0.4, 10, now, now, resolved_outcome=None)
            for _ in range(10)
        ]
        profile = WalletProfiler().profile("cluster", rows, as_of=now)
        self.assertEqual(profile.sample_count, 0)
        self.assertEqual(profile.reliability_offset, 0.0)


if __name__ == "__main__":
    unittest.main()
