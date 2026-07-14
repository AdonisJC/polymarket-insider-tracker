"""Tests for market economics and deployable Shadow/Live quote policy."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import unittest

from trading_core.maker_executability import (
    MakerInventoryAvailability,
    MakerQuoteRequest,
    ShadowLiveExecutabilityPolicy,
)
from trading_core.maker_market_selection import (
    MakerMarketEconomicsSelector,
    MakerMarketStatistics,
    MarketSelectionPolicy,
)
from trading_core.maker_worker import TargetMarket


NOW = datetime(2026, 7, 12, 12, 0, tzinfo=timezone.utc)


def _market(*, hours=24 * 14, reward=20.0, min_size=10.0, max_spread=3.0):
    return TargetMarket(
        market_id="market-1",
        token_ids=("yes", "no"),
        liquidity_usdc=100_000.0,
        end_date=(NOW + timedelta(hours=hours)).isoformat(),
        reward_pool_usdc=reward,
        min_incentive_size=min_size,
        max_incentive_spread=max_spread,
    )


def _strong_stats(**changes):
    values = {
        "trade_arrival_rate_per_minute": 4.0,
        "queue_ahead_shares": 3.0,
        "quoted_size_shares": 20.0,
        "order_notional_usdc": 10.0,
        "book_depth_usdc": 500.0,
        "exit_depth_usdc": 300.0,
        "quote_distance_from_mid_cents": 1.5,
        "maker_markout_1s": 0.001,
        "maker_markout_10s": 0.002,
        "maker_markout_60s": 0.003,
        "markout_sample_count": 60,
        "maker_markout_stderr": 0.0002,
        "quote_horizon_seconds": 5.0,
        "exit_half_spread_cents": 0.1,
    }
    values.update(changes)
    return MakerMarketStatistics(**values)


class TestMakerMarketEconomics(unittest.TestCase):
    def test_complete_economic_evidence_scores_and_explains(self):
        result = MakerMarketEconomicsSelector().score(_market(), _strong_stats(), observed_at=NOW)
        self.assertTrue(result.economically_eligible)
        self.assertEqual(result.evidence_ratio, 1.0)
        self.assertGreater(result.score, 60.0)
        self.assertEqual(result.component_scores["reward_eligibility"], 1.0)
        self.assertTrue(result.expected_value_eligible)
        self.assertGreater(result.expected_net_ev_lcb_usdc, 0.0)
        self.assertTrue(any("satisfies catalog reward" in reason for reason in result.reasons))

    def test_missing_evidence_is_conservatively_downweighted(self):
        result = MakerMarketEconomicsSelector().score(
            _market(), MakerMarketStatistics(quoted_size_shares=20.0), observed_at=NOW,
        )
        self.assertFalse(result.economically_eligible)
        self.assertLess(result.evidence_ratio, 0.25)
        self.assertGreaterEqual(len(result.missing_fields), 8)
        self.assertLess(result.score, 30.0)

    def test_reward_size_and_spread_constraints_are_enforced(self):
        selector = MakerMarketEconomicsSelector(MarketSelectionPolicy(minimum_score=0.0))
        too_small = selector.score(_market(min_size=25.0), _strong_stats(), observed_at=NOW)
        too_wide = selector.score(
            _market(max_spread=1.0), _strong_stats(quote_distance_from_mid_cents=1.5), observed_at=NOW,
        )
        self.assertEqual(too_small.component_scores["reward_eligibility"], 0.0)
        self.assertEqual(too_wide.component_scores["reward_eligibility"], 0.0)
        self.assertTrue(any("minimum size" in reason for reason in too_small.reasons))
        self.assertTrue(any("maximum spread" in reason for reason in too_wide.reasons))

    def test_adverse_markout_and_thin_exit_depth_reduce_score(self):
        selector = MakerMarketEconomicsSelector()
        strong = selector.score(_market(), _strong_stats(), observed_at=NOW)
        toxic = selector.score(_market(), _strong_stats(
            exit_depth_usdc=5.0,
            maker_markout_1s=-0.01,
            maker_markout_10s=-0.02,
            maker_markout_60s=-0.03,
        ), observed_at=NOW)
        self.assertGreater(strong.score, toxic.score)
        self.assertEqual(toxic.component_scores["markout"], 0.0)
        self.assertTrue(any("adverse" in reason for reason in toxic.reasons))
        self.assertFalse(toxic.expected_value_eligible)

    def test_quote_ev_requires_sampled_positive_lower_bound(self):
        selector = MakerMarketEconomicsSelector()
        sparse = selector.score(
            _market(), _strong_stats(markout_sample_count=5), observed_at=NOW,
        )
        uncertain = selector.score(
            _market(), _strong_stats(maker_markout_stderr=0.01), observed_at=NOW,
        )
        self.assertFalse(sparse.expected_value_eligible)
        self.assertFalse(uncertain.expected_value_eligible)
        self.assertTrue(any("samples" in reason for reason in sparse.reasons))
        self.assertTrue(any("lower bound" in reason for reason in uncertain.reasons))

    def test_resolution_hard_stop_rejects_even_a_high_score(self):
        selector = MakerMarketEconomicsSelector(MarketSelectionPolicy(minimum_score=0.0))
        result = selector.score(_market(hours=12), _strong_stats(), observed_at=NOW)
        self.assertFalse(result.economically_eligible)
        self.assertEqual(result.component_scores["resolution_risk"], 0.0)
        self.assertTrue(any("hard-stop" in reason for reason in result.reasons))

    def test_rank_is_deterministic_and_keeps_rejected_markets(self):
        selector = MakerMarketEconomicsSelector()
        good = _market()
        bad = TargetMarket(
            market_id="market-2", token_ids=("a", "b"), liquidity_usdc=1000,
            end_date=(NOW + timedelta(days=14)).isoformat(), reward_pool_usdc=0,
            min_incentive_size=0, max_incentive_spread=0,
        )
        ranked = selector.rank(
            [(bad, MakerMarketStatistics()), (good, _strong_stats())], observed_at=NOW,
        )
        self.assertEqual([row.market_id for row in ranked], ["market-1", "market-2"])


class TestShadowLiveExecutability(unittest.TestCase):
    def setUp(self):
        self.policy = ShadowLiveExecutabilityPolicy()

    def test_buy_is_capped_by_confirmed_cash(self):
        result = self.policy.evaluate(
            MakerQuoteRequest("yes", "BUY", 0.5, 10.0),
            MakerInventoryAvailability(cash_usdc=2.0),
        )
        self.assertTrue(result.allowed)
        self.assertEqual(result.executable_size, 4.0)
        self.assertIn("reduced", result.reason)

    def test_naked_shadow_sell_is_forbidden(self):
        result = self.policy.evaluate(
            MakerQuoteRequest("yes", "SELL", 0.6, 10.0),
            MakerInventoryAvailability(cash_usdc=100.0),
        )
        self.assertFalse(result.allowed)
        self.assertEqual(result.executable_size, 0.0)
        self.assertIn("naked SELL is forbidden", result.reason)
        self.assertFalse(result.automatic_split_performed)

    def test_sell_is_capped_by_confirmed_token_inventory(self):
        result = self.policy.evaluate(
            MakerQuoteRequest("yes", "SELL", 0.6, 10.0),
            MakerInventoryAvailability(cash_usdc=0.0, token_shares={"yes": 3.0}),
        )
        self.assertTrue(result.allowed)
        self.assertEqual(result.executable_size, 3.0)

    def test_prepositioned_full_sets_back_both_outcome_sells(self):
        availability = MakerInventoryAvailability(
            cash_usdc=0.0,
            prepositioned_full_sets=5.0,
            full_set_token_ids=("yes", "no"),
        )
        yes = self.policy.evaluate(MakerQuoteRequest("yes", "SELL", 0.55, 8.0), availability)
        no = self.policy.evaluate(MakerQuoteRequest("no", "SELL", 0.45, 8.0), availability)
        self.assertEqual(yes.executable_size, 5.0)
        self.assertEqual(no.executable_size, 5.0)
        self.assertFalse(yes.automatic_split_performed)

    def test_full_set_inventory_cannot_back_an_unrelated_market(self):
        availability = MakerInventoryAvailability(
            cash_usdc=0.0,
            prepositioned_full_sets=5.0,
            full_set_token_ids=("yes", "no"),
        )
        result = self.policy.evaluate(MakerQuoteRequest("other", "SELL", 0.5, 2.0), availability)
        self.assertFalse(result.allowed)
        self.assertIn("naked SELL is forbidden", result.reason)

    def test_full_set_bucket_requires_an_explicit_outcome_pair(self):
        with self.assertRaises(ValueError):
            MakerInventoryAvailability(cash_usdc=0.0, prepositioned_full_sets=5.0)

    def test_exchange_minimum_blocks_dust_after_inventory_cap(self):
        result = self.policy.evaluate(
            MakerQuoteRequest(
                "yes", "SELL", 0.2, 10.0,
                minimum_order_shares=1.0, minimum_order_notional_usdc=1.0,
            ),
            MakerInventoryAvailability(cash_usdc=0.0, token_shares={"yes": 2.0}),
        )
        self.assertFalse(result.allowed)
        self.assertEqual(result.executable_size, 0.0)
        self.assertIn("minimum order", result.reason)

    def test_two_sided_result_exposes_independent_reasons(self):
        result = self.policy.evaluate_two_sided(
            token_id="yes", bid_price=0.4, bid_size=5.0, ask_price=0.6, ask_size=5.0,
            availability=MakerInventoryAvailability(cash_usdc=2.0),
        )
        self.assertTrue(result.buy.allowed)
        self.assertFalse(result.sell.allowed)


if __name__ == "__main__":
    unittest.main()
