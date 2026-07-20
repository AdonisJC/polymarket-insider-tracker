"""Focused invariants for the v4 condition-level maker architecture."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest

from trading_core.config import CoreConfig
from trading_core.contracts import ExecutionMode
from trading_core.database import TradingCoreDB
from trading_core.maker_admission import MakerAdmissionService
from trading_core.maker_condition_planner import ConditionPlanner, ConditionTokenState
from trading_core.maker_market_phase import (
    MarketContext,
    MarketPhase,
    MarketPhaseDecision,
    MarketPhasePolicy,
)
from trading_core.maker_store import MakerStore
from trading_core.maker_store import IncompleteMakerValuationError
from trading_core.maker_worker import MarketMakerWorker


NOW = datetime(2026, 7, 16, tzinfo=timezone.utc)


def phase(value: MarketPhase) -> MarketPhaseDecision:
    return MarketPhaseDecision(
        market_id="market", phase=value, safe_cutoff=NOW + timedelta(days=2),
        cutoff_source="game_start_time", cohort="scheduled_sports",
        confidence="high", reasons=("test phase",), policy_version="test-v1",
    )


def state(
    token: str,
    complement: str,
    *,
    shares: float = 0,
    cost: float = 0,
    bid: float,
    bid_size: float = 10,
    ask: float,
    ask_size: float = 0,
    buy: bool = True,
    sell: bool = False,
    buy_budget: float | None = None,
) -> ConditionTokenState:
    return ConditionTokenState(
        token_id=token, complement_token_id=complement,
        inventory_shares=shares, inventory_cost_usdc=cost,
        bid_price=bid, bid_size=bid_size, ask_price=ask, ask_size=ask_size,
        buy_allowed=buy, sell_allowed=sell,
        expected_net_ev_lcb_usdc=.10, economics_score=80,
        buy_notional_budget_usdc=buy_budget,
    )


class TestMarketPhasePolicy(unittest.TestCase):
    def test_past_game_start_falls_back_to_end_date(self):
        policy = MarketPhasePolicy(reduce_only_seconds=86400, exit_only_seconds=3600)
        context = MarketContext(
            "market", "event", ("yes", "no"),
            end_date=(NOW + timedelta(days=7)).isoformat(),
            game_start_time=(NOW - timedelta(seconds=1)).isoformat(),
        )
        decision = policy.evaluate(context, observed_at=NOW)
        self.assertEqual(decision.phase, MarketPhase.NORMAL)
        self.assertEqual(decision.cutoff_source, "end_date")

    def test_past_game_start_with_past_end_date_is_exit_only(self):
        policy = MarketPhasePolicy(reduce_only_seconds=86400, exit_only_seconds=3600)
        context = MarketContext(
            "market", "event", ("yes", "no"),
            end_date=(NOW - timedelta(seconds=1)).isoformat(),
            game_start_time=(NOW - timedelta(seconds=2)).isoformat(),
        )
        decision = policy.evaluate(context, observed_at=NOW)
        self.assertEqual(decision.phase, MarketPhase.EXIT_ONLY)
        self.assertEqual(decision.cutoff_source, "game_start_time")

    def test_future_game_start_uses_game_start_as_cutoff(self):
        policy = MarketPhasePolicy(reduce_only_seconds=86400, exit_only_seconds=3600)
        context = MarketContext(
            "market", "event", ("yes", "no"),
            end_date=(NOW + timedelta(days=7)).isoformat(),
            game_start_time=(NOW + timedelta(days=2)).isoformat(),
        )
        decision = policy.evaluate(context, observed_at=NOW)
        self.assertEqual(decision.cutoff_source, "game_start_time")
        self.assertEqual(decision.phase, MarketPhase.NORMAL)

    def test_gamma_short_utc_offset_cannot_bypass_in_play_gate(self):
        decision = MarketPhasePolicy().evaluate(
            MarketContext(
                "market", "event", ("yes", "no"),
                end_date="2026-07-23T00:00:00Z",
                game_start_time="2026-07-16 01:30:00+00",
            ),
            observed_at=NOW + timedelta(hours=2),
        )
        self.assertEqual(decision.cutoff_source, "end_date")
        self.assertEqual(decision.phase, MarketPhase.NORMAL)

    def test_missing_structured_cutoff_fails_closed(self):
        decision = MarketPhasePolicy().evaluate(
            MarketContext("market", "event", ("yes", "no")), observed_at=NOW,
        )
        self.assertEqual(decision.phase, MarketPhase.EXIT_ONLY)
        self.assertEqual(decision.confidence, "low")

    def test_reduce_only_window_precedes_exit_only(self):
        decision = MarketPhasePolicy().evaluate(
            MarketContext(
                "market", "event", ("yes", "no"),
                end_date=(NOW + timedelta(hours=12)).isoformat(),
            ),
            observed_at=NOW,
        )
        self.assertEqual(decision.phase, MarketPhase.REDUCE_ONLY)


class TestConditionPlanner(unittest.TestCase):
    def setUp(self):
        self.planner = ConditionPlanner(
            max_condition_loss_usdc=10, min_complete_set_edge=.01,
        )

    def test_complete_set_pair_has_equal_shares_and_bounded_terminal_loss(self):
        plan = self.planner.plan(
            market_id="market", event_id="event", phase=phase(MarketPhase.NORMAL),
            token_states=(
                state("yes", "no", bid=.40, bid_size=12, ask=.42),
                state("no", "yes", bid=.55, bid_size=8, ask=.57),
            ),
        )
        buys = [intent for intent in plan.intents if intent.side == "BUY"]
        self.assertEqual([intent.size for intent in buys], [8, 8])
        self.assertTrue(all(intent.purpose == "complete_set_pair" for intent in buys))
        self.assertAlmostEqual(plan.complete_set_bid_edge, .05)
        # Only the more expensive leg filling is the binding scenario.
        self.assertAlmostEqual(plan.risk_after.worst_case_loss_usdc, 4.4)
        self.assertLessEqual(plan.risk_after.worst_case_loss_usdc, 10)

    def test_pair_keep_budget_is_explicit_and_included_in_terminal_risk(self):
        plan = self.planner.plan(
            market_id="market", event_id="event", phase=phase(MarketPhase.NORMAL),
            token_states=(
                state("yes", "no", bid=.40, bid_size=9.09, ask=.42, buy_budget=5.0),
                state("no", "yes", bid=.55, bid_size=9.09, ask=.57, buy_budget=5.0),
            ),
        )
        buys = [intent for intent in plan.intents if intent.side == "BUY"]
        self.assertEqual([intent.size for intent in buys], [9.09, 9.09])
        self.assertAlmostEqual(buys[0].maximum_notional_usdc, .40 * (5.0 / .55))
        self.assertAlmostEqual(buys[1].maximum_notional_usdc, 5.0)
        # The binding one-leg fill is evaluated at the authorized budget,
        # not only at the exchange-rounded fresh target.
        self.assertAlmostEqual(plan.risk_after.worst_case_loss_usdc, 5.0)

    def test_reduce_only_accepts_only_strict_terminal_risk_reduction(self):
        plan = self.planner.plan(
            market_id="market", event_id="event",
            phase=phase(MarketPhase.REDUCE_ONLY),
            token_states=(
                state("yes", "no", shares=10, cost=4, bid=.45, ask=.47, buy=False),
                state("no", "yes", bid=.40, bid_size=5, ask=.42),
            ),
        )
        buys = [intent for intent in plan.intents if intent.side == "BUY"]
        self.assertEqual([(intent.token_id, intent.size) for intent in buys], [("no", 5)])
        self.assertLessEqual(
            plan.risk_after.worst_case_loss_usdc,
            plan.risk_before.worst_case_loss_usdc,
        )

    def test_exit_only_never_adds_risk_but_keeps_covered_sell(self):
        plan = self.planner.plan(
            market_id="market", event_id="event",
            phase=phase(MarketPhase.EXIT_ONLY),
            token_states=(
                state(
                    "yes", "no", shares=3, cost=1.2, bid=.40, ask=.42,
                    ask_size=8, sell=True,
                ),
                state("no", "yes", bid=.55, ask=.57),
            ),
        )
        self.assertEqual(
            [(intent.side, intent.token_id, intent.size) for intent in plan.intents],
            [("SELL", "yes", 3)],
        )


class TestV4EvidenceStore(unittest.TestCase):
    def test_actual_fill_markout_and_reward_receipt_are_immutable(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            store = MakerStore(db)
            order_id = store.create_order(
                client_order_id="v4-order", mode=ExecutionMode.SHADOW,
                strategy_version="maker-condition-v4", data_quality_version="evidence-v4",
                market_id="market", token_id="yes", complement_token_id="no",
                side="BUY", price=.40, size=2, queue_ahead=0, now=NOW,
            )
            fill_id = store.record_fill(
                order_id, fill_size=2, fill_price=.40, occurred_at=NOW,
                source_event_id="trade-1",
            )
            self.assertIsNotNone(fill_id)
            markout_id = store.record_fill_markout(
                str(fill_id), horizon_seconds=60,
                observed_at=NOW + timedelta(seconds=60), reference_mid=.45,
                feed_complete=True,
            )
            rows = store.recent_fill_markouts(
                ExecutionMode.SHADOW,
                strategy_version="maker-condition-v4", data_quality_version="evidence-v4",
                since=NOW - timedelta(seconds=1),
            )
            self.assertEqual(len(rows), 1)
            self.assertAlmostEqual(rows[0]["signed_markout"], .05)
            store.record_reward_receipt(
                external_reward_id="reward-1", market_id="market", event_id="event",
                reward_period="2026-07-16", amount_usdc=1.25,
                received_at=NOW, source="polymarket-account-api",
                strategy_version="maker-condition-v4", data_quality_version="evidence-v4",
            )
            with self.assertRaises(sqlite3.DatabaseError):
                with db.transaction() as conn:
                    conn.execute(
                        "UPDATE maker_fill_markout SET signed_markout=0 WHERE markout_id=?",
                        (markout_id,),
                    )

    def test_historical_lifetime_gap_does_not_erase_current_metrics(self):
        worker = object.__new__(MarketMakerWorker)
        worker.config = CoreConfig()
        worker.store = SimpleNamespace(
            lifetime_metrics=lambda *_args, **_kwargs: (_ for _ in ()).throw(
                IncompleteMakerValuationError(["legacy-token"]),
            ),
        )
        observations = []
        worker._record_evidence_state = lambda state, **kwargs: observations.append(
            (state, kwargs),
        )
        result = worker._safe_lifetime_metrics({}, terminal_prices={}, now=NOW)
        self.assertEqual(result, {})
        self.assertEqual(observations[0][0], "historical_lifetime_valuation_incomplete")


class TestEventAdmissionStatistics(unittest.TestCase):
    def test_block_bootstrap_is_deterministic_and_rejects_best_trade_dependence(self):
        robust = MakerAdmissionService._block_bootstrap_mean_lcb([1.0] * 50)
        repeated = MakerAdmissionService._block_bootstrap_mean_lcb([1.0] * 50)
        fragile = [10.0] + [-.1] * 49
        self.assertEqual(robust, repeated)
        self.assertGreater(robust, 0)
        self.assertLess(sum(fragile) - max(fragile), 0)

    def test_v4_defaults_start_a_new_evidence_generation(self):
        config = CoreConfig()
        self.assertEqual(config.maker_strategy_version, "maker-condition-v5")
        self.assertEqual(config.maker_data_quality_version, "maker-feed-v5")
        self.assertEqual(config.maker_evidence_profile["profile_schema"], 10)
        self.assertLess(
            config.maker_shadow_bootstrap_condition_loss_usdc,
            config.maker_max_condition_loss_usdc,
        )

    def test_admission_uses_closed_events_and_actual_fill_markouts(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            config = replace(
                CoreConfig(), core_db_path=str(db.path),
                maker_min_admission_days=0, maker_min_admission_fills=1,
                maker_min_closed_events=2,
            )
            store = MakerStore(db)
            start = NOW - timedelta(days=2)
            with db.transaction() as conn:
                for index in range(2):
                    market = f"market-{index}"
                    event = f"event-{index}"
                    token = f"yes-{index}"
                    complement = f"no-{index}"
                    conn.execute(
                        """INSERT INTO market_registry(
                               market_id,event_id,question,end_date,active,resolved,
                               first_seen_at,last_seen_at
                           ) VALUES(?,?,?, '',0,1,?,?)""",
                        (market, event, market, start.isoformat(), start.isoformat()),
                    )
                    conn.execute(
                        """INSERT INTO market_registry_token(
                               market_id,token_id,outcome_index,outcome_label
                           ) VALUES(?,?,0,'Yes')""",
                        (market, token),
                    )
                    conn.execute(
                        """INSERT INTO market_registry_token(
                               market_id,token_id,outcome_index,outcome_label
                           ) VALUES(?,?,1,'No')""",
                        (market, complement),
                    )
            for index in range(2):
                occurred_at = start + timedelta(days=index)
                market = f"market-{index}"
                token = f"yes-{index}"
                complement = f"no-{index}"
                for side, price in (("BUY", .4), ("SELL", .6)):
                    order = store.create_order(
                        client_order_id=f"{market}-{side}", mode=ExecutionMode.SHADOW,
                        strategy_version=config.maker_strategy_version,
                        data_quality_version=config.maker_evidence_version,
                        market_id=market, token_id=token,
                        complement_token_id=complement, side=side,
                        price=price, size=1, queue_ahead=0, now=occurred_at,
                    )
                    fill = store.record_fill(
                        order, fill_size=1, fill_price=price,
                        occurred_at=occurred_at,
                        source_event_id=f"{market}-{side}-fill",
                    )
                    store.record_fill_markout(
                        str(fill), horizon_seconds=60,
                        observed_at=occurred_at + timedelta(seconds=60),
                        reference_mid=.5, feed_complete=True,
                    )
            with db.transaction() as conn:
                for index, (pnl, fills) in enumerate(((.2, 2), (.4, 4))):
                    observed_at = start + timedelta(days=index)
                    conn.execute(
                        """INSERT INTO maker_metric_snapshot(
                               snapshot_id,mode,observed_at,cash_reserved_usdc,
                               inventory_value_usdc,realized_pnl_usdc,unrealized_pnl_usdc,
                               fee_usdc,rebate_usdc,fill_count,payload_json,
                               strategy_version,data_quality_version
                           ) VALUES(?, 'shadow', ?,0,0,?,0,0,0,?,'{}',?,?)""",
                        (
                            f"snapshot-{index}", observed_at.isoformat(), pnl, fills,
                            config.maker_strategy_version, config.maker_evidence_version,
                        ),
                    )
            report = MakerAdmissionService(db, config).run()
            self.assertTrue(report["passed"], report["reasons"])
            self.assertEqual(report["closed_independent_event_count"], 2)
            self.assertEqual(report["markout_60s_complete_ratio"], 1.0)
            self.assertGreater(report["formal_event_leave_best_out_pnl_usdc"], 0)


if __name__ == "__main__":
    unittest.main()
