"""Tests for the market-making strategy and book builder."""

from __future__ import annotations

import unittest
from concurrent.futures import Future
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

from trading_core.book_builder import BookHealth, LiveOrderBookManager, OrderBook, BookLevel
from trading_core.market_maker import MarketMakerStrategy, estimate_sigma
from trading_core.config import CoreConfig
from trading_core.contracts import CanonicalEvent, ContractError, ExecutionMode, iso_utc, stable_id, utc_now
from trading_core.database import TradingCoreDB
from trading_core.event_store import EventStore
from trading_core.maker_store import IncompleteMakerValuationError, MakerStore
from trading_core.maker_worker import MarketMakerWorker, TargetMarket
from trading_core.maker_gate import MakerLiveGate
from trading_core.maker_user_stream import MakerUserStream
from trading_core.maker_admission import MakerAdmissionService
from trading_core.maker_order_control_store import MakerOrderControlStore
from trading_core.maker_market_phase import MarketPhase
from trading_core.maker_quote_intent import PriceTickRange, QuoteIntent, QuotePurpose
from trading_core.market_lifecycle import MarketLifecycleStore
from trading_core.maker_order_lifecycle import (
    HealthState,
    OrderLifecycleState,
    QuoteIntentEnvelope,
    decide_order_lifecycle,
)
from trading_core.venues import ShadowVenue


class TestOrderBook(unittest.TestCase):
    """OrderBook data structure tests."""

    def test_empty_book(self):
        book = OrderBook(token_id="abc")
        self.assertIsNone(book.best_bid())
        self.assertIsNone(book.best_ask())
        self.assertEqual(book.mid_price(), 0.0)
        self.assertFalse(book.is_two_sided())

    def test_two_sided_book(self):
        book = OrderBook(
            token_id="abc",
            bids=[BookLevel(price=0.48, size=100), BookLevel(price=0.45, size=200)],
            asks=[BookLevel(price=0.52, size=150), BookLevel(price=0.55, size=100)],
        )
        self.assertTrue(book.is_two_sided())
        self.assertEqual(book.best_bid().price, 0.48)
        self.assertEqual(book.best_ask().price, 0.52)
        self.assertEqual(book.mid_price(), 0.50)
        self.assertAlmostEqual(book.spread(), 0.04)
        self.assertAlmostEqual(book.depth_usdc("BUY", 2), 0.48 * 100 + 0.45 * 200)

    def test_one_sided_book(self):
        book = OrderBook(token_id="abc", bids=[BookLevel(price=0.48, size=100)])
        self.assertFalse(book.is_two_sided())


class TestBookManager(unittest.TestCase):
    """LiveOrderBookManager event application tests."""

    def test_apply_snapshot_creates_book(self):
        mgr = LiveOrderBookManager()
        event = _make_snapshot_event(
            token_id="abc",
            bids=[{"price": "0.48", "size": "100"}],
            asks=[{"price": "0.52", "size": "150"}],
        )
        mgr.apply_event(event)
        book = mgr.book("abc")
        self.assertIsNotNone(book)
        self.assertTrue(book.is_two_sided())
        self.assertEqual(book.best_bid().price, 0.48)
        self.assertEqual(book.best_ask().price, 0.52)

    def test_apply_delta_updates_level(self):
        mgr = LiveOrderBookManager()
        mgr.apply_event(_make_snapshot_event(
            "abc",
            bids=[{"price": "0.48", "size": "100"}],
            asks=[{"price": "0.52", "size": "150"}],
        ))
        mgr.apply_event(_make_delta_event("abc", side="BUY", price=0.48, size=200))
        book = mgr.book("abc")
        self.assertEqual(book.best_bid().size, 200)

    def test_apply_delta_removes_level(self):
        mgr = LiveOrderBookManager()
        mgr.apply_event(_make_snapshot_event(
            "abc",
            bids=[{"price": "0.48", "size": "100"}],
            asks=[{"price": "0.52", "size": "150"}],
        ))
        mgr.apply_event(_make_delta_event("abc", side="BUY", price=0.48, size=0))
        book = mgr.book("abc")
        self.assertEqual(len(book.bids), 0)

    def test_reconcile_from_rest(self):
        mgr = LiveOrderBookManager()
        mgr.reconcile_from_rest("xyz", [{"price": 0.40, "size": 50}], [{"price": 0.60, "size": 50}])
        book = mgr.book("xyz")
        self.assertIsNotNone(book)
        self.assertEqual(book.best_bid().price, 0.40)
        self.assertEqual(book.best_ask().price, 0.60)

    def test_continuous_ws_keeps_unchanged_snapshot_current(self):
        manager = LiveOrderBookManager()
        now = utc_now()
        manager.apply_event(_make_snapshot_event(
            "quiet",
            bids=[{"price": ".45", "size": "100"}],
            asks=[{"price": ".55", "size": "100"}],
            ts=now - timedelta(minutes=5),
        ))
        ws_health = manager.health(
            "quiet", max_age_seconds=60, require_ws=True,
            transport_healthy=True,
            connection_epoch=(now - timedelta(minutes=6)).isoformat(),
            gap_open=False,
        )
        self.assertTrue(ws_health.ready)
        self.assertTrue(ws_health.fresh)

        rest_health = manager.health(
            "quiet", max_age_seconds=60, require_ws=False,
        )
        self.assertFalse(rest_health.ready)
        self.assertFalse(rest_health.fresh)


class TestMarketMakerStrategy(unittest.TestCase):
    """Avellaneda-Stoikov quote computation tests."""

    def _make_book(self, bid=0.48, ask=0.52):
        return OrderBook(
            token_id="abc",
            bids=[BookLevel(price=bid, size=100)],
            asks=[BookLevel(price=ask, size=100)],
        )

    def test_basic_quote(self):
        strategy = MarketMakerStrategy(gamma=0.1, min_spread=0.02, order_size_usdc=5.0)
        book = self._make_book(0.48, 0.52)
        quote = strategy.quote(book, inventory_shares=0.0, sigma=0.03)
        self.assertIsNotNone(quote)
        self.assertGreater(quote.bid_price, 0)
        self.assertLess(quote.bid_price, quote.ask_price)
        self.assertGreater(quote.spread, 0)
        self.assertLess(quote.bid_price, 0.48 + 1e-9)
        self.assertGreater(quote.ask_price, 0.52 - 1e-9)
        self.assertLessEqual(quote.bid_price * quote.bid_size, 5.0 + 1e-9)
        self.assertIn("inventory_aware_touch", quote.reason)

    def test_small_long_inventory_uses_reservation_skewed_ask(self):
        strategy = MarketMakerStrategy(gamma=0.5, min_spread=0.02, order_size_usdc=5.0)
        book = self._make_book(0.48, 0.52)
        quote_neutral = strategy.quote(book, inventory_shares=0.0, sigma=0.05)
        quote_long = strategy.quote(book, inventory_shares=1.0, sigma=0.05)
        self.assertIsNotNone(quote_neutral)
        self.assertIsNotNone(quote_long)
        self.assertLess(quote_long.ask_price, quote_neutral.ask_price + 1e-9)
        self.assertLess(quote_long.bid_price, quote_neutral.bid_price + 1e-9)

    def test_markout_anchors_half_spread(self):
        strategy = MarketMakerStrategy(gamma=0.1, min_spread=0.01, max_spread=0.15, order_size_usdc=5.0)
        book = self._make_book(0.48, 0.52)
        quote_no_markout = strategy.quote(book, inventory_shares=0.0, sigma=0.03)
        quote_adverse = strategy.quote(
            book, inventory_shares=0.0, sigma=0.03,
            markout_60s=-0.05, exit_half_spread=0.02,
        )
        self.assertIsNotNone(quote_no_markout)
        self.assertIsNotNone(quote_adverse)
        self.assertGreater(quote_adverse.spread, quote_no_markout.spread + 1e-9)

    def test_positive_markout_does_not_widen_spread(self):
        strategy = MarketMakerStrategy(gamma=0.1, min_spread=0.01, max_spread=0.15, order_size_usdc=5.0)
        book = self._make_book(0.48, 0.52)
        quote_baseline = strategy.quote(book, inventory_shares=0.0, sigma=0.03)
        quote_positive = strategy.quote(
            book, inventory_shares=0.0, sigma=0.03,
            markout_60s=0.02, exit_half_spread=0.02,
        )
        self.assertIsNotNone(quote_baseline)
        self.assertIsNotNone(quote_positive)
        self.assertAlmostEqual(quote_positive.spread, quote_baseline.spread, places=6)

    def test_per_token_buy_markout_widens_bid_more_than_ask(self):
        strategy = MarketMakerStrategy(gamma=0.1, min_spread=0.01, max_spread=0.15, order_size_usdc=5.0)
        book = self._make_book(0.48, 0.52)
        quote_buy_adverse = strategy.quote(
            book, inventory_shares=0.0, sigma=0.03,
            markout_60s_buy=-0.08, exit_half_spread_buy=0.02,
        )
        self.assertIsNotNone(quote_buy_adverse)
        self.assertGreater(quote_buy_adverse.bid_half_spread, quote_buy_adverse.ask_half_spread + 1e-9)
        self.assertGreater(quote_buy_adverse.bid_half_spread, 0.05)

    def test_per_token_sell_markout_widens_ask_more_than_bid(self):
        strategy = MarketMakerStrategy(gamma=0.1, min_spread=0.01, max_spread=0.15, order_size_usdc=5.0)
        book = self._make_book(0.48, 0.52)
        quote_sell_adverse = strategy.quote(
            book, inventory_shares=0.0, sigma=0.03,
            markout_60s_sell=-0.08, exit_half_spread_sell=0.02,
        )
        self.assertIsNotNone(quote_sell_adverse)
        self.assertGreater(quote_sell_adverse.ask_half_spread, quote_sell_adverse.bid_half_spread + 1e-9)
        self.assertGreater(quote_sell_adverse.ask_half_spread, 0.05)

    def test_per_token_asymmetric_markout_produces_asymmetric_spread(self):
        strategy = MarketMakerStrategy(gamma=0.1, min_spread=0.01, max_spread=0.15, order_size_usdc=5.0)
        book = self._make_book(0.48, 0.52)
        quote = strategy.quote(
            book, inventory_shares=0.0, sigma=0.03,
            markout_60s_buy=-0.10, exit_half_spread_buy=0.02,
            markout_60s_sell=-0.02, exit_half_spread_sell=0.02,
        )
        self.assertIsNotNone(quote)
        self.assertGreater(quote.bid_half_spread, quote.ask_half_spread + 0.02)

    def test_per_token_markout_exposes_half_spread_fields(self):
        strategy = MarketMakerStrategy(gamma=0.1, min_spread=0.01, max_spread=0.15, order_size_usdc=5.0)
        book = self._make_book(0.48, 0.52)
        quote = strategy.quote(book, inventory_shares=0.0, sigma=0.03)
        self.assertIsNotNone(quote)
        self.assertGreater(quote.bid_half_spread, 0)
        self.assertGreater(quote.ask_half_spread, 0)
        self.assertAlmostEqual(quote.bid_half_spread, quote.ask_half_spread, places=6)

    def test_per_token_markout_legacy_compatibility(self):
        strategy = MarketMakerStrategy(gamma=0.1, min_spread=0.01, max_spread=0.15, order_size_usdc=5.0)
        book = self._make_book(0.48, 0.52)
        quote_legacy = strategy.quote(
            book, inventory_shares=0.0, sigma=0.03,
            markout_60s=-0.05, exit_half_spread=0.02,
        )
        self.assertIsNotNone(quote_legacy)
        self.assertGreater(quote_legacy.spread, 0)

    def test_quote_returns_none_for_one_sided_book(self):
        strategy = MarketMakerStrategy()
        book = OrderBook(token_id="abc", bids=[BookLevel(price=0.48, size=100)])
        quote = strategy.quote(book, inventory_shares=0.0)
        self.assertIsNone(quote)

    def test_inventory_skew(self):
        strategy = MarketMakerStrategy(gamma=0.5, min_spread=0.02, order_size_usdc=5.0)
        book = self._make_book(0.48, 0.52)
        quote_long = strategy.quote(book, inventory_shares=100.0, sigma=0.05)
        self.assertIsNotNone(quote_long)
        # With a large long inventory, the strategy should skew toward selling
        # (lower ask to attract buyers, or lower bid to avoid buying more)
        self.assertLess(quote_long.bid_price, 0.50)

    def test_max_inventory_triggers_reduce_mode(self):
        strategy = MarketMakerStrategy(
            gamma=0.1, min_spread=0.02,
            order_size_usdc=5.0, max_inventory_usdc=10.0,
        )
        book = self._make_book(0.48, 0.52)
        quote = strategy.quote(book, inventory_shares=100.0, sigma=0.03)
        self.assertIsNotNone(quote)
        self.assertIn("inventory_reduce", quote.reason)

    def test_quote_does_not_cross(self):
        strategy = MarketMakerStrategy(gamma=0.01, min_spread=0.001, max_spread=0.01, order_size_usdc=5.0)
        book = self._make_book(0.49, 0.51)
        quote = strategy.quote(book, inventory_shares=0.0, sigma=0.01)
        self.assertIsNotNone(quote)
        self.assertLess(quote.bid_price, quote.ask_price)
        # Bid should not be above best_ask
        self.assertLessEqual(quote.bid_price, 0.51 - 0.001)
        # Ask should not be below best_bid
        self.assertGreaterEqual(quote.ask_price, 0.49 + 0.001)


class TestSigmaEstimation(unittest.TestCase):
    """Volatility estimation tests."""

    def test_empty_prices(self):
        self.assertEqual(estimate_sigma([]), 0.01)

    def test_few_prices(self):
        self.assertEqual(estimate_sigma([0.5, 0.5]), 0.01)

    def test_normal_prices(self):
        prices = [0.50, 0.51, 0.49, 0.52, 0.48, 0.50, 0.51, 0.49, 0.50, 0.51]
        sigma = estimate_sigma(prices)
        self.assertGreater(sigma, 0)


class TestMakerDurability(unittest.TestCase):
    def test_unresolved_command_reconciliation_precedes_mutating_risk_guard(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            worker = MarketMakerWorker(
                replace(CoreConfig(), core_db_path=str(db.path)),
                ShadowVenue(),
                db=db,
            )
            with (
                patch.object(
                    worker,
                    "_reconcile_unresolved_execution_commands",
                    return_value=([{"reason": "test unresolved submit"}], True),
                ),
                patch.object(worker, "_apply_global_terminal_risk_guard") as guard,
            ):
                result = worker.run_once()
            guard.assert_not_called()
            self.assertEqual(result.gate_status, "blocked")
            self.assertEqual(result.orders_submitted, 0)

    def test_strategy_inventory_and_metrics_are_evidence_version_isolated(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            store = MakerStore(db)
            now = utc_now()
            for strategy, evidence, size in (("maker-as-v2", "feed-v1", 7.0), ("maker-as-v3", "feed-v2", 3.0)):
                order = store.create_order(
                    client_order_id=f"{strategy}-{evidence}", mode=ExecutionMode.SHADOW,
                    strategy_version=strategy, data_quality_version=evidence,
                    market_id="m1", token_id="yes", complement_token_id="no",
                    side="BUY", price=.4, size=size, queue_ahead=0, now=now,
                )
                store.transition(order, "RESTING", "accepted", exchange_order_id=order, now=now)
                store.record_fill(
                    order, fill_size=size, fill_price=.4, occurred_at=now,
                    source_event_id=f"fill-{strategy}",
                )
            current = store.inventory(
                ExecutionMode.SHADOW, "yes",
                strategy_version="maker-as-v3", data_quality_version="feed-v2",
            )
            self.assertEqual(current.shares, 3.0)
            exit_order = store.create_order(
                client_order_id="maker-as-v3-covered-exit", mode=ExecutionMode.SHADOW,
                strategy_version="maker-as-v3", data_quality_version="feed-v2",
                market_id="m1", token_id="yes", complement_token_id="no",
                side="SELL", price=.6, size=2.0, queue_ahead=0, now=now,
            )
            store.transition(exit_order, "RESTING", "covered exit", exchange_order_id=exit_order, now=now)
            metrics = store.snapshot_metrics(
                ExecutionMode.SHADOW, {"yes": .5},
                strategy_version="maker-as-v3", data_quality_version="feed-v2",
            )
            self.assertEqual(metrics["fill_count"], 1)
            self.assertAlmostEqual(metrics["inventory_value_usdc"], 1.5)
            self.assertEqual(metrics["cash_reserved_usdc"], 0.0)
            with self.assertRaises(IncompleteMakerValuationError):
                store.snapshot_metrics(
                    ExecutionMode.SHADOW, {},
                    strategy_version="maker-as-v3", data_quality_version="feed-v2",
                )

    def test_store_rejects_fill_that_would_create_naked_sell_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            store = MakerStore(db)
            order = store.create_order(
                client_order_id="naked-sell", mode=ExecutionMode.SHADOW,
                strategy_version="maker-as-v3", data_quality_version="feed-v2",
                market_id="m1", token_id="yes", complement_token_id="no",
                side="SELL", price=.6, size=2, queue_ahead=0,
            )
            store.transition(order, "RESTING", "accepted", exchange_order_id=order)
            with self.assertRaisesRegex(ValueError, "naked versioned inventory"):
                store.record_fill(
                    order, fill_size=2, fill_price=.6, occurred_at=utc_now(),
                    source_event_id="naked-fill",
                )

    def test_exposure_trim_preserves_inventory_reducing_sell(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "maker.sqlite3")
            db.migrate()
            config = replace(CoreConfig(), core_db_path=str(db.path))
            store = MakerStore(db)
            for side, price, size in (("BUY", .4, 100.0), ("SELL", .6, 10.0)):
                order = store.create_order(
                    client_order_id=f"trim-{side}", mode=ExecutionMode.SHADOW,
                    strategy_version=config.maker_strategy_version,
                    data_quality_version=config.maker_evidence_version,
                    market_id="m1", token_id="yes", complement_token_id="no",
                    side=side, price=price, size=size, queue_ahead=0,
                    metadata={"evidence_version": config.maker_evidence_version},
                )
                store.transition(order, "RESTING", "accepted", exchange_order_id=order)
            worker = MarketMakerWorker(
                config, ShadowVenue(), db=db, state_file=root / "state.json",
            )
            kept_risk, canceled, errors = worker._trim_order_exposure(
                ["yes"], max_order_risk=10.0,
            )
            self.assertEqual((kept_risk, canceled, errors), (0.0, 1, 0))
            active = store.active_orders(
                "yes", mode=ExecutionMode.SHADOW,
                strategy_version=config.maker_strategy_version,
                data_quality_version=config.maker_evidence_version,
            )
            self.assertEqual([row["side"] for row in active], ["SELL"])

    def test_buy_markout_uses_only_actual_fill_projection_evidence(self):
        worker = object.__new__(MarketMakerWorker)
        worker._fill_markout_cache = {
            "yes": {"BUY": {1: [(.02, .4)], 60: [(-.01, .4), (.03, .4)]}},
        }
        one, ten, sixty = worker._maker_markouts("yes", maker_side="BUY")
        self.assertAlmostEqual(one, .02)
        self.assertIsNone(ten)
        self.assertAlmostEqual(sixty, .01)

    def test_cached_markout_60s_by_side_reads_side_specific_evidence(self):
        worker = object.__new__(MarketMakerWorker)
        worker._fill_markout_cache = {
            "yes": {
                "BUY": {60: [(-0.03, 0.50)] * 35},
                "SELL": {60: [(-0.01, 0.50)] * 35},
            },
        }
        worker._economics = SimpleNamespace(
            policy=SimpleNamespace(min_ev_samples=30),
        )
        buy_markout = worker._cached_markout_60s_by_side("yes", "BUY")
        sell_markout = worker._cached_markout_60s_by_side("yes", "SELL")
        self.assertAlmostEqual(buy_markout, -0.03)
        self.assertAlmostEqual(sell_markout, -0.01)
        self.assertIsNone(worker._cached_markout_60s_by_side("nope", "BUY"))

    def test_trade_history_is_time_bounded_not_last_fifty_bounded(self):
        worker = object.__new__(MarketMakerWorker)
        worker._trade_history = {}
        start = utc_now() - timedelta(seconds=75)
        for index in range(100):
            worker._remember_trade(SimpleNamespace(
                token_id="yes", price=.4, economic_side="SELL",
                shares=2.5, notional_usdc=1.0,
                available_at=start + timedelta(milliseconds=500 * index),
            ))
        self.assertEqual(len(worker._trade_history["yes"]), 100)
        self.assertLessEqual(
            (worker._trade_history["yes"][-1][3] - worker._trade_history["yes"][0][3]).total_seconds(),
            60,
        )

    def test_trade_history_records_shares_not_notional(self):
        worker = object.__new__(MarketMakerWorker)
        worker._trade_history = {}
        now = utc_now()
        worker._remember_trade(SimpleNamespace(
            token_id="yes", price=.4, economic_side="SELL",
            shares=10.0, notional_usdc=4.0, available_at=now,
        ))
        self.assertEqual(worker._trade_history["yes"][0][2], 10.0)

    def test_queue_flow_requires_a_full_current_connection_window(self):
        worker = object.__new__(MarketMakerWorker)
        worker.config = CoreConfig()
        now = utc_now()
        worker._trade_history = {
            "yes": [(.39, "SELL", 10.0, now - timedelta(seconds=30))],
        }
        sparse = worker._queue_flow_evidence(
            "yes", side="BUY", price=.40, tick=.01, now=now,
            connection_epoch=iso_utc(now - timedelta(minutes=5)),
        )
        self.assertEqual(len(sparse.same_price_volume_blocks), 5)
        self.assertFalse(sparse.empirical_evidence_complete)
        self.assertEqual(sparse.strictly_through_rate_per_second, 0.0)
        complete = worker._queue_flow_evidence(
            "yes", side="BUY", price=.40, tick=.01, now=now,
            connection_epoch=iso_utc(now - timedelta(minutes=13)),
        )
        self.assertEqual(len(complete.same_price_volume_blocks), 12)
        self.assertTrue(complete.empirical_evidence_complete)

    def test_live_feed_loss_is_immediately_unrecoverable_without_redundant_source(self):
        worker = object.__new__(MarketMakerWorker)
        worker.config = replace(CoreConfig(), mode=ExecutionMode.LIVE)
        worker.book_manager = LiveOrderBookManager()
        now = utc_now()
        worker.book_manager.apply_event(_make_snapshot_event(
            "yes", [{"price": ".45", "size": "10"}],
            [{"price": ".55", "size": "10"}], ts=now,
        ))
        state = worker._health_state(SimpleNamespace(
            ready=False, token_id="yes", last_update_at=iso_utc(now),
            snapshot_at=iso_utc(now),
        ), now=now)
        self.assertEqual(state, HealthState.UNRECOVERABLE)

    def test_unchanged_mid_is_retained_once_per_second_for_markouts(self):
        worker = object.__new__(MarketMakerWorker)
        worker.config = CoreConfig()
        worker._mid_history = {}
        worker.book_manager = SimpleNamespace(book=lambda _token: OrderBook(
            token_id="yes",
            bids=[BookLevel(price=.4, size=10)],
            asks=[BookLevel(price=.6, size=10)],
        ))
        # Anchor the fixture to a whole second so the 100 ms sample cannot
        # cross a wall-clock second boundary and make this test flaky.
        start = utc_now().replace(microsecond=0)
        worker._remember_mid("yes", start)
        worker._remember_mid("yes", start + timedelta(milliseconds=100))
        worker._remember_mid("yes", start + timedelta(seconds=1.1))
        self.assertEqual(len(worker._mid_history["yes"]), 2)
        self.assertEqual([mid for _at, mid in worker._mid_history["yes"]], [.5, .5])

    def test_exit_depth_uses_bids_and_research_requires_complete_arrival_evidence(self):
        worker = object.__new__(MarketMakerWorker)
        worker.config = CoreConfig()
        worker._maker_markouts = lambda *_args, **_kwargs: (None, None, None)
        book = OrderBook(
            token_id="yes",
            bids=[BookLevel(price=.4, size=10)],
            asks=[BookLevel(price=.6, size=100)],
        )
        market = TargetMarket("m1", ("yes", "no"), 10000, (utc_now() + timedelta(days=7)).isoformat(), 0, 0, 0)
        stats = worker._market_statistics(
            market, "yes", book, bid_price=.4, bid_size=5, arrival_rate=0,
        )
        self.assertAlmostEqual(stats.exit_depth_usdc, 4.0)
        economics = type("Economics", (), {
            "economically_eligible": True, "score": 100.0,
            "evidence_ratio": .9,
            "missing_fields": ("maker_markout_1s",),
        })()
        self.assertFalse(worker._buy_score_allowed(economics, stats))
        self.assertEqual(worker._order_risk({"size": 10, "filled_size": 0, "price": .6, "side": "SELL"}), 0.0)

    def test_forward_evidence_allows_only_optional_one_second_markout(self):
        worker = object.__new__(MarketMakerWorker)
        worker.config = CoreConfig()
        stats = type("Statistics", (), {"trade_arrival_rate_per_minute": 2.0})()

        def economics(*, missing=(), ratio=1.0, score=60.0, eligible=True):
            return type("Economics", (), {
                "economically_eligible": eligible,
                "score": score,
                "evidence_ratio": ratio,
                "missing_fields": missing,
            })()

        one_second_missing = economics(missing=("maker_markout_1s",), ratio=.9)
        self.assertTrue(worker._forward_evidence_complete(one_second_missing, stats))
        self.assertTrue(worker._buy_score_allowed(one_second_missing, stats))
        for field in ("maker_markout_10s", "maker_markout_60s"):
            incomplete = economics(missing=(field,), ratio=.9)
            self.assertFalse(worker._forward_evidence_complete(incomplete, stats))
            self.assertTrue(worker._buy_score_allowed(incomplete, stats))
        non_markout_missing = economics(missing=("exit_depth_usdc",), ratio=.9)
        self.assertFalse(worker._buy_score_allowed(non_markout_missing, stats))
        multiple_missing = economics(
            missing=("maker_markout_1s", "maker_markout_10s"), ratio=.8,
        )
        self.assertTrue(worker._buy_score_allowed(multiple_missing, stats))

        worker.config = replace(CoreConfig(), mode=ExecutionMode.SHADOW)
        research = economics(score=40.0, eligible=False)
        self.assertTrue(worker._buy_score_allowed(research, stats))
        worker.config = replace(CoreConfig(), mode=ExecutionMode.LIVE)
        self.assertFalse(worker._buy_score_allowed(research, stats))
        self.assertFalse(worker._buy_score_allowed(multiple_missing, stats))

    def test_research_cold_start_channel_allows_zero_arrival_low_score(self):
        stats = SimpleNamespace(trade_arrival_rate_per_minute=0.0)
        economics = SimpleNamespace(
            economically_eligible=False,
            expected_value_eligible=False,
            evidence_ratio=0.3,
            missing_fields=("maker_markout_10s", "maker_markout_60s"),
            score=15.0,
        )
        worker = object.__new__(MarketMakerWorker)
        worker.config = replace(CoreConfig(), mode=ExecutionMode.SHADOW)
        self.assertTrue(worker._buy_score_allowed(economics, stats))

    def test_research_cold_start_channel_requires_positive_ticket(self):
        stats = SimpleNamespace(trade_arrival_rate_per_minute=0.0)
        economics = SimpleNamespace(
            economically_eligible=False,
            expected_value_eligible=False,
            evidence_ratio=0.3,
            missing_fields=("maker_markout_10s", "maker_markout_60s"),
            score=15.0,
        )
        worker = object.__new__(MarketMakerWorker)
        worker.config = replace(
            CoreConfig(), mode=ExecutionMode.SHADOW, research_ticket_usdc=0.0,
        )
        self.assertFalse(worker._buy_score_allowed(economics, stats))

    def test_research_cold_start_channel_excludes_live_mode(self):
        stats = SimpleNamespace(trade_arrival_rate_per_minute=0.0)
        economics = SimpleNamespace(
            economically_eligible=True,
            expected_value_eligible=True,
            evidence_ratio=0.3,
            missing_fields=("maker_markout_10s",),
            score=80.0,
        )
        worker = object.__new__(MarketMakerWorker)
        worker.config = replace(CoreConfig(), mode=ExecutionMode.LIVE)
        self.assertFalse(worker._buy_score_allowed(economics, stats))

    def test_research_cold_start_channel_requires_research_enabled(self):
        stats = SimpleNamespace(trade_arrival_rate_per_minute=0.0)
        economics = SimpleNamespace(
            economically_eligible=False,
            expected_value_eligible=False,
            evidence_ratio=0.3,
            missing_fields=("maker_markout_10s",),
            score=15.0,
        )
        worker = object.__new__(MarketMakerWorker)
        worker.config = replace(
            CoreConfig(),
            mode=ExecutionMode.SHADOW,
            maker_research_enabled=False,
            maker_evidence_generation="production-1",
            maker_markout_model_source_version=CoreConfig().maker_evidence_version,
            maker_markout_model_artifact_id="artifact-frozen-1",
        )
        self.assertFalse(worker._buy_score_allowed(economics, stats))

    def test_research_cold_start_channel_inactive_when_evidence_complete(self):
        stats = SimpleNamespace(trade_arrival_rate_per_minute=2.0)
        economics = SimpleNamespace(
            economically_eligible=True,
            expected_value_eligible=True,
            evidence_ratio=1.0,
            missing_fields=("maker_markout_1s",),
            score=60.0,
        )
        worker = object.__new__(MarketMakerWorker)
        worker.config = replace(CoreConfig(), mode=ExecutionMode.SHADOW)
        self.assertTrue(worker._buy_score_allowed(economics, stats))

    def test_stale_trades_do_not_keep_arrival_evidence_alive(self):
        worker = object.__new__(MarketMakerWorker)
        old = utc_now() - timedelta(minutes=31)
        worker._trade_history = {"yes": [(.4, "SELL", 10.0, old)]}
        prices, toxicity, sensitivity = worker._market_state("yes")
        self.assertEqual(prices, [])
        self.assertEqual(toxicity, 0.0)
        self.assertEqual(sensitivity, 80.0)
        self.assertEqual(worker._compatible_trade_arrival_rate("yes", taker_side="SELL"), 0.0)

    def test_local_feed_gap_does_not_reset_unaffected_admission_history(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            config = replace(
                CoreConfig(), core_db_path=str(db.path), maker_min_admission_days=0,
                maker_min_admission_fills=1,
            )
            store = MakerStore(db)
            order = store.create_order(
                client_order_id="gap-order", mode=ExecutionMode.SHADOW,
                strategy_version=config.maker_strategy_version,
                data_quality_version=config.maker_evidence_version,
                market_id="affected", token_id="yes", complement_token_id="no",
                side="BUY", price=.4, size=2, queue_ahead=0,
                now=datetime(2026, 7, 2, tzinfo=timezone.utc),
            )
            store.transition(
                order, "CANCELED", "token market feed gap",
                now=datetime(2026, 7, 2, tzinfo=timezone.utc),
            )
            with db.transaction() as conn:
                for snapshot_id, observed_at, pnl, fills in (
                    ("before-gap", "2026-07-01T00:00:00Z", 0, 0),
                    ("after-gap", "2026-07-03T00:00:00Z", 1, 2),
                ):
                    conn.execute(
                        """INSERT INTO maker_metric_snapshot(
                               snapshot_id,mode,observed_at,cash_reserved_usdc,inventory_value_usdc,
                               realized_pnl_usdc,unrealized_pnl_usdc,fee_usdc,rebate_usdc,
                               fill_count,payload_json,strategy_version,data_quality_version
                           ) VALUES(?, 'shadow', ?, 0, 0, ?, 0, 0, 0, ?, '{}', ?, ?)""",
                        (
                            snapshot_id, observed_at, pnl, fills,
                            config.maker_strategy_version, config.maker_evidence_version,
                        ),
                    )
            report = MakerAdmissionService(db, config).run()
            self.assertEqual(report["fill_count"], 2)
            self.assertGreaterEqual(report["days"], 2.0)
            self.assertEqual(report["gap_censored_order_count"], 1)
            self.assertEqual(report["gap_censored_order_ratio"], 1.0)
            self.assertTrue(any("gap-censored order ratio" in reason for reason in report["reasons"]))

    def test_sparse_complete_points_do_not_count_as_complete_exposure_days(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            config = replace(
                CoreConfig(), core_db_path=str(db.path), maker_min_admission_days=1,
                maker_min_admission_fills=1,
            )
            with db.transaction() as conn:
                for snapshot_id, observed_at, pnl, fills in (
                    ("sparse-1", "2026-07-01T00:00:00Z", 0, 0),
                    ("sparse-2", "2026-07-03T00:00:00Z", 2, 2),
                ):
                    conn.execute(
                        """INSERT INTO maker_metric_snapshot(
                               snapshot_id,mode,observed_at,cash_reserved_usdc,inventory_value_usdc,
                               realized_pnl_usdc,unrealized_pnl_usdc,fee_usdc,rebate_usdc,
                               fill_count,payload_json,strategy_version,data_quality_version
                           ) VALUES(?, 'shadow', ?, 0, 0, ?, 0, 0, 0, ?, '{}', ?, ?)""",
                        (snapshot_id, observed_at, pnl, fills, config.maker_strategy_version, config.maker_evidence_version),
                    )
                    conn.execute(
                        """INSERT INTO maker_evidence_observation(
                               observation_id,mode,strategy_version,data_quality_version,
                               observed_at,state,complete,payload_json
                           ) VALUES(?, 'shadow', ?, ?, ?, 'metric_snapshot', 1, '{}')""",
                        ("obs-" + snapshot_id, config.maker_strategy_version, config.maker_evidence_version, observed_at),
                    )
            report = MakerAdmissionService(db, config).run()
            self.assertEqual(report["complete_evidence_exposure_days"], 0.0)
            self.assertTrue(any("complete evidence exposure days" in reason for reason in report["reasons"]))

    def test_evidence_profile_fingerprint_binds_feed_and_execution_config(self):
        base = CoreConfig()
        self.assertEqual(base.maker_evidence_version, CoreConfig().maker_evidence_version)
        self.assertTrue(base.maker_evidence_profile["require_ws"])
        self.assertNotEqual(
            base.maker_evidence_version,
            replace(base, maker_require_ws=False).maker_evidence_version,
        )
        self.assertNotEqual(
            base.maker_evidence_version,
            replace(base, maker_shadow_queue_fraction=0.5).maker_evidence_version,
        )

    def test_clean_generation_reads_frozen_research_model_without_sharing_evidence(self):
        research = CoreConfig()
        production = replace(
            research,
            maker_evidence_generation="production-1",
            maker_markout_model_source_version=research.maker_evidence_version,
            maker_markout_model_artifact_id="artifact-frozen-1",
            maker_research_enabled=False,
        )
        production.validate()
        self.assertNotEqual(
            research.maker_evidence_version, production.maker_evidence_version,
        )
        self.assertEqual(
            production.maker_markout_model_evidence_version,
            research.maker_evidence_version,
        )

        calls = []
        worker = object.__new__(MarketMakerWorker)
        worker.config = production
        worker.store = SimpleNamespace(load_markout_model_artifact=lambda artifact_id: (
            calls.append(artifact_id) or {
                "source_mode": "shadow",
                "strategy_version": production.maker_strategy_version,
                "data_quality_version": research.maker_evidence_version,
                "model_schema": "side-price-decile-hierarchical-v1",
            },
            [],
        ))
        worker._refresh_fill_markout_cache(utc_now() - timedelta(days=28))
        self.assertEqual(calls, ["artifact-frozen-1"])

    def test_research_disabled_generation_requires_a_pinned_model(self):
        with self.assertRaises(ContractError):
            replace(CoreConfig(), maker_research_enabled=False).validate()

    def test_research_disabled_shadow_does_not_authorize_cold_start_buy(self):
        research = CoreConfig()
        worker = object.__new__(MarketMakerWorker)
        worker.config = replace(
            research,
            maker_evidence_generation="production-1",
            maker_markout_model_source_version=research.maker_evidence_version,
            maker_markout_model_artifact_id="artifact-frozen-1",
            maker_research_enabled=False,
        )
        economics = SimpleNamespace(
            economically_eligible=True,
            expected_value_eligible=False,
            evidence_ratio=1.0,
            missing_fields=("markout_60s",),
            score=100.0,
        )
        statistics = SimpleNamespace(trade_arrival_rate_per_minute=1.0)
        self.assertFalse(worker._buy_score_allowed(economics, statistics))

    def test_frozen_stratum_supports_an_unseen_token_in_shadow_and_live(self):
        research = CoreConfig()
        for mode in (ExecutionMode.SHADOW, ExecutionMode.LIVE):
            worker = object.__new__(MarketMakerWorker)
            worker.config = replace(
                research,
                mode=mode,
                maker_evidence_generation="production-1",
                maker_markout_model_source_version=research.maker_evidence_version,
                maker_markout_model_artifact_id="artifact-frozen-1",
                maker_research_enabled=False,
            )
            worker._fill_markout_cache = {}
            worker._fill_markout_strata = {
                ("price", "BUY", 4): {60: [(-.01, .49)] * 30},
            }
            rows = worker._markout_rows(
                "new-token", maker_side="BUY", horizon=60, candidate_price=.47,
            )
            self.assertEqual(len(rows), 30)
            evidence, sample_count, stderr = worker._maker_markout_evidence(
                "new-token", maker_side="BUY", candidate_price=.40,
            )
            # A historical fill at .49 followed by a -.01 relative markout
            # cannot become a fictitious +.08 edge merely because another
            # token currently quotes at .40.
            self.assertAlmostEqual(evidence[2], -.01)
            self.assertEqual(sample_count, 30)
            self.assertAlmostEqual(stderr, 0.0)

    def test_markout_model_artifact_pins_exact_immutable_samples(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "artifact.sqlite3")
            db.migrate()
            config = CoreConfig()
            store = MakerStore(db)
            now = utc_now()
            order_id = store.create_order(
                client_order_id="artifact-order", mode=ExecutionMode.SHADOW,
                strategy_version=config.maker_strategy_version,
                data_quality_version=config.maker_evidence_version,
                market_id="m1", token_id="yes", complement_token_id="no",
                side="BUY", price=.45, size=100, queue_ahead=0,
            )
            for index in range(30):
                occurred = now - timedelta(hours=1, seconds=60 - index)
                fill_id = store.record_fill(
                    order_id, fill_size=1, fill_price=.45,
                    occurred_at=occurred, source_event_id=f"artifact-fill-{index}",
                )
                self.assertIsNotNone(fill_id)
                store.record_fill_markout(
                    str(fill_id), horizon_seconds=60,
                    observed_at=occurred + timedelta(seconds=60),
                    reference_mid=.46, feed_complete=True,
                    projector_version="actual-fill-markout-v1",
                )
            manifest = store.freeze_markout_model_artifact(
                strategy_version=config.maker_strategy_version,
                data_quality_version=config.maker_evidence_version,
                trained_from=now - timedelta(hours=2), trained_through=now,
            )
            loaded, rows = store.load_markout_model_artifact(manifest["artifact_id"])
            self.assertEqual((loaded["sample_count"], len(rows)), (30, 30))
            with self.assertRaises(sqlite3.IntegrityError):
                with db.transaction() as conn:
                    conn.execute(
                        "UPDATE maker_markout_model_artifact SET sample_count=1 WHERE artifact_id=?",
                        (manifest["artifact_id"],),
                    )

    def test_execution_partition_does_not_cancel_another_evidence_generation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "maker.sqlite3")
            db.migrate()
            config = replace(CoreConfig(), core_db_path=str(db.path))
            previous = replace(config, maker_require_ws=False)
            store = MakerStore(db)
            order_id = store.create_order(
                client_order_id="old-profile", mode=ExecutionMode.SHADOW,
                strategy_version=config.maker_strategy_version, market_id="m1",
                token_id="yes", complement_token_id="no", side="BUY",
                price=.45, size=10, queue_ahead=0,
                metadata={"evidence_version": previous.maker_evidence_version},
            )
            store.transition(order_id, "RESTING", "accepted", exchange_order_id="shadow")
            worker = MarketMakerWorker(
                config, ShadowVenue(), db=db,
                state_file=root / "state.json",
            )
            canceled, errors = worker._cancel_stale_strategy_orders()
            self.assertEqual((canceled, errors), (0, 0))
            self.assertEqual(len(store.active_orders()), 1)

    def _two_market_worker(self, root: Path, db: TradingCoreDB, now: datetime):
        tokens = ("yes-1", "no-1", "yes-2", "no-2")
        token_file = root / "active-token-ids.txt"
        token_file.write_text("\n".join(tokens) + "\n", encoding="utf-8")
        catalog = root / "active-markets.json"
        catalog.write_text(json.dumps({"markets": [
            {
                "market_id": "m1", "token_ids": ["yes-1", "no-1"],
                "liquidity_usdc": 100000,
                "end_date": (now + timedelta(days=3)).isoformat(),
                "reward_pool_usdc": 20,
            },
            {
                "market_id": "m2", "token_ids": ["yes-2", "no-2"],
                "liquidity_usdc": 100000,
                "end_date": (now + timedelta(days=3)).isoformat(),
                "reward_pool_usdc": 10,
            },
        ]}), encoding="utf-8")
        manager = LiveOrderBookManager()
        snapshot_at = now - timedelta(seconds=2)
        for market_id, market_tokens in (("m1", tokens[:2]), ("m2", tokens[2:])):
            for token in market_tokens:
                manager.apply_event(_make_snapshot_event(
                    token,
                    bids=[{"price": ".45", "size": "1000"}],
                    asks=[{"price": ".55", "size": "1000"}],
                    ts=snapshot_at,
                    market_id=market_id,
                ))

        generation = stable_id(
            "clob_subscription", {"tokens": sorted(tokens), "shard_size": 2},
        )[-12:]
        epoch = now - timedelta(seconds=5)
        checked_at = now - timedelta(seconds=1)
        events = EventStore(db)
        for shard in range(2):
            events.record_watermark(
                source="clob_market_ws", stream=f"market:{generation}:{shard}",
                covered_from=epoch, covered_until=checked_at,
                observed_count=10, cursor="10", complete=True, checked_at=checked_at,
                details={"generation": generation, "shard": shard, "asset_count": 2},
            )
        events.record_watermark(
            source="clob_market_ws", stream="market",
            covered_from=epoch, covered_until=checked_at,
            observed_count=20, cursor=generation, complete=True, checked_at=checked_at,
            details={"generation": generation, "shard_count": 2},
        )
        config = replace(
            CoreConfig(), core_db_path=str(db.path), maker_market_catalog_path=str(catalog),
            maker_max_markets=2, maker_min_markets=2,
            maker_min_market_liquidity_usdc=1000,
            maker_min_book_depth_usdc=10, maker_book_stale_seconds=60,
        )
        with patch.dict("os.environ", {"POLYMARKET_CORE_CLOB_SHARD_SIZE": "2"}):
            worker = MarketMakerWorker(
                config, ShadowVenue(), db=db, book_manager=manager,
                token_file=token_file, catalog_file=catalog,
                state_file=root / "state.json", rest_reconcile_interval=9999,
            )
        worker._last_rest_reconcile = __import__("time").monotonic()
        return worker, manager, events, generation, epoch

    def test_worker_targets_are_bounded_by_hot_subscription(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "maker.sqlite3")
            db.migrate()
            worker, _manager, _events, _generation, _epoch = self._two_market_worker(
                root, db, utc_now(),
            )
            worker.token_file.write_text("yes-1\nno-1\n", encoding="utf-8")
            targets = worker._load_targets()
            self.assertEqual([market.market_id for market in targets], ["m1"])
            self.assertEqual(set(targets[0].token_ids), {"yes-1", "no-1"})

    def test_rest_reconcile_is_bounded_and_rotates(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "maker.sqlite3")
            db.migrate()
            worker = MarketMakerWorker(
                replace(CoreConfig(), core_db_path=str(db.path), maker_require_ws=False),
                ShadowVenue(), db=db, state_file=root / "state.json",
                rest_reconcile_interval=5, rest_reconcile_max_tokens=2,
                rest_reconcile_timeout=.25,
            )
            payload = {
                "bids": [{"price": .45, "size": 100}],
                "asks": [{"price": .55, "size": 100}],
                "raw": {},
            }
            with patch("trading_core.maker_worker.PolymarketCLOBAPI") as api:
                api.return_value.order_book.return_value = payload
                worker._reconcile_books(["a", "b", "c", "d"])
                for future in list(worker._rest_futures):
                    future.result(timeout=1)
                worker._reconcile_books(["a", "b", "c", "d"])
                self.assertEqual(api.return_value.order_book.call_count, 2)
                self.assertEqual(api.call_args.kwargs["timeout"], .25)
                worker._last_rest_reconcile = 0
                worker._reconcile_books(["a", "b", "c", "d"])
                for future in list(worker._rest_futures):
                    future.result(timeout=1)
                worker._reconcile_books(["a", "b", "c", "d"])
                self.assertEqual(api.return_value.order_book.call_count, 4)
            self.assertEqual(
                {token for token in ("a", "b", "c", "d") if worker.book_manager.book(token)},
                {"a", "b", "c", "d"},
            )

    def test_late_rest_response_cannot_overwrite_newer_ws_book(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "maker.sqlite3")
            db.migrate()
            manager = LiveOrderBookManager()
            now = utc_now()
            manager.apply_event(_make_snapshot_event(
                "yes", [{"price": ".45", "size": "100"}],
                [{"price": ".55", "size": "100"}], ts=now - timedelta(seconds=2),
            ))
            worker = MarketMakerWorker(
                replace(CoreConfig(), core_db_path=str(db.path), maker_require_ws=False),
                ShadowVenue(), db=db, book_manager=manager,
                state_file=root / "state.json", rest_reconcile_interval=9999,
            )
            submitted_update = manager.book("yes").last_update_ts
            future = Future()
            worker._rest_futures[future] = ("yes", submitted_update)
            manager.apply_event(_make_delta_event(
                "yes", "BUY", .46, 25, ts=now - timedelta(seconds=1),
            ))
            future.set_result({
                "bids": [{"price": .30, "size": 10}],
                "asks": [{"price": .70, "size": 10}],
                "raw": {},
            })
            worker._last_rest_reconcile = __import__("time").monotonic()
            worker._reconcile_books(["yes"])
            self.assertEqual(manager.book("yes").best_bid().price, .46)
            self.assertEqual(manager.book("yes").best_ask().price, .55)

    def test_hydration_uses_newest_window_and_snapshot_anchor(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "maker.sqlite3")
            db.migrate()
            events = EventStore(db)
            now = utc_now()
            events.append(_make_snapshot_event(
                "yes", [{"price": ".10", "size": "10"}],
                [{"price": ".90", "size": "10"}], ts=now - timedelta(minutes=20),
            ))
            events.append(_make_delta_event(
                "yes", "BUY", .11, 10, ts=now - timedelta(minutes=19),
            ))
            fresh_snapshot = _make_snapshot_event(
                "yes", [{"price": ".45", "size": "100"}],
                [{"price": ".55", "size": "100"}], ts=now - timedelta(seconds=2),
            )
            events.append(fresh_snapshot)
            events.append(_make_delta_event(
                "yes", "BUY", .46, 25, ts=now - timedelta(seconds=1),
            ))
            worker = MarketMakerWorker(
                replace(CoreConfig(), core_db_path=str(db.path), maker_require_ws=False),
                ShadowVenue(), db=db, state_file=root / "state.json",
                hydrate_event_limit=2,
            )
            worker._hydrate_recent_events({"yes"})
            book = worker.book_manager.book("yes")
            self.assertIsNotNone(book)
            self.assertEqual(book.best_bid().price, .46)
            self.assertEqual(book.last_ws_snapshot_ts, fresh_snapshot.available_at.isoformat())

    def test_restart_catches_up_shadow_trades_without_regressing_hydrated_book(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "maker.sqlite3")
            db.migrate()
            now = utc_now()
            config = replace(CoreConfig(), core_db_path=str(db.path), maker_require_ws=False)
            store = MakerStore(db)
            order_id = store.create_order(
                client_order_id="restart-order", mode=ExecutionMode.SHADOW,
                strategy_version=config.maker_strategy_version,
                data_quality_version=config.maker_evidence_version,
                market_id="m1", token_id="yes", complement_token_id="no",
                side="BUY", price=.45, size=2, queue_ahead=0,
                now=now - timedelta(seconds=15),
            )
            store.transition(
                order_id, "RESTING", "accepted", exchange_order_id="shadow",
                now=now - timedelta(seconds=15),
            )
            trade_at = now - timedelta(seconds=10)
            events = EventStore(db)
            events.append_many([
                _make_snapshot_event(
                    "yes", [{"price": ".10", "size": "10"}],
                    [{"price": ".90", "size": "10"}], ts=now - timedelta(seconds=20),
                ),
                _make_delta_event("yes", "BUY", .20, 10, ts=now - timedelta(seconds=19)),
                CanonicalEvent(
                    event_id="restart-trade", source="clob_market_ws", source_id="restart-trade-source",
                    event_time=trade_at, available_at=trade_at, ingested_at=trade_at,
                    event_type="CLOB_TRADE", market_id="m1", token_id="yes",
                    economic_side="SELL", shares=10, notional_usdc=4, price=.40,
                    normalizer_version="test", quality="complete", payload={},
                ),
                _make_snapshot_event(
                    "yes", [{"price": ".45", "size": "100"}],
                    [{"price": ".55", "size": "100"}], ts=now - timedelta(seconds=2),
                ),
                _make_delta_event("yes", "BUY", .46, 25, ts=now - timedelta(seconds=1)),
            ])
            worker = MarketMakerWorker(
                config,
                ShadowVenue(), db=db, state_file=root / "state.json",
            )
            store.set_cursor(worker._worker_name, 0)
            worker._hydrate_recent_events({"yes"})
            self.assertEqual(worker.book_manager.book("yes").best_bid().price, .46)
            self.assertEqual(worker._consume_market_events({"yes"}), 1)
            self.assertEqual(worker.book_manager.book("yes").best_bid().price, .46)
            self.assertEqual(worker._consume_market_events({"yes"}), 0)
            self.assertEqual(store.inventory(ExecutionMode.SHADOW, "yes").shares, 2)

    def test_first_cursor_starts_at_hydration_highwater_without_event_race(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "maker.sqlite3")
            db.migrate()
            now = utc_now()
            config = replace(CoreConfig(), core_db_path=str(db.path), maker_require_ws=False)
            store = MakerStore(db)
            order_id = store.create_order(
                client_order_id="race-order", mode=ExecutionMode.SHADOW,
                strategy_version=config.maker_strategy_version,
                data_quality_version=config.maker_evidence_version,
                market_id="m1", token_id="yes", complement_token_id="no",
                side="BUY", price=.45, size=2, queue_ahead=0,
                now=now - timedelta(seconds=5),
            )
            store.transition(order_id, "RESTING", "accepted", exchange_order_id="shadow", now=now - timedelta(seconds=5))
            events = EventStore(db)
            events.append(_make_snapshot_event(
                "yes", [{"price": ".45", "size": "100"}],
                [{"price": ".55", "size": "100"}], ts=now - timedelta(seconds=2),
            ))
            worker = MarketMakerWorker(
                config,
                ShadowVenue(), db=db, state_file=root / "state.json",
            )
            worker._hydrate_recent_events({"yes"})
            trade_at = now - timedelta(seconds=1)
            events.append(CanonicalEvent(
                event_id="race-trade", source="clob_market_ws", source_id="race-trade-source",
                event_time=trade_at, available_at=trade_at, ingested_at=trade_at,
                event_type="CLOB_TRADE", market_id="m1", token_id="yes",
                economic_side="SELL", shares=10, notional_usdc=4, price=.40,
                normalizer_version="test", quality="complete", payload={},
            ))
            self.assertEqual(worker._consume_market_events({"yes"}), 1)
            self.assertEqual(store.inventory(ExecutionMode.SHADOW, "yes").shares, 2)

    def test_new_hot_token_is_hydrated_without_replaying_existing_tokens(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "maker.sqlite3")
            db.migrate()
            now = utc_now()
            events = EventStore(db)
            events.append(_make_snapshot_event(
                "a", [{"price": ".45", "size": "100"}],
                [{"price": ".55", "size": "100"}], ts=now - timedelta(seconds=2),
            ))
            worker = MarketMakerWorker(
                replace(CoreConfig(), core_db_path=str(db.path), maker_require_ws=False),
                ShadowVenue(), db=db, state_file=root / "state.json",
            )
            worker._hydrate_recent_events({"a"})
            first_update = worker.book_manager.book("a").last_update_ts
            events.append(_make_snapshot_event(
                "b", [{"price": ".40", "size": "100"}],
                [{"price": ".60", "size": "100"}], ts=now - timedelta(seconds=1),
            ))
            worker._hydrate_recent_events({"a", "b"})
            self.assertEqual(worker.book_manager.book("a").last_update_ts, first_update)
            self.assertEqual(worker.book_manager.book("b").best_bid().price, .40)
            self.assertEqual(worker._hydrated_tokens, {"a", "b"})

    def test_ws_only_cold_start_quotes_without_rest_dependency(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "maker.sqlite3")
            db.migrate()
            now = utc_now()
            seed, _manager, _watermarks, _generation, _epoch = self._two_market_worker(
                root, db, now,
            )
            EventStore(db).append_many([
                _make_snapshot_event(
                    token,
                    [{"price": ".45", "size": "1000"}],
                    [{"price": ".55", "size": "1000"}],
                    ts=now - timedelta(seconds=1), market_id=market_id,
                )
                for market_id, tokens in (
                    ("m1", ("yes-1", "no-1")),
                    ("m2", ("yes-2", "no-2")),
                )
                for token in tokens
            ])
            with patch.dict("os.environ", {"POLYMARKET_CORE_CLOB_SHARD_SIZE": "2"}):
                fresh = MarketMakerWorker(
                    seed.config, ShadowVenue(), db=db,
                    token_file=seed.token_file, catalog_file=seed.catalog_file,
                    state_file=root / "cold-state.json", rest_reconcile_interval=5,
                )
                with patch("trading_core.maker_worker.PolymarketCLOBAPI") as api:
                    api.return_value.order_book.side_effect = AssertionError("REST must not be required")
                    with patch.object(fresh, "_buy_score_allowed", return_value=True):
                        result = fresh.run_once()
            self.assertEqual(result.orders_submitted, 4, result)
            self.assertEqual(result.resting_count, 4)
            api.return_value.order_book.assert_not_called()

    def test_admission_fails_without_forward_metrics(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            result = MakerAdmissionService(db, CoreConfig()).run()
            self.assertFalse(result["passed"])
            conn = db.connect()
            try:
                row = conn.execute("SELECT passed FROM admission_run").fetchone()
            finally:
                conn.close()
            self.assertEqual(row[0], 0)

    def test_research_orders_are_explicitly_excluded_from_production_admission(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            config = replace(CoreConfig(), core_db_path=str(db.path))
            now = utc_now()
            intent = QuoteIntent(
                market_id="m1", event_id="e1", token_id="yes",
                complement_token_id="no", side="BUY",
                purpose=QuotePurpose.RESEARCH_ENTRY,
                price_range=PriceTickRange(.44, .45, .01),
                minimum_remaining_size=1, target_remaining_size=10,
                maximum_remaining_size=10, expected_net_ev_lcb_usdc=0,
                condition_risk_permitted=True, portfolio_risk_permitted=True,
                market_phase=MarketPhase.NORMAL,
                issued_at=now, valid_until=now + timedelta(minutes=5),
                strategy_version=config.maker_strategy_version,
                evidence_version=config.maker_evidence_version,
                watermark_identity="watermark",
            )
            revision = MakerOrderControlStore(db).record_quote_intent(
                mode=ExecutionMode.SHADOW, intent=intent,
            )
            MakerStore(db).create_order(
                client_order_id="research-order", mode=ExecutionMode.SHADOW,
                strategy_version=config.maker_strategy_version,
                data_quality_version=config.maker_evidence_version,
                market_id="m1", token_id="yes", complement_token_id="no",
                side="BUY", price=.45, size=10, queue_ahead=0,
                metadata={"quote_intent_revision_id": revision},
            )
            report = MakerAdmissionService(db, config).run()
            self.assertFalse(report["passed"])
            self.assertEqual(report["research_order_count"], 1)

    def test_live_gate_fails_closed_without_boundaries(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            decision = MakerLiveGate(db, "maker-test", environment={}).evaluate(5)
            self.assertFalse(decision.allowed)

    def test_live_arm_reservation_releases_undispatched_budget(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            now = utc_now()
            order = MakerStore(db).create_order(
                client_order_id="live-prepared", mode=ExecutionMode.LIVE,
                strategy_version="maker-test", data_quality_version="feed-test",
                market_id="m1", token_id="yes", complement_token_id="no",
                side="BUY", price=.5, size=10, queue_ahead=0,
            )
            with db.transaction() as conn:
                conn.execute(
                    """INSERT INTO live_arm(
                           arm_id,issued_at,expires_at,max_total_usdc,max_order_usdc,
                           consumed_usdc,operator_hash,reason
                       ) VALUES('arm',?,?,?,?,0,'operator','test')""",
                    (iso_utc(now), iso_utc(now + timedelta(hours=1)), 10.0, 5.0),
                )
            gate = MakerLiveGate(db, "maker-test")
            reservation = gate.reserve("arm", order, 5.0, now)
            conn = db.connect_read_only()
            try:
                self.assertEqual(conn.execute(
                    "SELECT consumed_usdc FROM live_arm WHERE arm_id='arm'"
                ).fetchone()[0], 5.0)
            finally:
                conn.close()
            self.assertTrue(gate.release_reservation(
                reservation_id=reservation, reason="not dispatched", now=now,
            ))
            conn = db.connect_read_only()
            try:
                self.assertEqual(conn.execute(
                    "SELECT consumed_usdc FROM live_arm WHERE arm_id='arm'"
                ).fetchone()[0], 0.0)
            finally:
                conn.close()

    def test_confirmed_user_fill_updates_live_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "maker.sqlite3")
            db.migrate()
            store = MakerStore(db)
            order = store.create_order(
                client_order_id="live-c1", mode=ExecutionMode.LIVE,
                strategy_version="maker-test", market_id="m1", token_id="yes",
                complement_token_id="no", side="BUY", price=.42, size=5, queue_ahead=0,
            )
            store.transition(order, "RESTING", "accepted", exchange_order_id="exchange-1")
            catalog = root / "catalog.json"
            catalog.write_text('{"markets":[]}', encoding="utf-8")
            count = MakerUserStream(db, catalog).apply_message({
                "event_type": "trade", "status": "CONFIRMED", "id": "trade-1",
                "matchtime": str(int(utc_now().timestamp())),
                "maker_orders": [{"order_id": "exchange-1", "matched_amount": "5", "price": ".42"}],
            })
            self.assertEqual(count, 1)
            self.assertEqual(store.inventory(ExecutionMode.LIVE, "yes").shares, 5)

    def test_fill_is_deduplicated_and_updates_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            store = MakerStore(db)
            order = store.create_order(
                client_order_id="c1", mode=ExecutionMode.SHADOW,
                strategy_version="maker-test", market_id="m1", token_id="yes",
                complement_token_id="no", side="BUY", price=0.4, size=10,
                queue_ahead=0,
            )
            store.transition(order, "RESTING", "accepted", exchange_order_id="e1")
            now = utc_now()
            first = store.record_fill(
                order, fill_size=5, fill_price=0.4, occurred_at=now,
                source_event_id="trade-1", metadata={"model": "trade-through-queue-v1"},
            )
            duplicate = store.record_fill(order, fill_size=5, fill_price=0.4, occurred_at=now, source_event_id="trade-1")
            self.assertIsNotNone(first)
            self.assertIsNone(duplicate)
            inventory = store.inventory(ExecutionMode.SHADOW, "yes")
            self.assertEqual(inventory.shares, 5)
            self.assertAlmostEqual(inventory.cost_basis_usdc, 2.0)
            lifetime = store.lifetime_metrics(ExecutionMode.SHADOW, {"yes": 0.4})
            self.assertFalse(lifetime["trusted_for_admission"])
            self.assertEqual(lifetime["untrusted_fill_count"], 1)
            self.assertEqual(store.open_inventory_tokens(ExecutionMode.SHADOW), ["yes"])
            self.assertEqual(store.invalidate_legacy_shadow_fill_evidence(now=now), 1)
            self.assertEqual(store.invalidate_legacy_shadow_fill_evidence(now=now), 0)
            self.assertEqual(store.open_inventory_tokens(ExecutionMode.SHADOW), [])
            quarantined = store.lifetime_metrics(ExecutionMode.SHADOW, {})
            self.assertEqual(quarantined["fill_count"], 0)
            self.assertEqual(quarantined["inventory_value_usdc"], 0.0)
            self.assertEqual(quarantined["untrusted_fill_count"], 1)

    def test_round_trip_realizes_spread(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            store = MakerStore(db)
            now = utc_now()
            for client, side, price in (("buy", "BUY", 0.4), ("sell", "SELL", 0.6)):
                order = store.create_order(
                    client_order_id=client, mode=ExecutionMode.SHADOW,
                    strategy_version="maker-test", market_id="m1", token_id="yes",
                    complement_token_id="no", side=side, price=price, size=10,
                    queue_ahead=0, now=now,
                )
                store.transition(order, "RESTING", "accepted", exchange_order_id=client, now=now)
                store.record_fill(order, fill_size=10, fill_price=price, occurred_at=now, source_event_id=client)
            inventory = store.inventory(ExecutionMode.SHADOW, "yes")
            self.assertEqual(inventory.shares, 0)
            self.assertAlmostEqual(inventory.realized_pnl_usdc, 2.0)

    def test_worker_uses_catalog_and_persists_orders(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "maker.sqlite3")
            db.migrate()
            catalog = root / "active-markets.json"
            catalog.write_text(json.dumps({"markets": [{
                "market_id": "m1", "token_ids": ["yes", "no"],
                "liquidity_usdc": 100000,
                "end_date": (utc_now() + timedelta(days=3)).isoformat(),
                "reward_pool_usdc": 10,
            }]}), encoding="utf-8")
            manager = LiveOrderBookManager()
            manager.reconcile_from_rest("yes", [{"price": .45, "size": 1000}], [{"price": .55, "size": 1000}])
            manager.reconcile_from_rest("no", [{"price": .45, "size": 1000}], [{"price": .55, "size": 1000}])
            config = replace(
                CoreConfig(), core_db_path=str(db.path), maker_market_catalog_path=str(catalog),
                maker_max_markets=1, maker_min_market_liquidity_usdc=1000,
                maker_min_markets=1,
                maker_require_ws=False,
                maker_min_book_depth_usdc=10, maker_book_stale_seconds=60,
                maker_order_size_usdc=5.0, maker_max_total_exposure_usdc=10.0,
            )
            worker = MarketMakerWorker(
                config, ShadowVenue(), db=db, book_manager=manager,
                catalog_file=catalog, state_file=root / "state.json",
                rest_reconcile_interval=9999,
            )
            worker._last_rest_reconcile = __import__("time").monotonic()
            with patch.object(worker, "_buy_score_allowed", return_value=True):
                result = worker.run_once()
            self.assertEqual(result.orders_submitted, 2)
            active = MakerStore(db).active_orders()
            self.assertEqual(len(active), 2)
            self.assertEqual({row["side"] for row in active}, {"BUY"})
            self.assertGreater(
                sum(worker._order_risk(row) for row in active),
                9.9,
            )
            self.assertEqual(
                {row["strategy_version"] for row in active},
                {config.maker_strategy_version},
            )
            with patch.object(worker, "_buy_score_allowed", return_value=True):
                stable = worker.run_once()
            self.assertEqual(stable.orders_submitted, 0)
            self.assertEqual(stable.orders_canceled, 0)
            self.assertEqual(stable.resting_count, 2)
            conn = db.connect_read_only()
            try:
                self.assertEqual(
                    conn.execute("SELECT COUNT(*) FROM maker_quote_intent").fetchone()[0],
                    4,
                )
                self.assertEqual(
                    conn.execute("SELECT COUNT(*) FROM maker_order_decision").fetchone()[0],
                    4,
                )
                self.assertEqual(
                    conn.execute(
                        "SELECT COUNT(*) FROM maker_execution_command WHERE status='ACKED'"
                    ).fetchone()[0],
                    2,
                )
                self.assertEqual(
                    conn.execute(
                        "SELECT COUNT(*) FROM maker_execution_command WHERE order_id IS NOT NULL"
                    ).fetchone()[0],
                    2,
                )
                bindings = conn.execute(
                    """SELECT o.price,o.size,o.metadata_json,c.payload_json,
                              i.intent_id,i.revision_id,i.payload_json AS intent_payload
                         FROM maker_execution_command c
                         JOIN maker_order_decision d ON d.decision_id=c.decision_id
                         JOIN maker_quote_intent i ON i.revision_id=d.intent_revision_id
                         JOIN maker_order o ON o.order_id=c.order_id
                        WHERE c.command_type='SUBMIT'"""
                ).fetchall()
                self.assertEqual(len(bindings), 2)
                for binding in bindings:
                    order_metadata = json.loads(str(binding["metadata_json"]))
                    command_payload = json.loads(str(binding["payload_json"]))
                    intent_payload = json.loads(str(binding["intent_payload"]))
                    self.assertEqual(
                        order_metadata["quote_intent_id"], binding["intent_id"],
                    )
                    self.assertEqual(
                        order_metadata["quote_intent_revision_id"],
                        binding["revision_id"],
                    )
                    self.assertEqual(
                        command_payload["intent_revision_id"], binding["revision_id"],
                    )
                    self.assertEqual(
                        float(command_payload["price"]),
                        float(intent_payload["placement_price"]),
                    )
                    self.assertEqual(
                        float(binding["price"]),
                        float(intent_payload["placement_price"]),
                    )
                    self.assertEqual(float(command_payload["size"]), float(binding["size"]))
                self.assertEqual(
                    conn.execute(
                        """SELECT COUNT(*) FROM maker_execution_command
                             WHERE status IN ('PENDING','DISPATCHING','UNKNOWN')"""
                    ).fetchone()[0],
                    0,
                )
            finally:
                conn.close()
            observed = utc_now() + timedelta(milliseconds=10)
            EventStore(db).append(CanonicalEvent(
                event_id="trade-event-1", source="clob_market_ws", source_id="trade-source-1",
                event_time=observed, available_at=observed, ingested_at=observed,
                event_type="CLOB_TRADE", market_id="m1", token_id="yes",
                economic_side="SELL", shares=20, notional_usdc=8, price=.40,
                normalizer_version="test", quality="complete", payload={},
            ))
            with patch.object(worker, "_buy_score_allowed", return_value=True):
                second = worker.run_once()
            self.assertGreaterEqual(second.fills_recorded, 1)
            self.assertGreater(MakerStore(db).inventory(ExecutionMode.SHADOW, "yes").shares, 0)

    def test_incumbent_buys_are_revoked_when_portfolio_baseline_breaches_limit(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "maker.sqlite3")
            db.migrate()
            catalog = root / "active-markets.json"
            catalog.write_text(json.dumps({"markets": [{
                "market_id": "m1", "token_ids": ["yes", "no"],
                "liquidity_usdc": 100000,
                "end_date": (utc_now() + timedelta(days=3)).isoformat(),
                "reward_pool_usdc": 10,
            }]}), encoding="utf-8")
            manager = LiveOrderBookManager()
            manager.reconcile_from_rest(
                "yes", [{"price": .45, "size": 1000}], [{"price": .55, "size": 1000}],
            )
            manager.reconcile_from_rest(
                "no", [{"price": .45, "size": 1000}], [{"price": .55, "size": 1000}],
            )
            config = replace(
                CoreConfig(), core_db_path=str(db.path),
                maker_market_catalog_path=str(catalog), maker_max_markets=1,
                maker_min_market_liquidity_usdc=1000, maker_min_markets=1,
                maker_require_ws=False, maker_min_book_depth_usdc=10,
                maker_book_stale_seconds=60, maker_order_size_usdc=5.0,
                maker_max_total_exposure_usdc=10.0,
                maker_max_portfolio_worst_loss_usdc=.01,
            )
            worker = MarketMakerWorker(
                config, ShadowVenue(), db=db, book_manager=manager,
                catalog_file=catalog, state_file=root / "state.json",
                rest_reconcile_interval=9999,
            )
            worker._last_rest_reconcile = __import__("time").monotonic()
            store = MakerStore(db)
            now = utc_now()
            order_id = store.create_order(
                client_order_id="incumbent-over-portfolio-limit",
                mode=config.mode,
                strategy_version=config.maker_strategy_version,
                data_quality_version=config.maker_evidence_version,
                market_id="m1", token_id="yes", complement_token_id="no",
                side="BUY", price=.48, size=10.0, queue_ahead=0.0,
                metadata={
                    "evidence_version": config.maker_evidence_version,
                    "quote_intent_watermark": stable_id("maker_quote_watermark", {
                        "token_id": "yes",
                        "connection_epoch": "",
                        "data_quality_version": config.maker_evidence_version,
                    }),
                },
                now=now,
            )
            store.transition(
                order_id, "RESTING", "test incumbent",
                exchange_order_id="shadow-incumbent", now=now,
            )
            self.assertEqual(len(store.active_orders()), 1)
            suspect_health = {
                token_id: BookHealth(
                    token_id=token_id, ready=False, transport_healthy=True,
                    snapshot_current=False, fresh=True, two_sided=True,
                    gap_open=True, snapshot_at=iso_utc(now),
                    last_update_at=iso_utc(now), reason="test suspect feed",
                )
                for token_id in ("yes", "no")
            }
            with patch.object(
                worker, "_token_feed_health", return_value=suspect_health,
            ):
                closed = worker.run_once()
            self.assertEqual(closed.orders_submitted, 0)
            self.assertEqual(
                closed.orders_canceled,
                1,
                (closed, store.active_orders()),
            )
            self.assertEqual(closed.resting_count, 0)
            self.assertEqual(store.active_orders(), [])

    def test_unselected_inventory_is_in_global_portfolio_baseline(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "maker.sqlite3")
            db.migrate()
            catalog = root / "active-markets.json"
            catalog.write_text(json.dumps({"markets": [{
                "market_id": "m1", "token_ids": ["yes-1", "no-1"],
                "liquidity_usdc": 100000,
                "end_date": (utc_now() + timedelta(days=3)).isoformat(),
                "reward_pool_usdc": 10,
            }]}), encoding="utf-8")
            MarketLifecycleStore(db).register_active_markets([{
                "market_id": "m2", "token_ids": ["yes-2", "no-2"],
            }])
            manager = LiveOrderBookManager()
            for token_id in ("yes-1", "no-1"):
                manager.reconcile_from_rest(
                    token_id,
                    [{"price": .45, "size": 1000}],
                    [{"price": .55, "size": 1000}],
                )
            config = replace(
                CoreConfig(), core_db_path=str(db.path),
                maker_market_catalog_path=str(catalog), maker_max_markets=1,
                maker_min_market_liquidity_usdc=1000, maker_min_markets=1,
                maker_require_ws=False, maker_min_book_depth_usdc=10,
                maker_book_stale_seconds=60,
                maker_max_portfolio_worst_loss_usdc=.01,
            )
            store = MakerStore(db)
            now = utc_now()
            order_id = store.create_order(
                client_order_id="historical-inventory-m2", mode=config.mode,
                strategy_version=config.maker_strategy_version,
                data_quality_version=config.maker_evidence_version,
                market_id="m2", token_id="yes-2", complement_token_id="no-2",
                side="BUY", price=.48, size=10.0, queue_ahead=0.0, now=now,
            )
            store.transition(
                order_id, "RESTING", "test inventory",
                exchange_order_id="shadow-inventory", now=now,
            )
            store.record_fill(
                order_id, fill_size=10.0, fill_price=.48,
                occurred_at=now, source_event_id="inventory-fill-m2",
            )
            self.assertEqual(store.active_orders(), [])
            self.assertGreater(
                store.inventory(
                    config.mode, "yes-2",
                    strategy_version=config.maker_strategy_version,
                    data_quality_version=config.maker_evidence_version,
                ).shares,
                0,
            )
            worker = MarketMakerWorker(
                config, ShadowVenue(), db=db, book_manager=manager,
                catalog_file=catalog, state_file=root / "state.json",
                rest_reconcile_interval=9999,
            )
            worker._last_rest_reconcile = __import__("time").monotonic()
            with patch.object(worker, "_buy_score_allowed", return_value=True):
                result = worker.run_once()
            self.assertEqual(result.orders_submitted, 0)
            self.assertEqual(store.active_orders(), [])
            self.assertTrue(any(
                "global terminal-risk baseline" in str(detail.get("reason", ""))
                for detail in result.details
            ))

    def test_over_limit_risk_reducing_buy_survives_suspect_early_return(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "maker.sqlite3")
            db.migrate()
            catalog = root / "active-markets.json"
            catalog.write_text(json.dumps({"markets": [{
                "market_id": "m1", "token_ids": ["yes", "no"],
                "liquidity_usdc": 100000,
                "end_date": (utc_now() + timedelta(days=3)).isoformat(),
                "reward_pool_usdc": 10,
            }]}), encoding="utf-8")
            MarketLifecycleStore(db).register_active_markets([{
                "market_id": "m1", "token_ids": ["yes", "no"],
            }])
            manager = LiveOrderBookManager()
            manager.reconcile_from_rest(
                "yes", [{"price": .89, "size": 1000}], [{"price": .91, "size": 1000}],
            )
            manager.reconcile_from_rest(
                "no", [{"price": .04, "size": 1000}], [{"price": .06, "size": 1000}],
            )
            config = replace(
                CoreConfig(), core_db_path=str(db.path),
                maker_market_catalog_path=str(catalog), maker_min_markets=1,
                maker_min_market_liquidity_usdc=1000, maker_require_ws=False,
                maker_min_book_depth_usdc=1, maker_book_stale_seconds=60,
                maker_max_portfolio_worst_loss_usdc=10.0,
            )
            store = MakerStore(db)
            now = utc_now()
            inventory_order = store.create_order(
                client_order_id="high-cost-yes-inventory", mode=config.mode,
                strategy_version=config.maker_strategy_version,
                data_quality_version=config.maker_evidence_version,
                market_id="m1", token_id="yes", complement_token_id="no",
                side="BUY", price=.90, size=20.0, queue_ahead=0.0, now=now,
            )
            store.transition(
                inventory_order, "RESTING", "test inventory",
                exchange_order_id="shadow-yes", now=now,
            )
            store.record_fill(
                inventory_order, fill_size=20.0, fill_price=.90,
                occurred_at=now, source_event_id="high-cost-yes-fill",
            )
            hedge_order = store.create_order(
                client_order_id="risk-reducing-no-hedge", mode=config.mode,
                strategy_version=config.maker_strategy_version,
                data_quality_version=config.maker_evidence_version,
                market_id="m1", token_id="no", complement_token_id="yes",
                side="BUY", price=.05, size=20.0, queue_ahead=0.0,
                metadata={"evidence_version": config.maker_evidence_version}, now=now,
            )
            store.transition(
                hedge_order, "RESTING", "test hedge",
                exchange_order_id="shadow-no", now=now,
            )
            worker = MarketMakerWorker(
                config, ShadowVenue(), db=db, book_manager=manager,
                catalog_file=catalog, state_file=root / "state.json",
                rest_reconcile_interval=9999,
            )
            worker._last_rest_reconcile = __import__("time").monotonic()
            baseline = worker._global_portfolio_risk_baseline()
            self.assertGreater(baseline.total_worst_loss_usdc, 10.0)
            self.assertIn("m1", baseline.risk_reducing_buy_markets)
            suspect = {
                token_id: BookHealth(
                    token_id=token_id, ready=False, transport_healthy=True,
                    snapshot_current=False, fresh=True, two_sided=True,
                    gap_open=True, snapshot_at=iso_utc(now),
                    last_update_at=iso_utc(now), reason="test suspect feed",
                )
                for token_id in ("yes", "no")
            }
            with patch.object(worker, "_token_feed_health", return_value=suspect):
                result = worker.run_once()
            self.assertEqual(result.orders_submitted, 0)
            self.assertEqual(
                result.orders_canceled,
                0,
                (result, store.active_orders()),
            )
            self.assertEqual(
                [row["order_id"] for row in store.active_orders()],
                [hedge_order],
            )
            canceled, cancel_errors = worker._cancel_orders(
                "no", reason="test recovery re-entry",
            )
            self.assertEqual((canceled, cancel_errors), (1, 0))
            with patch.object(worker, "_buy_score_allowed", return_value=True):
                recovery = worker.run_once()
            self.assertGreaterEqual(recovery.orders_submitted, 1)
            self.assertTrue(
                any(
                    row["side"] == "BUY" and row["token_id"] == "no"
                    for row in store.active_orders()
                ),
                (recovery, store.active_orders()),
            )

    def test_submit_uses_only_the_quote_intent_canonical_price_and_size(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            config = replace(CoreConfig(), core_db_path=str(db.path))
            worker = MarketMakerWorker(config, ShadowVenue(), db=db)
            now = utc_now()
            market = TargetMarket(
                "m1", ("yes", "no"), 100000,
                (now + timedelta(days=3)).isoformat(), 10, 0, 0,
                event_id="event-1",
            )
            book = OrderBook(
                token_id="yes",
                bids=[BookLevel(price=.57, size=1000)],
                asks=[BookLevel(price=.59, size=1000)],
                tick_size=.01,
            )
            intent = QuoteIntent(
                market_id="m1", event_id="event-1", token_id="yes",
                complement_token_id="no", side="BUY", purpose=QuotePurpose.ENTRY,
                price_range=PriceTickRange(.56, .58, .01), placement_price=.57,
                minimum_remaining_size=8.0, target_remaining_size=8.68,
                maximum_remaining_size=9.0, expected_net_ev_lcb_usdc=.01,
                condition_risk_permitted=True, portfolio_risk_permitted=True,
                market_phase=MarketPhase.NORMAL, issued_at=now,
                valid_until=now + timedelta(minutes=5),
                strategy_version=config.maker_strategy_version,
                evidence_version=config.maker_evidence_version,
                watermark_identity="watermark-1",
            )
            control = MakerOrderControlStore(db)
            revision_id = control.record_quote_intent(
                mode=config.mode, intent=intent, metadata={"source": "test"},
            )
            lifecycle_state = OrderLifecycleState(
                health=HealthState.HEALTHY,
                has_working_order=False,
                intent=QuoteIntentEnvelope(
                    .56, .57, .58, 8.0, 8.68, 9.0, tick_size=.01,
                ),
            )
            decision_id = control.record_decision(
                mode=config.mode,
                strategy_version=config.maker_strategy_version,
                evidence_version=config.maker_evidence_version,
                state=lifecycle_state,
                decision=decide_order_lifecycle(lifecycle_state),
                observed_at=now,
                intent_revision_id=revision_id,
            )
            ok, reason = worker._submit(
                market, intent, book, decision_id=decision_id,
            )
            self.assertTrue(ok, reason)
            order = MakerStore(db).active_orders("yes")[0]
            self.assertEqual(float(order["price"]), .57)
            self.assertEqual(float(order["size"]), 8.68)
            self.assertTrue(intent.price_range.contains(float(order["price"])))
            self.assertTrue(
                intent.minimum_remaining_size
                <= float(order["size"])
                <= intent.maximum_remaining_size
            )
            metadata = json.loads(str(order["metadata_json"]))
            self.assertEqual(metadata["quote_intent_id"], intent.intent_id)
            self.assertEqual(
                metadata["quote_intent_revision_id"], intent.revision_id,
            )

            conflicted, conflict_reason = worker._submit(
                market,
                intent,
                book,
                decision_id=decision_id,
                diagnostics={"quote_intent_revision_id": "invented-revision"},
            )
            self.assertFalse(conflicted)
            self.assertIn("conflicts with immutable intent", conflict_reason)
            self.assertEqual(len(MakerStore(db).active_orders("yes")), 1)

            mismatched_book = replace(book, tick_size=.001)
            blocked, blocked_reason = worker._submit(
                market, intent, mismatched_book, decision_id=decision_id,
            )
            self.assertFalse(blocked)
            self.assertIn("tick sizes differ", blocked_reason)
            self.assertEqual(len(MakerStore(db).active_orders("yes")), 1)

            wrong_token_book = replace(book, token_id="no")
            wrong_token, wrong_token_reason = worker._submit(
                market, intent, wrong_token_book, decision_id=decision_id,
            )
            self.assertFalse(wrong_token)
            self.assertIn("book token identity mismatch", wrong_token_reason)
            self.assertEqual(len(MakerStore(db).active_orders("yes")), 1)

            crossing_book = replace(
                book,
                asks=[BookLevel(price=.57, size=1000)],
            )
            crossing, crossing_reason = worker._submit(
                market, intent, crossing_book, decision_id=decision_id,
            )
            self.assertFalse(crossing)
            self.assertIn("would cross", crossing_reason)
            self.assertEqual(len(MakerStore(db).active_orders("yes")), 1)

            sell_intent = QuoteIntent(
                market_id="m1", event_id="event-1", token_id="yes",
                complement_token_id="no", side="SELL", purpose=QuotePurpose.EXIT,
                price_range=PriceTickRange(.57, .58, .01), placement_price=.57,
                minimum_remaining_size=8.0, target_remaining_size=8.68,
                maximum_remaining_size=9.0, expected_net_ev_lcb_usdc=-.01,
                condition_risk_permitted=True, portfolio_risk_permitted=True,
                market_phase=MarketPhase.NORMAL, issued_at=now,
                valid_until=now + timedelta(minutes=5),
                strategy_version=config.maker_strategy_version,
                evidence_version=config.maker_evidence_version,
                watermark_identity="watermark-1",
            )
            sell_crossing = worker._submission_contract_error(
                market,
                sell_intent,
                book,
                price=.57,
                size=8.68,
                observed_at=now,
            )
            self.assertIn("SELL would cross", sell_crossing)

    def test_quote_intent_notional_cap_is_the_plan_lane_not_global_ticket(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            config = replace(
                CoreConfig(),
                core_db_path=str(db.path),
                maker_order_size_usdc=5.0,
            )
            worker = MarketMakerWorker(config, ShadowVenue(), db=db)
            now = utc_now()
            market = TargetMarket(
                "m1", ("yes", "no"), 100000,
                (now + timedelta(days=3)).isoformat(), 10, 0, 0,
                event_id="event-1",
            )
            book = OrderBook(
                token_id="yes",
                bids=[BookLevel(price=.19, size=1000)],
                asks=[BookLevel(price=.30, size=1000)],
                tick_size=.01,
            )
            health = BookHealth(
                token_id="yes", ready=True, transport_healthy=True,
                snapshot_current=True, fresh=True, two_sided=True,
                gap_open=False, connection_epoch=iso_utc(now),
            )
            intent = worker._quote_intent(
                market=market,
                token_id="yes",
                complement="no",
                side="BUY",
                price=.20,
                size=10.0,
                maximum_notional_usdc=2.0,
                purpose="complete_set_pair",
                expected_ev_lcb=.01,
                production_evidence_complete=True,
                phase=MarketPhase.NORMAL,
                condition_risk_permitted=True,
                portfolio_risk_permitted=True,
                health=health,
                book=book,
                inventory_shares=0.0,
                now=now,
            )
            self.assertAlmostEqual(intent.maximum_notional_usdc, 2.0)
            self.assertLess(
                intent.maximum_notional_usdc,
                config.maker_order_size_usdc,
            )

    def test_shadow_order_crossing_a_feed_gap_cannot_fill_after_reconnect(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            store = MakerStore(db)
            created = utc_now()
            config = replace(CoreConfig(), core_db_path=str(db.path), maker_require_ws=False)
            order = store.create_order(
                client_order_id="gap-order", mode=ExecutionMode.SHADOW,
                strategy_version="maker-as-v3", market_id="m1",
                token_id="yes", complement_token_id="no", side="BUY",
                price=.45, size=10, queue_ahead=0, now=created,
            )
            store.transition(order, "RESTING", "accepted", exchange_order_id="shadow", now=created)
            event_at = created + timedelta(seconds=2)
            trade = CanonicalEvent(
                event_id="post-gap-trade", source="clob_market_ws", source_id="post-gap-source",
                event_time=event_at, available_at=event_at, ingested_at=event_at,
                event_type="CLOB_TRADE", market_id="m1", token_id="yes",
                economic_side="SELL", shares=100, notional_usdc=40, price=.40,
                normalizer_version="test", quality="complete", payload={},
            )
            worker = MarketMakerWorker(config, ShadowVenue(), db=db)
            self.assertEqual(
                worker._apply_shadow_trade(
                    trade, minimum_created_at=created + timedelta(seconds=1),
                ),
                0,
            )
            self.assertEqual(MakerStore(db).active_orders("yes")[0]["status"], "RESTING")

    def test_touch_trade_queue_depletion_is_atomic_idempotent_and_zero_fill_safe(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            store = MakerStore(db)
            created = utc_now()
            config = replace(CoreConfig(), core_db_path=str(db.path), maker_require_ws=False)
            order = store.create_order(
                client_order_id="queued-order", mode=ExecutionMode.SHADOW,
                strategy_version=config.maker_strategy_version,
                data_quality_version=config.maker_evidence_version,
                market_id="m1", token_id="yes", complement_token_id="no",
                side="BUY", price=.45, size=10, queue_ahead=5, now=created,
            )
            store.transition(order, "RESTING", "accepted", exchange_order_id="shadow", now=created)
            worker = MarketMakerWorker(config, ShadowVenue(), db=db)
            try:
                first_at = created + timedelta(seconds=1)
                queue_only_trade = CanonicalEvent(
                    event_id="queue-only-trade", source="clob_market_ws",
                    source_id="queue-only-source", event_time=first_at,
                    available_at=first_at, ingested_at=first_at,
                    event_type="CLOB_TRADE", market_id="m1", token_id="yes",
                    economic_side="SELL", shares=5, notional_usdc=2.25, price=.45,
                    normalizer_version="test", quality="complete", payload={},
                )
                self.assertEqual(worker._apply_shadow_trade(queue_only_trade), 0)
                self.assertEqual(worker._apply_shadow_trade(queue_only_trade), 0)
                active = store.active_orders("yes")[0]
                self.assertEqual(float(active["queue_ahead"]), 0.0)
                second_at = created + timedelta(seconds=2)
                fill_trade = CanonicalEvent(
                    event_id="new-fill-trade", source="clob_market_ws",
                    source_id="new-fill-source", event_time=second_at,
                    available_at=second_at, ingested_at=second_at,
                    event_type="CLOB_TRADE", market_id="m1", token_id="yes",
                    economic_side="SELL", shares=2, notional_usdc=.9, price=.45,
                    normalizer_version="test", quality="complete", payload={},
                )
                self.assertEqual(worker._apply_shadow_trade(fill_trade), 1)
                self.assertEqual(worker._apply_shadow_trade(fill_trade), 0)
            finally:
                worker._rest_executor.shutdown(wait=False, cancel_futures=True)
            conn = db.connect_read_only()
            try:
                applications = conn.execute(
                    "SELECT source_event_id,fill_size FROM maker_shadow_trade_application "
                    "ORDER BY applied_at"
                ).fetchall()
                fills = conn.execute("SELECT COUNT(*) FROM maker_fill").fetchone()[0]
            finally:
                conn.close()
            self.assertEqual(
                [(row["source_event_id"], row["fill_size"]) for row in applications],
                [("queue-only-trade", 0.0), ("new-fill-trade", 2.0)],
            )
            self.assertEqual(fills, 1)

    def test_admission_does_not_mix_legacy_strategy_metrics(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            config = replace(
                CoreConfig(), core_db_path=str(db.path), maker_min_admission_days=0,
                maker_min_admission_fills=1, maker_strategy_version="maker-as-v3",
                maker_data_quality_version="maker-feed-v2",
            )
            rows = [
                ("old-1", "2026-06-01T00:00:00Z", 0, "maker-as-v2", "maker-feed-v1"),
                ("old-2", "2026-06-02T00:00:00Z", 100, "maker-as-v2", "maker-feed-v1"),
                ("new-1", "2026-07-01T00:00:00Z", 100, "maker-as-v3", config.maker_evidence_version),
                ("new-2", "2026-07-02T00:00:00Z", 100, "maker-as-v3", config.maker_evidence_version),
            ]
            with db.transaction() as conn:
                for snapshot_id, observed_at, fills, strategy, quality in rows:
                    conn.execute(
                        """INSERT INTO maker_metric_snapshot(
                               snapshot_id,mode,observed_at,cash_reserved_usdc,inventory_value_usdc,
                               realized_pnl_usdc,unrealized_pnl_usdc,fee_usdc,rebate_usdc,
                               fill_count,payload_json,strategy_version,data_quality_version
                           ) VALUES(?, 'shadow', ?, 0, 0, 1, 0, 0, 0, ?, '{}', ?, ?)""",
                        (snapshot_id, observed_at, fills, strategy, quality),
                    )
            report = MakerAdmissionService(db, config).run()
            self.assertFalse(report["passed"])
            self.assertEqual(report["fill_count"], 100)
            self.assertFalse(any("maker-as-v2" in str(value) for value in report.values()))

    def test_one_shard_gap_freezes_only_its_market_pair_while_book_is_trustworthy(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "maker.sqlite3")
            db.migrate()
            now = utc_now()
            worker, _manager, events, generation, epoch = self._two_market_worker(root, db, now)
            with patch.object(worker, "_buy_score_allowed", return_value=True):
                initial = worker.run_once()
            self.assertEqual(initial.orders_submitted, 4)

            failed_at = now + timedelta(milliseconds=10)
            events.record_watermark(
                source="clob_market_ws", stream=f"market:{generation}:0",
                covered_from=epoch, covered_until=failed_at,
                observed_count=11, cursor="11", complete=False, checked_at=failed_at,
                details={"generation": generation, "shard": 0, "asset_count": 2, "gap_reason": "test"},
            )
            with patch.object(worker, "_buy_score_allowed", return_value=True):
                result = worker.run_once()
            active = MakerStore(db).active_orders()
            self.assertEqual({row["market_id"] for row in active}, {"m1", "m2"})
            self.assertEqual(result.orders_canceled, 0)
            self.assertEqual(result.orders_submitted, 0)
            self.assertEqual(result.gate_status, "degraded")
            with patch.object(worker, "_buy_score_allowed", return_value=True), patch.object(
                worker, "_health_state", return_value=HealthState.UNRECOVERABLE,
            ):
                expired = worker.run_once()
            self.assertEqual(expired.orders_canceled, 2)
            self.assertEqual(
                {row["market_id"] for row in MakerStore(db).active_orders()},
                {"m2"},
            )

    def test_ambiguous_cancel_response_never_marks_order_canceled(self):
        class AmbiguousVenue(ShadowVenue):
            def cancel_order(self, order_id):
                return {"not_canceled": {order_id: "still open"}}

            def get_open_orders(self, token_id=None):
                return [{"id": "venue-order"}]

        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            config = replace(CoreConfig(), core_db_path=str(db.path))
            store = MakerStore(db)
            order_id = store.create_order(
                client_order_id="ambiguous-cancel", mode=ExecutionMode.SHADOW,
                strategy_version=config.maker_strategy_version,
                data_quality_version=config.maker_evidence_version,
                market_id="m1", token_id="yes", complement_token_id="no",
                side="BUY", price=.45, size=10, queue_ahead=0,
            )
            store.transition(
                order_id, "RESTING", "accepted", exchange_order_id="venue-order",
            )
            worker = MarketMakerWorker(config, AmbiguousVenue(), db=db)
            self.assertFalse(worker._cancel_one(store.active_orders()[0]))
            conn = db.connect_read_only()
            try:
                self.assertEqual(conn.execute(
                    "SELECT status FROM maker_order WHERE order_id=?", (order_id,),
                ).fetchone()[0], "ACK_UNKNOWN")
                self.assertEqual(conn.execute(
                    "SELECT status FROM maker_execution_command"
                ).fetchone()[0], "UNKNOWN")
            finally:
                conn.close()

    def test_ack_unknown_without_exchange_id_cannot_use_client_id_absence(self):
        class NeverCalledVenue(ShadowVenue):
            def cancel_order(self, order_id):
                raise AssertionError("client id must not be sent as a venue order id")

        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            config = replace(CoreConfig(), core_db_path=str(db.path))
            store = MakerStore(db)
            order_id = store.create_order(
                client_order_id="unknown-client-only", mode=ExecutionMode.SHADOW,
                strategy_version=config.maker_strategy_version,
                data_quality_version=config.maker_evidence_version,
                market_id="m1", token_id="yes", complement_token_id="no",
                side="BUY", price=.45, size=10, queue_ahead=0,
            )
            store.transition(order_id, "ACK_UNKNOWN", "submit response lost")
            worker = MarketMakerWorker(config, NeverCalledVenue(), db=db)
            self.assertFalse(worker._cancel_one(store.active_orders()[0]))
            conn = db.connect_read_only()
            try:
                self.assertEqual(conn.execute(
                    "SELECT status FROM maker_order WHERE order_id=?", (order_id,),
                ).fetchone()[0], "ACK_UNKNOWN")
            finally:
                conn.close()

    def test_live_startup_hands_off_stale_generation_orders_exactly(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            config = replace(
                CoreConfig(), core_db_path=str(db.path), mode=ExecutionMode.LIVE,
            )
            store = MakerStore(db)
            order_id = store.create_order(
                client_order_id="old-live", mode=ExecutionMode.LIVE,
                strategy_version="old-strategy", data_quality_version="old-feed",
                market_id="m1", token_id="yes", complement_token_id="no",
                side="BUY", price=.45, size=10, queue_ahead=0,
            )
            store.transition(
                order_id, "RESTING", "accepted", exchange_order_id="venue-old",
            )
            worker = MarketMakerWorker(config, ShadowVenue(), db=db)
            details, blocked = worker._handoff_stale_live_generations()
            self.assertFalse(blocked, details)
            self.assertEqual(store.active_orders(), [])

    def test_reconnect_waits_for_current_epoch_snapshot(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = TradingCoreDB(root / "maker.sqlite3")
            db.migrate()
            now = utc_now()
            worker, manager, events, generation, _epoch = self._two_market_worker(root, db, now)
            with patch.object(worker, "_buy_score_allowed", return_value=True):
                self.assertEqual(worker.run_once().orders_submitted, 4)

            reconnect_at = now + timedelta(seconds=1)
            events.record_watermark(
                source="clob_market_ws", stream=f"market:{generation}:0",
                covered_from=reconnect_at, covered_until=reconnect_at,
                observed_count=12, cursor="12", complete=True, checked_at=reconnect_at,
                details={"generation": generation, "shard": 0, "asset_count": 2},
            )
            with patch.object(worker, "_buy_score_allowed", return_value=True):
                waiting = worker.run_once()
            self.assertEqual(
                {row["market_id"] for row in MakerStore(db).active_orders()},
                {"m1", "m2"},
            )
            self.assertEqual(waiting.orders_submitted, 0)

            snapshot_at = reconnect_at + timedelta(milliseconds=10)
            for token in ("yes-1", "no-1"):
                manager.apply_event(_make_snapshot_event(
                    token,
                    bids=[{"price": ".45", "size": "1000"}],
                    asks=[{"price": ".55", "size": "1000"}],
                    ts=snapshot_at,
                    market_id="m1",
                ))
            with patch.object(worker, "_buy_score_allowed", return_value=True):
                resumed = worker.run_once()
            self.assertEqual(resumed.orders_submitted, 2)
            self.assertEqual(resumed.orders_canceled, 2)
            self.assertEqual(
                {row["market_id"] for row in MakerStore(db).active_orders()},
                {"m1", "m2"},
            )


def _make_snapshot_event(token_id, bids, asks, *, ts=None, market_id="test_market"):
    """Helper: build a CanonicalEvent-like object for BOOK_SNAPSHOT."""
    from datetime import datetime, timezone
    from trading_core.contracts import CanonicalEvent, stable_id

    ts = ts or datetime(2026, 7, 11, 10, 0, 0, tzinfo=timezone.utc)
    source_id = stable_id("test", {"token": token_id, "ts": str(ts)})
    return CanonicalEvent(
        event_id=stable_id("event", {"source": "clob_market_ws", "source_id": source_id}),
        source="clob_market_ws",
        source_id=source_id,
        event_time=ts,
        available_at=ts,
        ingested_at=ts,
        event_type="BOOK_SNAPSHOT",
        market_id=market_id,
        token_id=token_id,
        economic_side="",
        shares=0.0,
        notional_usdc=0.0,
        price=None,
        normalizer_version="test",
        quality="complete",
        payload={"message": {"bids": bids, "asks": asks}, "record": {"bids": bids, "asks": asks}},
    )


def _make_delta_event(token_id, side, price, size, *, ts=None, market_id="test_market"):
    """Helper: build a CanonicalEvent-like object for BOOK_DELTA."""
    from datetime import datetime, timezone
    from trading_core.contracts import CanonicalEvent, stable_id

    ts = ts or datetime(2026, 7, 11, 10, 0, 1, tzinfo=timezone.utc)
    source_id = stable_id("test_delta", {"token": token_id, "side": side, "price": price, "ts": str(ts)})
    return CanonicalEvent(
        event_id=stable_id("event", {"source": "clob_market_ws", "source_id": source_id}),
        source="clob_market_ws",
        source_id=source_id,
        event_time=ts,
        available_at=ts,
        ingested_at=ts,
        event_type="BOOK_DELTA:0",
        market_id=market_id,
        token_id=token_id,
        economic_side=side if side in ("BUY", "SELL") else "",
        shares=float(size),
        notional_usdc=float(size) * float(price) if price > 0 else 0.0,
        price=float(price) if price > 0 else None,
        normalizer_version="test",
        quality="complete",
        payload={"message": {"side": side, "price": str(price), "size": str(size)}, "record": {"side": side, "price": str(price), "size": str(size)}},
    )


if __name__ == "__main__":
    unittest.main()
