"""Tests for the market-making strategy and book builder."""

from __future__ import annotations

import unittest
from concurrent.futures import Future
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

from trading_core.book_builder import LiveOrderBookManager, OrderBook, BookLevel
from trading_core.market_maker import MarketMakerStrategy, estimate_sigma
from trading_core.config import CoreConfig
from trading_core.contracts import CanonicalEvent, ExecutionMode, stable_id, utc_now
from trading_core.database import TradingCoreDB
from trading_core.event_store import EventStore
from trading_core.maker_store import IncompleteMakerValuationError, MakerStore
from trading_core.maker_worker import MarketMakerWorker, TargetMarket
from trading_core.maker_gate import MakerLiveGate
from trading_core.maker_user_stream import MakerUserStream
from trading_core.maker_admission import MakerAdmissionService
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
        self.assertEqual(quote.bid_price, 0.48)
        self.assertEqual(quote.ask_price, 0.52)
        self.assertLessEqual(quote.bid_price * quote.bid_size, 5.0 + 1e-9)
        self.assertIn("inventory_aware_touch", quote.reason)

    def test_small_long_inventory_joins_ask_but_does_not_force_bid_to_touch(self):
        strategy = MarketMakerStrategy(gamma=0.5, min_spread=0.02, order_size_usdc=5.0)
        book = self._make_book(0.48, 0.52)
        quote = strategy.quote(book, inventory_shares=1.0, sigma=0.05)
        self.assertEqual(quote.ask_price, 0.52)
        self.assertLessEqual(quote.bid_price, 0.48)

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
            active = store.active_orders("yes")
            self.assertEqual([row["side"] for row in active], ["SELL"])

    def test_buy_markout_uses_only_actual_fill_projection_evidence(self):
        worker = object.__new__(MarketMakerWorker)
        worker._fill_markout_cache = {"yes": {1: [.02], 60: [-.01, .03]}}
        one, ten, sixty = worker._maker_markouts("yes", maker_side="BUY")
        self.assertAlmostEqual(one, .02)
        self.assertIsNone(ten)
        self.assertAlmostEqual(sixty, .01)

    def test_trade_history_is_time_bounded_not_last_fifty_bounded(self):
        worker = object.__new__(MarketMakerWorker)
        worker._trade_history = {}
        start = utc_now() - timedelta(seconds=75)
        for index in range(100):
            worker._remember_trade(SimpleNamespace(
                token_id="yes", price=.4, economic_side="SELL",
                notional_usdc=1.0,
                available_at=start + timedelta(milliseconds=500 * index),
            ))
        self.assertEqual(len(worker._trade_history["yes"]), 100)
        self.assertLessEqual(
            (worker._trade_history["yes"][-1][3] - worker._trade_history["yes"][0][3]).total_seconds(),
            60,
        )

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

    def test_evidence_profile_change_cancels_same_strategy_order(self):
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
            self.assertEqual((canceled, errors), (1, 0))
            self.assertEqual(store.active_orders(), [])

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
            store = MakerStore(db)
            order_id = store.create_order(
                client_order_id="restart-order", mode=ExecutionMode.SHADOW,
                strategy_version=CoreConfig().maker_strategy_version,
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
                replace(CoreConfig(), core_db_path=str(db.path), maker_require_ws=False),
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
            store = MakerStore(db)
            order_id = store.create_order(
                client_order_id="race-order", mode=ExecutionMode.SHADOW,
                strategy_version=CoreConfig().maker_strategy_version,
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
                replace(CoreConfig(), core_db_path=str(db.path), maker_require_ws=False),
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

    def test_live_gate_fails_closed_without_boundaries(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            decision = MakerLiveGate(db, "maker-test", environment={}).evaluate(5)
            self.assertFalse(decision.allowed)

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
            self.assertEqual(
                {row["strategy_version"] for row in active},
                {config.maker_strategy_version},
            )
            with patch.object(worker, "_buy_score_allowed", return_value=True):
                stable = worker.run_once()
            self.assertEqual(stable.orders_submitted, 0)
            self.assertEqual(stable.orders_canceled, 0)
            self.assertEqual(stable.resting_count, 2)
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

    def test_shadow_order_crossing_a_feed_gap_cannot_fill_after_reconnect(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "maker.sqlite3")
            db.migrate()
            store = MakerStore(db)
            created = utc_now()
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
            config = replace(CoreConfig(), core_db_path=str(db.path), maker_require_ws=False)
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
            order = store.create_order(
                client_order_id="queued-order", mode=ExecutionMode.SHADOW,
                strategy_version="maker-as-v3", data_quality_version="evidence-v2",
                market_id="m1", token_id="yes", complement_token_id="no",
                side="BUY", price=.45, size=10, queue_ahead=5, now=created,
            )
            store.transition(order, "RESTING", "accepted", exchange_order_id="shadow", now=created)
            config = replace(CoreConfig(), core_db_path=str(db.path), maker_require_ws=False)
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

    def test_one_shard_gap_cancels_only_its_market_pair(self):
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
            self.assertEqual({row["market_id"] for row in active}, {"m2"})
            self.assertEqual(result.orders_canceled, 2)
            self.assertEqual(result.orders_submitted, 0)
            self.assertEqual(result.gate_status, "degraded")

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
            self.assertEqual({row["market_id"] for row in MakerStore(db).active_orders()}, {"m2"})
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
