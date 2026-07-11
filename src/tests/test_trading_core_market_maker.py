"""Tests for the market-making strategy and book builder."""

from __future__ import annotations

import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile

from trading_core.book_builder import LiveOrderBookManager, OrderBook, BookLevel
from trading_core.market_maker import MarketMakerStrategy, estimate_sigma
from trading_core.config import CoreConfig
from trading_core.contracts import CanonicalEvent, ExecutionMode, stable_id, utc_now
from trading_core.database import TradingCoreDB
from trading_core.event_store import EventStore
from trading_core.maker_store import MakerStore
from trading_core.maker_worker import MarketMakerWorker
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
            first = store.record_fill(order, fill_size=5, fill_price=0.4, occurred_at=now, source_event_id="trade-1")
            duplicate = store.record_fill(order, fill_size=5, fill_price=0.4, occurred_at=now, source_event_id="trade-1")
            self.assertIsNotNone(first)
            self.assertIsNone(duplicate)
            inventory = store.inventory(ExecutionMode.SHADOW, "yes")
            self.assertEqual(inventory.shares, 5)
            self.assertAlmostEqual(inventory.cost_basis_usdc, 2.0)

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
            result = worker.run_once()
            self.assertEqual(result.orders_submitted, 4)
            self.assertEqual(len(MakerStore(db).active_orders()), 4)
            stable = worker.run_once()
            self.assertEqual(stable.orders_submitted, 0)
            self.assertEqual(stable.orders_canceled, 0)
            self.assertEqual(stable.resting_count, 4)
            observed = utc_now() + timedelta(milliseconds=10)
            EventStore(db).append(CanonicalEvent(
                event_id="trade-event-1", source="clob_market_ws", source_id="trade-source-1",
                event_time=observed, available_at=observed, ingested_at=observed,
                event_type="CLOB_TRADE", market_id="m1", token_id="yes",
                economic_side="SELL", shares=20, notional_usdc=8, price=.40,
                normalizer_version="test", quality="complete", payload={},
            ))
            second = worker.run_once()
            self.assertGreaterEqual(second.fills_recorded, 1)
            self.assertGreater(MakerStore(db).inventory(ExecutionMode.SHADOW, "yes").shares, 0)


def _make_snapshot_event(token_id, bids, asks):
    """Helper: build a CanonicalEvent-like object for BOOK_SNAPSHOT."""
    from datetime import datetime, timezone
    from trading_core.contracts import CanonicalEvent, stable_id

    ts = datetime(2026, 7, 11, 10, 0, 0, tzinfo=timezone.utc)
    source_id = stable_id("test", {"token": token_id, "ts": str(ts)})
    return CanonicalEvent(
        event_id=stable_id("event", {"source": "clob_market_ws", "source_id": source_id}),
        source="clob_market_ws",
        source_id=source_id,
        event_time=ts,
        available_at=ts,
        ingested_at=ts,
        event_type="BOOK_SNAPSHOT",
        market_id="test_market",
        token_id=token_id,
        economic_side="",
        shares=0.0,
        notional_usdc=0.0,
        price=None,
        normalizer_version="test",
        quality="complete",
        payload={"message": {"bids": bids, "asks": asks}, "record": {"bids": bids, "asks": asks}},
    )


def _make_delta_event(token_id, side, price, size):
    """Helper: build a CanonicalEvent-like object for BOOK_DELTA."""
    from datetime import datetime, timezone
    from trading_core.contracts import CanonicalEvent, stable_id

    ts = datetime(2026, 7, 11, 10, 0, 1, tzinfo=timezone.utc)
    source_id = stable_id("test_delta", {"token": token_id, "side": side, "price": price, "ts": str(ts)})
    return CanonicalEvent(
        event_id=stable_id("event", {"source": "clob_market_ws", "source_id": source_id}),
        source="clob_market_ws",
        source_id=source_id,
        event_time=ts,
        available_at=ts,
        ingested_at=ts,
        event_type="BOOK_DELTA:0",
        market_id="test_market",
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
