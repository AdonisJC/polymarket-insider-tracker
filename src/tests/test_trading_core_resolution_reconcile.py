"""Official closed-market reconciliation and production wiring tests."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import tempfile
import unittest

import requests

from trading_core.contracts import CanonicalEvent, ExecutionMode, stable_id
from trading_core.database import TradingCoreDB
from trading_core.event_store import EventStore
from trading_core.maker_store import MakerStore
from trading_core.market_lifecycle import MarketLifecycleStore
from trading_core.resolution_reconcile import ClosedMarketResolutionReconciler


NOW = datetime(2026, 7, 15, 2, 0, tzinfo=timezone.utc)


def market_payload(*, closed=True, winner="yes-token", condition="market-1"):
    prices = {"yes-token": 1.0, "no-token": 0.0}
    if winner == "no-token":
        prices = {"yes-token": 0.0, "no-token": 1.0}
    return {
        "condition_id": condition,
        "question": "Will the lifecycle close?",
        "closed": closed,
        "accepting_orders": False if closed else True,
        "enable_order_book": False if closed else True,
        "is_50_50_outcome": False,
        "tokens": [
            {
                "token_id": "yes-token",
                "outcome": "Yes",
                "price": prices["yes-token"],
                "winner": closed and winner == "yes-token",
            },
            {
                "token_id": "no-token",
                "outcome": "No",
                "price": prices["no-token"],
                "winner": closed and winner == "no-token",
            },
        ],
    }


class FakeCLOBAPI:
    def __init__(self, payload, *, by_token=None, market_failures=0):
        self.payload = payload
        self.by_token = by_token or payload
        self.market_failures = market_failures
        self.market_calls = 0
        self.discovery_calls = 0

    def market(self, condition_id):
        self.market_calls += 1
        if self.market_calls <= self.market_failures:
            raise requests.ConnectionError("temporary egress failure")
        return self.payload

    def market_by_token(self, token_id):
        self.discovery_calls += 1
        return self.by_token


class ClosedMarketResolutionReconcilerTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.db = TradingCoreDB(Path(self.temporary.name) / "core.sqlite3")
        self.events = EventStore(self.db)
        self.lifecycle = MarketLifecycleStore(self.db)
        self.store = MakerStore(self.db)

    def tearDown(self):
        self.temporary.cleanup()

    def _register(self):
        self.lifecycle.register_active_markets([{
            "market_id": "market-1",
            "event_id": "event-1",
            "question": "Will the lifecycle close?",
            "end_date": "2026-07-15T00:00:00Z",
            "token_ids": ["yes-token", "no-token"],
            "outcomes": ["Yes", "No"],
        }], observed_at=NOW)

    def _inventory(self, *, token="no-token", price=0.4, size=10):
        order_id = self.store.create_order(
            client_order_id=f"order-{token}",
            mode=ExecutionMode.SHADOW,
            strategy_version="maker-as-v3",
            data_quality_version="evidence-v1",
            market_id="market-1",
            token_id=token,
            complement_token_id="yes-token" if token == "no-token" else "no-token",
            side="BUY",
            price=price,
            size=size,
            queue_ahead=0,
            now=NOW,
        )
        self.store.record_fill(
            order_id,
            fill_size=size,
            fill_price=price,
            occurred_at=NOW,
            source_event_id=f"trade-{token}",
        )

    def test_missed_resolution_is_backfilled_and_losing_inventory_settles_once(self):
        self._register()
        self._inventory()
        api = FakeCLOBAPI(market_payload(winner="yes-token"))
        service = ClosedMarketResolutionReconciler(
            self.db, self.events, api, sleeper=lambda _: None,
        )

        first = service.run()
        duplicate = service.run()
        projected = self.lifecycle.project_resolutions()
        payouts = self.lifecycle.terminal_payouts(["no-token"])
        settlements = self.store.settle_shadow_inventory(payouts, now=NOW)
        repeated_settlements = self.store.settle_shadow_inventory(payouts, now=NOW)

        self.assertEqual(first.inserted_events, 1)
        self.assertEqual(duplicate.duplicate_events, 1)
        self.assertEqual(projected.applied, 1)
        self.assertEqual(len(settlements), 1)
        self.assertEqual(repeated_settlements, [])
        inventory = self.store.inventory(
            ExecutionMode.SHADOW,
            "no-token",
            strategy_version="maker-as-v3",
            data_quality_version="evidence-v1",
        )
        self.assertEqual(inventory.shares, 0.0)
        self.assertAlmostEqual(inventory.realized_pnl_usdc, -4.0)

    def test_open_market_is_pending_and_does_not_create_resolution_fact(self):
        self._register()
        self._inventory()
        report = ClosedMarketResolutionReconciler(
            self.db,
            self.events,
            FakeCLOBAPI(market_payload(closed=False)),
            sleeper=lambda _: None,
        ).run()
        self.assertTrue(report.healthy)
        self.assertEqual(report.pending_conditions, 1)
        self.assertEqual(report.inserted_events, 0)
        self.assertEqual(self.lifecycle.project_resolutions().scanned, 0)

    def test_non_terminal_closed_prices_fail_closed(self):
        self._register()
        self._inventory()
        payload = market_payload()
        payload["tokens"][0]["price"] = 0.99
        payload["tokens"][1]["price"] = 0.01
        report = ClosedMarketResolutionReconciler(
            self.db, self.events, FakeCLOBAPI(payload), sleeper=lambda _: None,
        ).run()
        self.assertFalse(report.healthy)
        self.assertEqual(report.inserted_events, 0)
        self.assertIn("without a terminal payout", report.errors[0]["error"])

    def test_missing_registry_identity_is_discovered_by_token(self):
        self._inventory(token="no-token")
        api = FakeCLOBAPI(market_payload())
        report = ClosedMarketResolutionReconciler(
            self.db, self.events, api, sleeper=lambda _: None,
        ).run()
        self.assertTrue(report.healthy)
        self.assertEqual(report.discovered_tokens, 1)
        self.assertEqual(report.inserted_events, 1)
        self.assertEqual(api.discovery_calls, 1)

    def test_transient_market_request_is_retried_with_a_bound(self):
        self._register()
        self._inventory()
        delays = []
        api = FakeCLOBAPI(market_payload(), market_failures=2)
        report = ClosedMarketResolutionReconciler(
            self.db, self.events, api, max_attempts=3, sleeper=delays.append,
        ).run()
        self.assertTrue(report.healthy)
        self.assertEqual(api.market_calls, 3)
        self.assertEqual(delays, [0.5, 1.0])

    def test_racing_rest_observations_keep_the_first_availability(self):
        source_id = stable_id("clob_market_resolution", {"market_id": "market-1"})
        base = {
            "event_id": stable_id("event", {"source": "clob_market_rest", "source_id": source_id}),
            "source": "clob_market_rest",
            "source_id": source_id,
            "event_type": "MARKET_RESOLVED",
            "market_id": "market-1",
            "payload": {"message": {"condition_id": "market-1", "assets_ids": ["yes-token", "no-token"], "payouts": [1, 0]}},
        }
        first = CanonicalEvent(event_time=NOW, available_at=NOW, ingested_at=NOW, **base)
        later_time = NOW.replace(minute=1)
        later = CanonicalEvent(
            event_time=later_time,
            available_at=later_time,
            ingested_at=later_time,
            **base,
        )
        self.assertTrue(self.events.append(first).inserted)
        replay = self.events.append(later)
        self.assertFalse(replay.inserted)
        self.assertEqual(replay.event.available_at, NOW)

    def test_production_timer_and_cli_are_wired(self):
        root = Path(__file__).resolve().parents[2]
        service = (root / "ops/systemd/polymarket-trading-core-resolution-reconcile.service").read_text()
        timer = (root / "ops/systemd/polymarket-trading-core-resolution-reconcile.timer").read_text()
        launcher = (root / "scripts/run_trading_core.sh").read_text()
        self.assertIn("reconcile-market-resolutions", service)
        self.assertIn("OnUnitActiveSec=2min", timer)
        self.assertIn("reconcile-market-resolutions)", launcher)
        self.assertIn("data/trading-core/trading-core-v2.sqlite3", launcher)


if __name__ == "__main__":
    unittest.main()
