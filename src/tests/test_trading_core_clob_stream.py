import asyncio
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest.mock import patch

from trading_core.book_builder import LiveOrderBookManager
from trading_core.clob_stream import (
    CLOBMarketStream,
    PersistenceBackpressureError,
    _PersistenceCommand,
    _reconnect_schedule,
    normalize_market_message,
)
from trading_core.database import TradingCoreDB
from trading_core.event_store import EventStore


class TradingCoreCLOBStreamTests(unittest.TestCase):
    def test_high_frequency_frames_are_persisted_as_one_microbatch(self):
        class BurstSocket:
            def __init__(self):
                self.messages = asyncio.Queue()
                for index in range(100):
                    self.messages.put_nowait(json.dumps({
                        "event_type": "book", "asset_id": "token",
                        "market": "market", "timestamp": str(1_800_000_000_000 + index),
                        "bids": [{"price": ".4", "size": "1"}],
                        "asks": [{"price": ".6", "size": "1"}],
                    }))

            async def send(self, _payload):
                return None

            async def recv(self):
                return await self.messages.get()

        class Connect:
            def __init__(self, socket):
                self.socket = socket

            async def __aenter__(self):
                return self.socket

            async def __aexit__(self, *_args):
                return False

        async def exercise(store):
            socket = BurstSocket()
            module = types.SimpleNamespace(connect=lambda *_a, **_k: Connect(socket))
            with patch.dict(sys.modules, {"websockets": module}):
                stream = CLOBMarketStream(
                    store, microbatch_interval_seconds=5,
                    microbatch_max_events=1_000, microbatch_max_frames=500,
                )
                return await stream.run(["token"], stop_after_messages=100)

        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "core.sqlite3")
            db.migrate()
            store = EventStore(db)
            batches = []
            original = store.append_many_and_watermark

            def counted(events, **kwargs):
                items = tuple(events)
                batches.append((len(items), len(tuple(kwargs.get("book_states", ())))))
                return original(items, **kwargs)

            store.append_many_and_watermark = counted
            self.assertEqual(asyncio.run(exercise(store)), 100)
            conn = db.connect()
            try:
                event_count = conn.execute("SELECT COUNT(*) FROM canonical_event").fetchone()[0]
                book_state_count = conn.execute("SELECT COUNT(*) FROM clob_book_state").fetchone()[0]
            finally:
                conn.close()
        self.assertEqual(event_count, 0)
        self.assertEqual(book_state_count, 1)
        self.assertEqual(batches, [(0, 1)])

    def test_disconnect_barrier_flushes_pending_events_before_incomplete(self):
        class FailingSocket:
            def __init__(self):
                self.received = False

            async def send(self, _payload):
                return None

            async def recv(self):
                if not self.received:
                    self.received = True
                    return json.dumps({
                        "event_type": "book", "asset_id": "token", "market": "market",
                        "timestamp": str(int(datetime.now(timezone.utc).timestamp() * 1000)),
                        "bids": [{"price": ".4", "size": "1"}],
                        "asks": [{"price": ".6", "size": "1"}],
                    })
                raise ConnectionError("test disconnect")

        class Connect:
            def __init__(self, socket):
                self.socket = socket

            async def __aenter__(self):
                return self.socket

            async def __aexit__(self, *_args):
                return False

        async def exercise(store, db):
            socket = FailingSocket()
            module = types.SimpleNamespace(connect=lambda *_a, **_k: Connect(socket))
            with (
                patch.dict(sys.modules, {"websockets": module}),
                patch("trading_core.clob_stream.random.uniform", return_value=1.0),
            ):
                stream = CLOBMarketStream(store, microbatch_interval_seconds=10)
                task = asyncio.create_task(stream.run(["token"]))
                # Wait for the persisted disconnect barrier rather than a
                # fixed wall-clock delay.  A busy host can legitimately take
                # more than 300 ms to schedule the SQLite writer thread; the
                # invariant under test is that the book state and incomplete
                # watermark become visible atomically before reconnect.
                deadline = time.monotonic() + 10.0
                while True:
                    conn = db.connect()
                    try:
                        book_ready = conn.execute(
                            "SELECT COUNT(*) FROM clob_book_state",
                        ).fetchone()[0] == 1
                        disconnected = conn.execute(
                            "SELECT COUNT(*) FROM source_watermark "
                            "WHERE source='clob_market_ws' "
                            "AND stream LIKE 'market:%:0' "
                            "AND complete=0 "
                            "AND details_json LIKE '%test disconnect%'",
                        ).fetchone()[0] == 1
                    finally:
                        conn.close()
                    if book_ready and disconnected:
                        break
                    if task.done():
                        await task
                        self.fail("CLOB stream stopped before persisting disconnect barrier")
                    if time.monotonic() >= deadline:
                        self.fail("timed out waiting for persisted disconnect barrier")
                    await asyncio.sleep(0.02)
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            conn = db.connect()
            try:
                event_count = conn.execute("SELECT COUNT(*) FROM canonical_event").fetchone()[0]
                book_state_count = conn.execute("SELECT COUNT(*) FROM clob_book_state").fetchone()[0]
                complete = conn.execute(
                    "SELECT complete FROM source_watermark "
                    "WHERE source='clob_market_ws' AND stream LIKE 'market:%:0'",
                ).fetchone()[0]
            finally:
                conn.close()
            return event_count, book_state_count, complete

        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "core.sqlite3")
            db.migrate()
            event_count, book_state_count, complete = asyncio.run(exercise(EventStore(db), db))
        self.assertEqual(event_count, 0)
        self.assertEqual(book_state_count, 1)
        self.assertEqual(complete, 0)

    def test_bounded_persistence_queue_fails_closed_on_backpressure(self):
        async def exercise():
            stream = CLOBMarketStream(object(), persistence_queue_size=1)
            queue = asyncio.Queue(maxsize=1)
            queue.put_nowait(_PersistenceCommand(lambda: None))
            error = asyncio.get_running_loop().create_future()
            stream._enqueue_persistence(queue, lambda: None, error)

        with self.assertRaises(PersistenceBackpressureError):
            asyncio.run(exercise())

    def test_hung_websocket_send_obeys_monotonic_deadline(self):
        class HangingSocket:
            async def send(self, _payload):
                await asyncio.Event().wait()

        async def exercise():
            stream = CLOBMarketStream(object(), send_timeout_seconds=0.01)
            await stream._send_with_deadline(HangingSocket(), "PING")

        with self.assertRaises(asyncio.TimeoutError):
            asyncio.run(exercise())

    def test_blocked_single_writer_does_not_stop_heartbeats_or_run_concurrently(self):
        class RecordingSocket:
            def __init__(self):
                self.sent = []

            async def send(self, payload):
                self.sent.append(payload)

        async def exercise():
            stream = CLOBMarketStream(
                object(), heartbeat_interval_seconds=0.005,
                heartbeat_timeout_seconds=1, persistence_queue_size=8,
            )
            queue = asyncio.Queue(maxsize=8)
            writer = asyncio.create_task(stream._persistence_worker(queue))
            connection = {
                "connected_at": datetime.now(timezone.utc),
                "last_rx_at": None, "last_ping_at": None,
                "last_pong_at": None, "unanswered_since_monotonic": None,
            }
            socket = RecordingSocket()
            heartbeat = asyncio.create_task(stream._send_heartbeats(socket, connection))
            active = 0
            maximum = 0
            lock = threading.Lock()

            def blocked_write():
                nonlocal active, maximum
                with lock:
                    active += 1
                    maximum = max(maximum, active)
                time.sleep(0.06)
                with lock:
                    active -= 1

            errors = [asyncio.get_running_loop().create_future() for _ in range(3)]
            for signal in errors:
                stream._enqueue_persistence(queue, blocked_write, signal)
            await asyncio.sleep(0.035)
            pings_during_lock = socket.sent.count("PING")
            await queue.join()
            heartbeat.cancel()
            await asyncio.gather(heartbeat, return_exceptions=True)
            await stream._stop_persistence_worker(queue, writer)
            return pings_during_lock, maximum

        pings, maximum = asyncio.run(exercise())
        self.assertGreaterEqual(pings, 4)
        self.assertEqual(maximum, 1)

    def test_hot_add_remove_uses_dynamic_subscription_without_reconnect(self):
        class FakeSocket:
            def __init__(self):
                self.sent = []
                self.incoming = asyncio.Queue()

            async def send(self, payload):
                self.sent.append(payload)
                if payload == "PING":
                    self.incoming.put_nowait("PONG")

            async def recv(self):
                return await self.incoming.get()

        class FakeConnect:
            def __init__(self, socket, counter):
                self.socket = socket
                self.counter = counter

            async def __aenter__(self):
                self.counter[0] += 1
                return self.socket

            async def __aexit__(self, *_args):
                return False

        async def exercise(path, store):
            socket = FakeSocket()
            connections = [0]
            module = types.SimpleNamespace(
                connect=lambda *_args, **_kwargs: FakeConnect(socket, connections),
            )
            with patch.dict(sys.modules, {"websockets": module}):
                stream = CLOBMarketStream(
                    store, heartbeat_interval_seconds=0.01,
                    heartbeat_timeout_seconds=0.2, watermark_interval_seconds=0,
                    # This test deliberately drives 100 synthetic heartbeats/s
                    # while waiting for the 1s file watcher. Backpressure has
                    # its own focused test; keep this one about membership.
                    persistence_queue_size=1024,
                )
                task = asyncio.create_task(stream.run_following_file(path, poll_seconds=0.01))
                await asyncio.sleep(0.05)
                path.write_text("keep\nremove\nnew\n", encoding="utf-8")
                await asyncio.sleep(1.15)
                path.write_text("keep\nnew\n", encoding="utf-8")
                await asyncio.sleep(1.15)
                task.cancel()
                outcome = await asyncio.gather(task, return_exceptions=True)
            messages = [json.loads(value) for value in socket.sent if value != "PING"]
            return connections[0], messages, outcome

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "tokens.txt"
            path.write_text("keep\nremove\n", encoding="utf-8")
            db = TradingCoreDB(root / "core.sqlite3")
            db.migrate()
            connections, messages, outcome = asyncio.run(exercise(path, EventStore(db)))
            conn = db.connect()
            try:
                row = conn.execute(
                    "SELECT details_json FROM source_watermark "
                    "WHERE source='clob_market_ws' AND stream LIKE 'market:%:0'",
                ).fetchone()
            finally:
                conn.close()
            details = json.loads(row["details_json"])
        self.assertEqual(connections, 1, outcome)
        self.assertTrue(any(
            row.get("operation") == "subscribe" and row.get("assets_ids") == ["new"]
            for row in messages
        ))
        self.assertTrue(any(
            row.get("operation") == "unsubscribe" and row.get("assets_ids") == ["remove"]
            for row in messages
        ))
        self.assertNotIn("keep", details["token_epoch_overrides"])
        self.assertIn("new", details["token_epoch_overrides"])

    def test_busy_market_traffic_does_not_suppress_text_heartbeats(self):
        class RecordingSocket:
            def __init__(self):
                self.sent = []

            async def send(self, payload):
                self.sent.append(payload)

        async def exercise():
            stream = CLOBMarketStream(
                object(),
                heartbeat_interval_seconds=0.005,
            )
            socket = RecordingSocket()
            connection = {
                "connected_at": datetime.now(timezone.utc),
                "last_rx_at": None,
                "last_ping_at": None,
                "last_pong_at": None,
            }
            heartbeat = asyncio.create_task(
                stream._send_heartbeats(socket, connection)
            )
            # Model a receive loop that remains continuously busy.  Heartbeats
            # must be clock-driven rather than silence-driven.
            for _ in range(12):
                connection["last_rx_at"] = datetime.now(timezone.utc)
                await asyncio.sleep(0.002)
            heartbeat.cancel()
            try:
                await heartbeat
            except asyncio.CancelledError:
                pass
            return socket.sent, connection

        sent, connection = asyncio.run(exercise())
        self.assertGreaterEqual(sent.count("PING"), 3)
        self.assertIsNotNone(connection["last_ping_at"])

    def test_missing_pong_breaks_the_connection_epoch(self):
        class RecordingSocket:
            async def send(self, _payload):
                return None

        async def exercise():
            stream = CLOBMarketStream(
                object(), heartbeat_interval_seconds=0.005,
                heartbeat_timeout_seconds=0.01,
            )
            connection = {
                "connected_at": datetime.now(timezone.utc),
                "last_rx_at": None, "last_ping_at": None,
                "last_pong_at": None, "unanswered_since": None,
            }
            await stream._send_heartbeats(RecordingSocket(), connection)

        with self.assertRaises(TimeoutError):
            asyncio.run(exercise())

    def test_stale_market_data_breaks_the_connection_epoch(self):
        class RecordingSocket:
            async def send(self, _payload):
                return None

        async def exercise():
            stream = CLOBMarketStream(
                object(), heartbeat_interval_seconds=0.005,
                heartbeat_timeout_seconds=0.005,
                data_staleness_timeout_seconds=0.01,
            )
            connection = {
                "connected_at": datetime.now(timezone.utc),
                "last_rx_at": None, "last_ping_at": None,
                "last_pong_at": None,
                "last_market_data_monotonic": time.monotonic() - 1.0,
                "unanswered_since_monotonic": None,
            }
            await stream._send_heartbeats(RecordingSocket(), connection)

        with self.assertRaises(TimeoutError) as ctx:
            asyncio.run(exercise())
        self.assertIn("market data stale", str(ctx.exception).lower())

    def test_fresh_market_data_does_not_break_the_connection_epoch(self):
        class RecordingSocket:
            async def send(self, _payload):
                return None

        async def exercise():
            stream = CLOBMarketStream(
                object(), heartbeat_interval_seconds=0.005,
                heartbeat_timeout_seconds=10.0,
                data_staleness_timeout_seconds=10.0,
                watchdog_notify_seconds=10.0,
            )
            connection = {
                "connected_at": datetime.now(timezone.utc),
                "last_rx_at": None, "last_ping_at": None,
                "last_pong_at": None,
                "last_market_data_monotonic": time.monotonic(),
                "unanswered_since_monotonic": None,
            }
            try:
                await asyncio.wait_for(
                    stream._send_heartbeats(RecordingSocket(), connection),
                    timeout=0.1,
                )
            except (TimeoutError, asyncio.TimeoutError):
                pass

        asyncio.run(exercise())

    def test_sd_notify_sends_watchdog_when_notify_socket_is_set(self):
        from trading_core.clob_stream import _sd_notify, NOTIFY_SOCKET_ENV
        if not hasattr(socket, "AF_UNIX"):
            self.skipTest("AF_UNIX not available on this platform")
        received = []
        original = os.environ.get(NOTIFY_SOCKET_ENV)
        server = None
        try:
            tmpdir = tempfile.mkdtemp()
            socket_path = os.path.join(tmpdir, "notify.sock")
            os.environ[NOTIFY_SOCKET_ENV] = socket_path
            server = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
            server.bind(socket_path)
            _sd_notify("WATCHDOG=1")
            server.settimeout(1.0)
            data = server.recv(1024).decode("utf-8")
            received.append(data)
            self.assertEqual(received[0], "WATCHDOG=1")
        finally:
            if server is not None:
                server.close()
            if original is None:
                os.environ.pop(NOTIFY_SOCKET_ENV, None)
            else:
                os.environ[NOTIFY_SOCKET_ENV] = original

    def test_sd_notify_is_silent_without_notify_socket(self):
        from trading_core.clob_stream import _sd_notify, NOTIFY_SOCKET_ENV
        original = os.environ.get(NOTIFY_SOCKET_ENV)
        try:
            os.environ.pop(NOTIFY_SOCKET_ENV, None)
            _sd_notify("READY=1")
        finally:
            if original is not None:
                os.environ[NOTIFY_SOCKET_ENV] = original

    def test_heartbeat_timeout_default_is_60_seconds(self):
        from trading_core.clob_stream import HEARTBEAT_TIMEOUT_SECONDS
        self.assertEqual(HEARTBEAT_TIMEOUT_SECONDS, 60.0)

    def test_data_staleness_timeout_default_is_300_seconds(self):
        from trading_core.clob_stream import DATA_STALENESS_TIMEOUT_SECONDS
        self.assertEqual(DATA_STALENESS_TIMEOUT_SECONDS, 300.0)

    def test_watermarks_are_throttled_but_failures_are_forced(self):
        class RecordingStore:
            def __init__(self):
                self.rows = []

            def record_watermark(self, **kwargs):
                self.rows.append(kwargs)

        store = RecordingStore()
        stream = CLOBMarketStream(store, watermark_interval_seconds=60)
        values = {
            "source": "clob_market_ws",
            "stream": "market:test:0",
            "covered_from": datetime.now(timezone.utc),
            "covered_until": datetime.now(timezone.utc),
            "observed_count": 1,
            "checked_at": datetime.now(timezone.utc),
            "details": {},
        }
        self.assertTrue(stream._record_watermark(**values))
        self.assertFalse(stream._record_watermark(**values))
        self.assertTrue(stream._record_watermark(**values, force=True))
        self.assertEqual(len(store.rows), 2)

    def test_hot_token_file_change_is_detected_without_service_restart(self):
        async def exercise(path):
            stream = CLOBMarketStream(object())
            waiter = asyncio.create_task(
                stream._wait_for_token_change(path, ("a", "b"), 0.001),
            )
            await asyncio.sleep(0.01)
            path.write_text("b\nc\n", encoding="utf-8")
            return await asyncio.wait_for(waiter, timeout=2)

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "tokens.txt"
            path.write_text("a\nb\n", encoding="utf-8")
            self.assertEqual(asyncio.run(exercise(path)), ("b", "c"))

    def test_reconnect_backoff_uses_full_jitter_and_resets_only_after_stable_epoch(self):
        with patch("trading_core.clob_stream.random.uniform", return_value=2.5) as jitter:
            delay, next_cap = _reconnect_schedule(4.0, connected_for=59.9)
        self.assertEqual(delay, 2.5)
        self.assertEqual(next_cap, 8.0)
        jitter.assert_called_once_with(0.0, 4.0)

        with patch("trading_core.clob_stream.random.uniform", return_value=0.4) as jitter:
            delay, next_cap = _reconnect_schedule(8.0, connected_for=60.0)
        self.assertEqual(delay, 0.4)
        self.assertEqual(next_cap, 2.0)
        jitter.assert_called_once_with(0.0, 1.0)

    def test_connection_details_expose_last_receive_and_pong(self):
        connected = datetime(2026, 7, 12, 1, 2, 3, tzinfo=timezone.utc)
        last_rx = connected + timedelta(seconds=10)
        last_pong = connected + timedelta(seconds=9)
        details = CLOBMarketStream._connection_details(
            {
                "connected_at": connected,
                "last_rx_at": last_rx,
                "last_ping_at": connected + timedelta(seconds=8),
                "last_pong_at": last_pong,
            }
        )
        self.assertEqual(details["last_rx_at"], "2026-07-12T01:02:13Z")
        self.assertEqual(details["last_pong_at"], "2026-07-12T01:02:12Z")

    def test_clob_systemd_unit_has_no_forced_hourly_runtime_limit(self):
        unit_path = (
            Path(__file__).resolve().parents[2]
            / "ops"
            / "systemd"
            / "polymarket-trading-core-clob.service"
        )
        unit = unit_path.read_text(encoding="utf-8")
        self.assertNotIn("RuntimeMaxSec", unit)

    def test_clob_systemd_unit_uses_notify_type_with_watchdog(self):
        unit_path = (
            Path(__file__).resolve().parents[2]
            / "ops"
            / "systemd"
            / "polymarket-trading-core-clob.service"
        )
        unit = unit_path.read_text(encoding="utf-8")
        self.assertIn("Type=notify", unit)
        self.assertIn("WatchdogSec=", unit)

    def test_last_trade_is_canonical_directional_flow(self):
        now = datetime(2026, 7, 11, tzinfo=timezone.utc)
        events = normalize_market_message(
            {
                "event_type": "last_trade_price",
                "asset_id": "token-1",
                "market": "market-1",
                "price": "0.456",
                "side": "BUY",
                "size": "10",
                "timestamp": "1750428146322",
            },
            now,
        )
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].event_type, "CLOB_TRADE")
        self.assertEqual(events[0].economic_side, "BUY")
        self.assertAlmostEqual(events[0].notional_usdc, 4.56)
        self.assertEqual(events[0].available_at, now)

    def test_price_changes_are_not_misclassified_as_trades(self):
        events = normalize_market_message(
            {
                "event_type": "price_change",
                "market": "market-1",
                "timestamp": "1757908892351",
                "price_changes": [
                    {"asset_id": "token-1", "price": "0.5", "size": "200", "side": "BUY", "hash": "h1"},
                    {"asset_id": "token-2", "price": "0.6", "size": "0", "side": "SELL", "hash": "h2"},
                ],
            }
        )
        self.assertEqual([event.event_type for event in events], ["BOOK_DELTA:0", "BOOK_DELTA:1"])
        self.assertNotIn("price_changes", events[0].payload["message"])
        self.assertEqual(events[0].payload["record"]["asset_id"], "token-1")

    def test_normalized_price_change_updates_the_live_book(self):
        manager = LiveOrderBookManager()
        snapshot = normalize_market_message({
            "event_type": "book", "asset_id": "token-1", "market": "market-1",
            "timestamp": "1757908892000",
            "bids": [{"price": "0.5", "size": "100"}],
            "asks": [{"price": "0.6", "size": "100"}],
        })[0]
        delta = normalize_market_message({
            "event_type": "price_change", "market": "market-1",
            "timestamp": "1757908892351",
            "price_changes": [
                {"asset_id": "token-1", "price": "0.5", "size": "250", "side": "BUY"},
            ],
        })[0]
        manager.apply_event(snapshot)
        manager.apply_event(delta)
        self.assertEqual(manager.book("token-1").best_bid().size, 250)

    def test_source_clock_ahead_moves_availability_forward(self):
        received = datetime.fromtimestamp(1_750_428_146.0, tz=timezone.utc)
        event = normalize_market_message(
            {
                "event_type": "last_trade_price",
                "asset_id": "token-1",
                "market": "market-1",
                "price": "0.5",
                "side": "BUY",
                "size": "1",
                "timestamp": "1750428146322",
            },
            received,
        )[0]
        self.assertGreater(event.available_at, received)
        self.assertEqual(event.ingested_at, event.available_at)

    def test_disjoint_shards_publish_incomplete_zero_length_aggregate(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "core.sqlite3")
            store = EventStore(db)
            now = datetime.now(timezone.utc)
            store.record_watermark(
                source="clob_market_ws", stream="market:g:0",
                covered_from=now, covered_until=now + timedelta(seconds=1),
                observed_count=1, complete=True, checked_at=now + timedelta(seconds=1),
            )
            store.record_watermark(
                source="clob_market_ws", stream="market:g:1",
                covered_from=now + timedelta(seconds=2), covered_until=now + timedelta(seconds=3),
                observed_count=1, complete=True, checked_at=now + timedelta(seconds=3),
            )
            CLOBMarketStream(store)._refresh_aggregate("g", 2)
            conn = db.connect()
            try:
                row = conn.execute(
                    "SELECT complete,covered_from,covered_until FROM source_watermark WHERE stream='market'"
                ).fetchone()
            finally:
                conn.close()
            self.assertEqual(row["complete"], 0)
            self.assertEqual(row["covered_from"], row["covered_until"])
            self.assertEqual(row["covered_until"], (now + timedelta(seconds=1)).isoformat().replace("+00:00", "Z"))

    def test_staged_shard_startup_advances_without_false_regression(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "core.sqlite3")
            store = EventStore(db)
            stream = CLOBMarketStream(store)
            now = datetime.now(timezone.utc)
            for index in range(2):
                store.record_watermark(
                    source="clob_market_ws", stream=f"market:g:{index}",
                    covered_from=now, covered_until=now,
                    observed_count=0, complete=False, checked_at=now,
                )
            stream._refresh_aggregate("g", 2)

            store.record_watermark(
                source="clob_market_ws", stream="market:g:0",
                covered_from=now + timedelta(seconds=1),
                covered_until=now + timedelta(seconds=3),
                observed_count=1, complete=True,
                checked_at=now + timedelta(seconds=3),
            )
            stream._refresh_aggregate("g", 2)

            store.record_watermark(
                source="clob_market_ws", stream="market:g:1",
                covered_from=now + timedelta(seconds=2),
                covered_until=now + timedelta(seconds=4),
                observed_count=1, complete=True,
                checked_at=now + timedelta(seconds=4),
            )
            stream._refresh_aggregate("g", 2)
            conn = db.connect()
            try:
                row = conn.execute(
                    "SELECT complete,covered_from,covered_until FROM source_watermark WHERE stream='market'"
                ).fetchone()
            finally:
                conn.close()
            self.assertEqual(row["complete"], 1)
            self.assertEqual(row["covered_from"], (now + timedelta(seconds=2)).isoformat().replace("+00:00", "Z"))
            self.assertEqual(row["covered_until"], (now + timedelta(seconds=3)).isoformat().replace("+00:00", "Z"))


if __name__ == "__main__":
    unittest.main()
