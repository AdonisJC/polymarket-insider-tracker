from pathlib import Path
import json
import tempfile
import unittest

import requests

from trading_core.database import TradingCoreDB
from trading_core.event_store import EventStore
from trading_core.geoblock import PolymarketGeoblockMonitor


class _Response:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


class _Session:
    def __init__(self, payload):
        self.payload = payload

    def get(self, _url, *, timeout):
        self.timeout = timeout
        return _Response(self.payload)


class _FailingSession:
    def get(self, _url, *, timeout):
        raise TimeoutError(f"egress check exceeded {timeout}")


class _TransientSslSession:
    def __init__(self):
        self.calls = 0

    def get(self, _url, *, timeout):
        self.calls += 1
        if self.calls < 3:
            raise requests.exceptions.SSLError("transient TLS EOF")
        return _Response({"blocked": False, "country": "VN"})


class GeoblockTests(unittest.TestCase):
    def test_transient_request_failures_are_retried_within_service_budget(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "core.sqlite3")
            db.migrate()
            session = _TransientSslSession()
            delays = []
            status = PolymarketGeoblockMonitor(
                EventStore(db),
                session=session,
                sleeper=delays.append,
            ).run()
            self.assertFalse(status.blocked)
            self.assertEqual(session.calls, 3)
            self.assertEqual(delays, [1.0, 2.0])

    def test_network_failure_immediately_overwrites_green_state_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "core.sqlite3")
            db.migrate()
            events = EventStore(db)
            PolymarketGeoblockMonitor(
                events, session=_Session({"blocked": False, "country": "VN"}),
            ).run()
            with self.assertRaises(TimeoutError):
                PolymarketGeoblockMonitor(events, session=_FailingSession()).run()
            conn = db.connect()
            try:
                row = conn.execute(
                    "SELECT complete,details_json FROM source_watermark "
                    "WHERE source='polymarket_geoblock'",
                ).fetchone()
            finally:
                conn.close()
            self.assertEqual(row["complete"], 0)
            details = json.loads(row["details_json"])
            self.assertTrue(details["blocked"])
            self.assertEqual(details["error_type"], "TimeoutError")

    def test_geoblock_systemd_unit_bounds_dns_and_request_runtime(self):
        unit = (
            Path(__file__).resolve().parents[2]
            / "ops" / "systemd" / "polymarket-trading-core-geoblock.service"
        ).read_text(encoding="utf-8")
        self.assertIn("TimeoutStartSec=30", unit)

    def test_unblocked_egress_is_fresh_without_persisting_ip(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "core.sqlite3")
            db.migrate()
            status = PolymarketGeoblockMonitor(
                EventStore(db),
                session=_Session({
                    "blocked": False, "country": "VN", "region": "HN",
                    "ip": "203.0.113.10",
                }),
            ).run()
            self.assertFalse(status.blocked)
            conn = db.connect()
            try:
                row = conn.execute(
                    """SELECT complete,details_json FROM source_watermark
                         WHERE source='polymarket_geoblock'"""
                ).fetchone()
            finally:
                conn.close()
            self.assertEqual(row["complete"], 1)
            details = json.loads(row["details_json"])
            self.assertNotIn("ip", details)
            self.assertEqual(details["country"], "VN")

    def test_blocked_egress_is_persisted_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "core.sqlite3")
            db.migrate()
            status = PolymarketGeoblockMonitor(
                EventStore(db), session=_Session({"blocked": True, "country": "US"}),
            ).run()
            self.assertTrue(status.blocked)
            conn = db.connect()
            try:
                complete = conn.execute(
                    "SELECT complete FROM source_watermark WHERE source='polymarket_geoblock'",
                ).fetchone()[0]
            finally:
                conn.close()
            self.assertEqual(complete, 0)


if __name__ == "__main__":
    unittest.main()
