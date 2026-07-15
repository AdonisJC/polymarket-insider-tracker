from __future__ import annotations

from io import BytesIO
import unittest
from zipfile import ZipFile

from trading_core.polymarket_api import PolymarketCLOBAPI, PolymarketDataAPI, SourceCoverageError


ADDRESS = "0x" + "a" * 40


class FakeResponse:
    def __init__(self, payload=None, content=b"", status_code=200):
        self.payload = payload
        self.content = content
        self.status_code = status_code

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, dict(params or {})))
        return self.responses.pop(0)


class TradingCoreAPITests(unittest.TestCase):
    def test_clob_market_endpoints_are_public_and_identity_scoped(self):
        session = FakeSession([
            FakeResponse({"condition_id": "condition-1", "tokens": []}),
            FakeResponse({"condition_id": "condition-1", "tokens": []}),
        ])
        api = PolymarketCLOBAPI(session=session)
        self.assertEqual(api.market("condition-1")["condition_id"], "condition-1")
        self.assertEqual(api.market_by_token("token-1")["condition_id"], "condition-1")
        self.assertTrue(session.calls[0][0].endswith("/markets/condition-1"))
        self.assertTrue(session.calls[1][0].endswith("/markets-by-token/token-1"))

    def test_short_page_does_not_terminate_pagination(self):
        session = FakeSession([FakeResponse([{"id": 1}]), FakeResponse([{"id": 2}]), FakeResponse([])])
        result = PolymarketDataAPI(session=session).positions(ADDRESS)
        self.assertEqual([row["id"] for row in result.rows], [1, 2])
        self.assertEqual([call[1]["offset"] for call in session.calls], [0, 1, 2])
        self.assertTrue(result.terminal_empty_page)

    def test_repeated_page_fails_closed(self):
        session = FakeSession([FakeResponse([{"id": 1}]), FakeResponse([{"id": 1}])])
        with self.assertRaises(SourceCoverageError):
            PolymarketDataAPI(session=session).positions(ADDRESS)

    def test_accounting_snapshot_requires_both_files(self):
        buffer = BytesIO()
        with ZipFile(buffer, "w") as archive:
            archive.writestr("positions.csv", "asset,value\na,1\n")
        session = FakeSession([FakeResponse(content=buffer.getvalue())])
        with self.assertRaises(SourceCoverageError):
            PolymarketDataAPI(session=session).accounting_snapshot(ADDRESS)

    def test_accounting_snapshot_is_parsed(self):
        buffer = BytesIO()
        with ZipFile(buffer, "w") as archive:
            archive.writestr("positions.csv", "asset,value\na,1\n")
            archive.writestr("equity.csv", "equity\n2\n")
        session = FakeSession([FakeResponse(content=buffer.getvalue())])
        result = PolymarketDataAPI(session=session).accounting_snapshot(ADDRESS)
        self.assertEqual(result["equity.csv"][0]["equity"], "2")


if __name__ == "__main__":
    unittest.main()
