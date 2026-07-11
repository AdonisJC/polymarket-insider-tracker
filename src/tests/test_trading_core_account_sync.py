from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import unittest

from trading_core.account_sync import OfficialAccountSync
from trading_core.accounting import AccountingLedger
from trading_core.audit import SystemAuditor
from trading_core.contracts import ExecutionMode
from trading_core.database import TradingCoreDB
from trading_core.event_store import EventStore
from trading_core.polymarket_api import PageCoverage


NOW = datetime(2026, 7, 11, 10, 0, tzinfo=timezone.utc)


def page(rows):
    return PageCoverage(tuple(rows), 2, 500, True, ("hash",))


class API:
    def activity(self, address):
        return page([{
            "type": "TRADE", "side": "BUY", "asset": "t1", "conditionId": "m1",
            "size": 20, "price": 0.5, "timestamp": int((NOW - timedelta(days=1)).timestamp()),
            "transactionHash": "0xtrade",
        }])

    def positions(self, address):
        return page([{
            "asset": "t1", "conditionId": "m1", "size": 20, "avgPrice": 0.5,
            "initialValue": 10, "currentValue": 10, "curPrice": 0.5,
            "redeemable": True, "eventSlug": "event-1",
        }])

    def closed_positions(self, address):
        return page([])

    def accounting_snapshot(self, address):
        return {
            "positions.csv": [{"asset": "t1", "value": "10"}],
            "equity.csv": [{"cash": "12.4", "equity": "22.4"}],
        }


class TradingCoreAccountSyncTests(unittest.TestCase):
    def test_official_sync_quarantines_unlinked_redeemable_position(self):
        with tempfile.TemporaryDirectory() as directory:
            db = TradingCoreDB(Path(directory) / "core.sqlite3")
            db.migrate()
            ledger = AccountingLedger(db)
            ledger.post_cashflow(
                external_ref="capital",
                kind="DEPOSIT",
                amount_usdc=12.4,
                occurred_at=NOW - timedelta(days=2),
                mode=ExecutionMode.LIVE,
            )
            result = OfficialAccountSync(API(), EventStore(db), ledger).run("0x" + "a" * 40, observed_at=NOW)
            self.assertEqual(result["activity_count"], 1)
            self.assertEqual(result["external_unlinked_count"], 1)
            self.assertEqual(result["reconciliation_status"], "BREAK")
            conn = db.connect()
            try:
                status = conn.execute("SELECT status FROM root_position").fetchone()[0]
                self.assertEqual(status, "REDEEMABLE")
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM reconciliation_break").fetchone()[0], 1)
            finally:
                conn.close()
            audit = SystemAuditor(db).run()
            unlinked = next(check for check in audit.checks if check.name == "unlinked_positions")
            self.assertFalse(unlinked.passed)
            self.assertEqual(unlinked.value, 1)


if __name__ == "__main__":
    unittest.main()
