"""Contract tests for immutable double-entry accounting."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal
import os
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from trading_core.accounting import (
    AccountingConflictError,
    AccountingLedger,
    CASH_ACCOUNT,
    CensoredValueError,
    EXTERNAL_CAPITAL_ACCOUNT,
    FEE_ACCOUNT,
    POSITION_COST_PREFIX,
    REALIZED_LOSS_ACCOUNT,
    REALIZED_PNL_ACCOUNT,
    ReconciliationBreakError,
    UnbalancedBatchError,
)
from trading_core.contracts import ExecutionMode, Fill, LedgerLine
from trading_core.database import TradingCoreDB


NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


class TestAccountingLedger(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = TradingCoreDB(os.path.join(self.tmp.name, "core.sqlite"))
        self.ledger = AccountingLedger(self.db)

    def tearDown(self):
        self.tmp.cleanup()

    def test_guard_installation_is_safe_across_concurrent_service_startup(self):
        def initialize(_index):
            AccountingLedger(self.db, migrate=False)

        with ThreadPoolExecutor(max_workers=8) as executor:
            list(executor.map(initialize, range(32)))

        conn = self.db.connect_read_only()
        try:
            names = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='trigger' AND name LIKE 'ledger_%'"
                )
            }
        finally:
            conn.close()
        self.assertIn("ledger_batch_no_delete", names)
        self.assertIn("ledger_seal_validate", names)

    def test_unbalanced_batch_is_rejected_without_partial_rows(self):
        with self.assertRaises(UnbalancedBatchError):
            self.ledger.post_batch(
                external_ref="bad", event_type="TEST", occurred_at=NOW,
                mode=ExecutionMode.DRY_RUN,
                lines=(
                    LedgerLine("ASSET:A", "USDC", debit=10, valuation_usdc=10),
                    LedgerLine("EQUITY:B", "USDC", credit=9, valuation_usdc=9),
                ),
            )
        conn = self.db.connect()
        try:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM ledger_batch").fetchone()[0], 0)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM ledger_line").fetchone()[0], 0)
        finally:
            conn.close()

    def test_cashflow_buy_sell_and_fee_derive_balanced_entries(self):
        self.ledger.post_cashflow(
            external_ref="deposit-1", kind="DEPOSIT", amount_usdc="100",
            occurred_at=NOW, mode=ExecutionMode.LIVE,
        )
        buy = Fill(
            fill_id="buy-1", intent_id="intent-1", order_attempt_id="attempt-1",
            exchange_order_id="order-1", market_id="market", token_id="token",
            side="BUY", shares=100, price=0.6, fee_usdc=1,
            occurred_at=NOW,
        )
        self.ledger.post_fill(buy, mode=ExecutionMode.LIVE)
        sell = Fill(
            fill_id="sell-1", intent_id="intent-2", order_attempt_id="attempt-2",
            exchange_order_id="order-2", market_id="market", token_id="token",
            side="SELL", shares=50, price=0.8, fee_usdc=1,
            occurred_at=NOW,
        )
        self.ledger.post_fill(
            sell, mode=ExecutionMode.LIVE, cost_basis_released_usdc="30"
        )

        self.assertEqual(self.ledger.balance(CASH_ACCOUNT), Decimal("78.000000"))
        self.assertEqual(
            self.ledger.balance(POSITION_COST_PREFIX + "token"), Decimal("30.000000")
        )
        self.assertEqual(self.ledger.balance(FEE_ACCOUNT), Decimal("2.000000"))
        self.assertEqual(self.ledger.balance(REALIZED_PNL_ACCOUNT), Decimal("-10.000000"))
        self.assertEqual(self.ledger.trial_balance(), Decimal("0.000000"))

        # Exact retries are idempotent; changed economics under the same fill ID are not.
        self.assertFalse(
            self.ledger.post_fill(
                sell, mode=ExecutionMode.LIVE, cost_basis_released_usdc="30"
            ).inserted
        )
        changed = Fill(
            fill_id="sell-1", intent_id="intent-2", order_attempt_id="attempt-2",
            exchange_order_id="order-2", market_id="market", token_id="token",
            side="SELL", shares=50, price=0.7, fee_usdc=1, occurred_at=NOW,
        )
        with self.assertRaises(AccountingConflictError):
            self.ledger.post_fill(
                changed, mode=ExecutionMode.LIVE, cost_basis_released_usdc="30"
            )

    def test_raw_update_and_delete_are_blocked(self):
        batch = self.ledger.post_cashflow(
            external_ref="deposit-immutable", kind="DEPOSIT", amount_usdc=5,
            occurred_at=NOW, mode=ExecutionMode.SHADOW,
        )
        conn = self.db.connect()
        try:
            for sql in (
                "UPDATE ledger_batch SET event_type='X' WHERE batch_id=?",
                "DELETE FROM ledger_line WHERE batch_id=?",
                "DELETE FROM ledger_batch_seal WHERE batch_id=?",
            ):
                with self.assertRaises(sqlite3.IntegrityError):
                    conn.execute(sql, (batch.batch_id,))
        finally:
            conn.close()

    def test_censored_amounts_never_become_zero_and_sell_needs_cost_basis(self):
        for value in (None, "CENSORED", "UNKNOWN"):
            with self.assertRaises(CensoredValueError):
                self.ledger.post_cashflow(
                    external_ref=f"censored-{value}", kind="DEPOSIT",
                    amount_usdc=value, occurred_at=NOW, mode=ExecutionMode.SHADOW,
                )
        sell = Fill(
            fill_id="sell-censored", intent_id="i", order_attempt_id="a",
            exchange_order_id="o", market_id="m", token_id="t", side="SELL",
            shares=1, price=0.5, fee_usdc=0, occurred_at=NOW,
        )
        with self.assertRaises(CensoredValueError):
            self.ledger.post_fill(sell, mode=ExecutionMode.SHADOW)

    def test_known_terminal_zero_is_a_loss_but_unknown_settlement_is_censored(self):
        self.ledger.post_cashflow(
            external_ref="deposit-terminal", kind="DEPOSIT", amount_usdc=5,
            occurred_at=NOW, mode=ExecutionMode.SHADOW,
        )
        buy = Fill(
            fill_id="buy-terminal", intent_id="i", order_attempt_id="a",
            exchange_order_id="o", market_id="m", token_id="terminal-token",
            side="BUY", shares=10, price=0.5, fee_usdc=0, occurred_at=NOW,
        )
        self.ledger.post_fill(buy, mode=ExecutionMode.SHADOW)
        self.ledger.post_redemption(
            external_ref="redeem-terminal", token_id="terminal-token",
            proceeds_usdc=0, cost_basis_released_usdc=5,
            occurred_at=NOW, mode=ExecutionMode.SHADOW,
        )
        self.assertEqual(
            self.ledger.balance(POSITION_COST_PREFIX + "terminal-token"),
            Decimal("0.000000"),
        )
        self.assertEqual(
            self.ledger.balance(REALIZED_LOSS_ACCOUNT), Decimal("5.000000")
        )
        with self.assertRaises(CensoredValueError):
            self.ledger.post_redemption(
                external_ref="redeem-unknown", token_id="terminal-token",
                proceeds_usdc="CENSORED", cost_basis_released_usdc=5,
                occurred_at=NOW, mode=ExecutionMode.SHADOW,
            )

    def test_external_snapshot_records_ok_break_and_censored_without_zero_fill(self):
        self.ledger.post_cashflow(
            external_ref="deposit-reconcile", kind="DEPOSIT", amount_usdc=78,
            occurred_at=NOW, mode=ExecutionMode.LIVE,
        )
        ok = self.ledger.reconcile_snapshot(
            snapshot_id="snap-ok", source="official", observed_at=NOW,
            cash_usdc=78, positions_value_usdc=22, equity_usdc=100,
            internal_positions_value_usdc=22,
        )
        self.assertEqual(ok.status, "OK")

        broken = self.ledger.reconcile_snapshot(
            snapshot_id="snap-break", source="official", observed_at=NOW,
            cash_usdc=77, positions_value_usdc=22, equity_usdc=99,
            internal_positions_value_usdc=22,
        )
        self.assertEqual(broken.status, "BREAK")
        self.assertIsNotNone(broken.break_id)
        same_root_cause = self.ledger.reconcile_snapshot(
            snapshot_id="snap-break-later", source="official", observed_at=NOW,
            cash_usdc=76, positions_value_usdc=22, equity_usdc=98,
            internal_positions_value_usdc=22,
        )
        self.assertEqual(same_root_cause.break_id, broken.break_id)
        conn = self.db.connect()
        try:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM reconciliation_break").fetchone()[0], 1)
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM account_reconciliation_observation").fetchone()[0],
                3,
            )
        finally:
            conn.close()
        with self.assertRaises(ReconciliationBreakError):
            self.ledger.reconcile_snapshot(
                snapshot_id="snap-break", source="official", observed_at=NOW,
                cash_usdc=77, positions_value_usdc=22, equity_usdc=99,
                internal_positions_value_usdc=22, raise_on_break=True,
            )

        censored = self.ledger.reconcile_snapshot(
            snapshot_id="snap-censored", source="official", observed_at=NOW,
            cash_usdc="CENSORED", positions_value_usdc=22, equity_usdc=None,
            internal_positions_value_usdc=22,
        )
        self.assertEqual(censored.status, "CENSORED")
        conn = self.db.connect()
        try:
            row = conn.execute(
                "SELECT * FROM account_reconciliation_observation WHERE snapshot_id='snap-censored'"
            ).fetchone()
            self.assertIsNone(row["external_cash_usdc"])
            self.assertIsNone(row["external_equity_usdc"])
            self.assertIsNone(
                conn.execute(
                    "SELECT snapshot_id FROM account_snapshot WHERE snapshot_id='snap-censored'"
                ).fetchone()
            )
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main()
