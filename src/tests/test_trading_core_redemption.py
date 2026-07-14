from __future__ import annotations

from datetime import datetime, timezone
import os
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

import requests

from trading_core.accounting import (
    AccountingLedger,
    EXTERNAL_CAPITAL_ACCOUNT,
    POSITION_COST_PREFIX,
)
from trading_core.contracts import ExecutionMode, LedgerLine
from trading_core.database import TradingCoreDB
from trading_core.lifecycle import PositionLifecycleService
from trading_core.polymarket_api import PageCoverage
from trading_core.redemption import (
    CONFIRMATION,
    COLLATERAL_CONFIRMATION,
    CollateralNormalizationService,
    ExternalRedemptionService,
    RedemptionError,
    RedemptionPending,
    _select_polygon_rpc,
)


NOW = datetime(2026, 7, 14, 8, 0, tzinfo=timezone.utc)
OWNER = "0x" + "1" * 40
WALLET = "0x" + "2" * 40
TARGET = "0x" + "3" * 40


def page(rows):
    return PageCoverage(tuple(rows), 2, 500, True, ("complete",))


class API:
    def __init__(self, rows):
        self.rows = rows

    def positions(self, address):
        assert address == WALLET
        return page(self.rows)


class Gateway:
    owner = OWNER
    wallet = WALLET

    def __init__(self, payouts, *, pending_once=False, submit_error=None):
        self.payouts = dict(payouts)
        self.units = {token: 1_000_000 for token in payouts}
        self.pusd = 10.0
        self.usdce = 2.0
        self.pending_once = pending_once
        self.submit_error = submit_error
        self.prepared = None
        self.submit_calls = 0

    def token_balance(self, token_id):
        return self.units[token_id]

    def build_call(self, condition_id, items):
        return TARGET, "0xdeadbeef"

    def collateral_balances(self):
        return self.pusd, self.usdce

    def prepare_request(self, plan):
        self.prepared = plan
        return {
            "from": OWNER,
            "depositWalletParams": {"deadline": str(int(time.time()) + 600)},
        }

    def submit(self, request):
        self.submit_calls += 1
        if self.submit_error is not None:
            raise self.submit_error
        return "relayer-transaction-id"

    def wait_confirmed(self, transaction_id):
        if self.pending_once:
            self.pending_once = False
            raise RedemptionPending("still pending")
        for item in self.prepared.items:
            self.units[item.token_id] = 0
            self.pusd += self.payouts[item.token_id]
        return "0x" + "a" * 64


class NormalizeGateway:
    owner = OWNER
    wallet = WALLET

    def __init__(self, *, pending_once=False):
        self.pusd = 10.0
        self.usdce = 5.25
        self.units = 5_250_000
        self.pending_once = pending_once
        self.submit_calls = 0

    def collateral_balances(self):
        return self.pusd, self.usdce

    def usdce_balance_units(self):
        return self.units

    def build_wrap_call(self, amount_units):
        assert amount_units == self.units
        return TARGET, "0xwrap"

    def prepare_calls(self, calls):
        return {
            "from": OWNER,
            "depositWalletParams": {"deadline": str(int(time.time()) + 600)},
        }

    def submit(self, request):
        self.submit_calls += 1
        return "normalization-transaction-id"

    def wait_confirmed(self, transaction_id):
        if self.pending_once:
            self.pending_once = False
            raise RedemptionPending("still pending")
        self.pusd += self.usdce
        self.usdce = 0.0
        self.units = 0
        return "0x" + "b" * 64


def official_row(token, condition, value):
    return {
        "asset": token,
        "conditionId": condition,
        "size": 1,
        "currentValue": value,
        "redeemable": True,
        "negativeRisk": False,
        "outcomeIndex": 0,
        "title": f"market {token}",
        "outcome": "Yes",
    }


def import_position(db, token, condition, cost):
    lifecycle = PositionLifecycleService(db)
    position = lifecycle.import_external_position(
        external_ref=f"snapshot:{token}",
        market_id=condition,
        token_id=token,
        shares=1,
        cost_basis_usdc=cost,
        event_cluster_id=condition,
        observed_at=NOW,
    )
    lifecycle.mark_redeemable(position.root_position_id, f"resolved:{condition}")
    AccountingLedger(db).post_batch(
        external_ref=f"external_import:{position.root_position_id}",
        event_type="EXTERNAL_POSITION_IMPORT",
        occurred_at=NOW,
        mode=ExecutionMode.LIVE,
        root_position_id=position.root_position_id,
        lines=(
            LedgerLine(
                POSITION_COST_PREFIX + token,
                token,
                debit=cost,
                valuation_usdc=cost,
                memo="external position import",
            ),
            LedgerLine(
                EXTERNAL_CAPITAL_ACCOUNT,
                "USDC",
                credit=cost,
                valuation_usdc=cost,
                memo="external capital adoption",
            ),
        ),
    )
    return position.root_position_id


class ExternalRedemptionTests(unittest.TestCase):
    def make_db(self, directory):
        db = TradingCoreDB(Path(directory) / "core.sqlite3")
        db.migrate()
        return db

    def test_rpc_selection_falls_back_to_a_healthy_polygon_endpoint(self):
        class Response:
            def raise_for_status(self):
                return None

            def json(self):
                return {"result": "0x89"}

        class Session:
            def __init__(self):
                self.urls = []

            def post(self, url, **kwargs):
                self.urls.append(url)
                if url == "https://slow.invalid":
                    raise requests.Timeout("slow")
                return Response()

        session = Session()
        selected = _select_polygon_rpc(
            session, ("https://slow.invalid", "https://healthy.invalid")
        )
        self.assertEqual(selected, "https://healthy.invalid")
        self.assertEqual(session.urls, ["https://slow.invalid", "https://healthy.invalid"])

    def test_rpc_selection_retries_a_transiently_unhealthy_endpoint(self):
        class Response:
            def raise_for_status(self):
                return None

            def json(self):
                return {"result": "0x89"}

        class Session:
            calls = 0

            def post(self, url, **kwargs):
                self.calls += 1
                if self.calls < 3:
                    raise requests.Timeout("transient")
                return Response()

        session = Session()
        with patch("trading_core.redemption.time.sleep") as sleep:
            selected = _select_polygon_rpc(session, ("https://flaky.invalid",))
        self.assertEqual(selected, "https://flaky.invalid")
        self.assertEqual(session.calls, 3)
        self.assertEqual(sleep.call_count, 2)

    def test_winner_then_zero_value_positions_close_ledger_and_ignore_api_lag(self):
        with tempfile.TemporaryDirectory() as directory:
            db = self.make_db(directory)
            winner = ("101", "0x" + "a" * 64, 5.25, 8.0)
            loser = ("102", "0x" + "b" * 64, 0.0, 3.0)
            winner_root = import_position(db, winner[0], winner[1], winner[3])
            loser_root = import_position(db, loser[0], loser[1], loser[3])
            rows = [official_row(*winner[:3]), official_row(*loser[:3])]
            gateway = Gateway({winner[0]: winner[2], loser[0]: loser[2]})
            service = ExternalRedemptionService(db, gateway=gateway, api=API(rows))

            report = service.report()
            self.assertEqual(report["condition_count"], 2)
            self.assertEqual(report["expected_proceeds_usdc"], 5.25)

            with patch.dict(os.environ, {"POLYMARKET_REDEMPTION_ENABLED": "1"}):
                first = service.execute(max_conditions=1, confirmation=CONFIRMATION)
                self.assertEqual(first["results"][0]["actual_proceeds_usdc"], 5.25)
                # The fake official API deliberately still returns the settled
                # winner.  Durable local state must prevent a second redemption.
                self.assertEqual(service.report()["condition_count"], 1)
                second = service.execute(max_conditions=1, confirmation=CONFIRMATION)
                self.assertEqual(second["results"][0]["actual_proceeds_usdc"], 0.0)
                self.assertEqual(service.execute(max_conditions=1, confirmation=CONFIRMATION)["processed"], 0)

            self.assertEqual(PositionLifecycleService(db).get(winner_root).status.value, "SETTLED")
            self.assertEqual(PositionLifecycleService(db).get(loser_root).status.value, "SETTLED")
            conn = db.connect_read_only()
            try:
                self.assertEqual(
                    conn.execute(
                        "SELECT COUNT(*) FROM root_position WHERE strategy_version='external_unlinked' AND status!='SETTLED'"
                    ).fetchone()[0],
                    0,
                )
                self.assertEqual(
                    conn.execute("SELECT COUNT(*) FROM external_redemption_attempt WHERE status='RECONCILED'").fetchone()[0],
                    2,
                )
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM external_redemption_event").fetchone()[0], 10)
            finally:
                conn.close()
            writable = db.connect()
            try:
                with self.assertRaises(sqlite3.IntegrityError):
                    writable.execute("UPDATE external_redemption_attempt SET status='FAILED'")
            finally:
                writable.close()
            self.assertEqual(AccountingLedger(db).balance(POSITION_COST_PREFIX + winner[0], asset=winner[0]), 0)
            self.assertEqual(AccountingLedger(db).balance(POSITION_COST_PREFIX + loser[0], asset=loser[0]), 0)

    def test_rounded_zero_value_accepts_confirmed_sub_cent_payout(self):
        with tempfile.TemporaryDirectory() as directory:
            db = self.make_db(directory)
            token, condition = "103", "0x" + "f" * 64
            root = import_position(db, token, condition, 18.3215)
            gateway = Gateway({token: 0.004614})
            service = ExternalRedemptionService(
                db,
                gateway=gateway,
                api=API([official_row(token, condition, 0.0)]),
            )

            with patch.dict(os.environ, {"POLYMARKET_REDEMPTION_ENABLED": "1"}):
                result = service.execute(max_conditions=1, confirmation=CONFIRMATION)

            self.assertEqual(result["results"][0]["actual_proceeds_usdc"], 0.004614)
            position = PositionLifecycleService(db).get(root)
            self.assertEqual(position.status.value, "SETTLED")
            self.assertAlmostEqual(position.realized_pnl_usdc, -18.316886, places=6)
            self.assertEqual(AccountingLedger(db).balance(POSITION_COST_PREFIX + token, asset=token), 0)

    def test_execute_requires_both_gates(self):
        with tempfile.TemporaryDirectory() as directory:
            db = self.make_db(directory)
            token, condition = "201", "0x" + "c" * 64
            import_position(db, token, condition, 1.0)
            service = ExternalRedemptionService(
                db,
                gateway=Gateway({token: 0.0}),
                api=API([official_row(token, condition, 0.0)]),
            )
            with patch.dict(os.environ, {}, clear=True):
                with self.assertRaisesRegex(RedemptionError, "not enabled"):
                    service.execute(max_conditions=1, confirmation=CONFIRMATION)
            with patch.dict(os.environ, {"POLYMARKET_REDEMPTION_ENABLED": "1"}):
                with self.assertRaisesRegex(RedemptionError, "--confirm"):
                    service.execute(max_conditions=1, confirmation="wrong")

    def test_pending_transaction_resumes_without_resubmission(self):
        with tempfile.TemporaryDirectory() as directory:
            db = self.make_db(directory)
            token, condition = "301", "0x" + "d" * 64
            root = import_position(db, token, condition, 2.0)
            gateway = Gateway({token: 1.0}, pending_once=True)
            service = ExternalRedemptionService(
                db, gateway=gateway, api=API([official_row(token, condition, 1.0)])
            )
            with patch.dict(os.environ, {"POLYMARKET_REDEMPTION_ENABLED": "1"}):
                with self.assertRaises(RedemptionPending):
                    service.execute(max_conditions=1, confirmation=CONFIRMATION)
                self.assertEqual(PositionLifecycleService(db).get(root).status.value, "REDEEMING")
                result = service.execute(max_conditions=1, confirmation=CONFIRMATION)
            self.assertEqual(result["results"][0]["status"], "RECONCILED")
            self.assertEqual(gateway.submit_calls, 1)

    def test_ambiguous_submit_fails_closed_and_is_not_retried(self):
        with tempfile.TemporaryDirectory() as directory:
            db = self.make_db(directory)
            token, condition = "401", "0x" + "e" * 64
            root = import_position(db, token, condition, 2.0)
            gateway = Gateway({token: 0.0}, submit_error=requests.Timeout("unknown submit result"))
            service = ExternalRedemptionService(
                db, gateway=gateway, api=API([official_row(token, condition, 0.0)])
            )
            with patch.dict(os.environ, {"POLYMARKET_REDEMPTION_ENABLED": "1"}):
                with self.assertRaises(requests.Timeout):
                    service.execute(max_conditions=1, confirmation=CONFIRMATION)
                with self.assertRaisesRegex(RedemptionError, "ambiguous submission"):
                    service.execute(max_conditions=1, confirmation=CONFIRMATION)
            self.assertEqual(gateway.submit_calls, 1)
            self.assertEqual(PositionLifecycleService(db).get(root).status.value, "REDEEMING")
            conn = db.connect_read_only()
            try:
                self.assertEqual(
                    conn.execute("SELECT status FROM external_redemption_attempt").fetchone()[0],
                    "SUBMISSION_UNKNOWN",
                )
            finally:
                conn.close()

    def test_collateral_normalization_is_gated_durable_and_idempotent(self):
        with tempfile.TemporaryDirectory() as directory:
            db = self.make_db(directory)
            gateway = NormalizeGateway()
            service = CollateralNormalizationService(db, gateway=gateway)
            self.assertTrue(service.report()["normalization_required"])
            with patch.dict(os.environ, {}, clear=True):
                with self.assertRaisesRegex(RedemptionError, "not enabled"):
                    service.execute(confirmation=COLLATERAL_CONFIRMATION)
            with patch.dict(
                os.environ, {"POLYMARKET_COLLATERAL_NORMALIZATION_ENABLED": "1"}
            ):
                result = service.execute(confirmation=COLLATERAL_CONFIRMATION)
                again = service.execute(confirmation=COLLATERAL_CONFIRMATION)
            self.assertEqual(result["status"], "RECONCILED")
            self.assertEqual(result["amount_usdc"], 5.25)
            self.assertEqual(result["pusd_after_usdc"], 15.25)
            self.assertEqual(result["usdce_after_usdc"], 0.0)
            self.assertTrue(again["idempotent"])
            self.assertEqual(gateway.submit_calls, 1)
            conn = db.connect_read_only()
            try:
                self.assertEqual(
                    conn.execute("SELECT COUNT(*) FROM account_maintenance_event").fetchone()[0],
                    5,
                )
            finally:
                conn.close()

    def test_collateral_normalization_resumes_a_pending_transaction(self):
        with tempfile.TemporaryDirectory() as directory:
            db = self.make_db(directory)
            gateway = NormalizeGateway(pending_once=True)
            service = CollateralNormalizationService(db, gateway=gateway)
            with patch.dict(
                os.environ, {"POLYMARKET_COLLATERAL_NORMALIZATION_ENABLED": "1"}
            ):
                with self.assertRaises(RedemptionPending):
                    service.execute(confirmation=COLLATERAL_CONFIRMATION)
                result = service.execute(confirmation=COLLATERAL_CONFIRMATION)
            self.assertEqual(result["status"], "RECONCILED")
            self.assertEqual(gateway.submit_calls, 1)


if __name__ == "__main__":
    unittest.main()
