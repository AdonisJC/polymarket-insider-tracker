"""Persistence, immutability, and restart tests for the v5 control plane."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3
import tempfile
import unittest

from trading_core.contracts import ExecutionMode
from trading_core.database import MIGRATIONS, TradingCoreDB
from trading_core.maker_market_phase import MarketPhase
from trading_core.maker_order_control_store import (
    ExecutionCommandStatus,
    ExecutionCommandType,
    ImmutableControlConflict,
    MakerOrderControlStore,
)
from trading_core.maker_order_lifecycle import (
    DecisionReason,
    HealthState,
    LifecycleAction,
    OrderLifecycleDecision,
    OrderLifecycleState,
    QuoteIntentEnvelope,
    decide_order_lifecycle,
)
from trading_core.maker_quote_intent import PriceTickRange, QuoteIntent, QuotePurpose
from trading_core.maker_store import MakerStore


NOW = datetime(2026, 7, 17, 1, 2, 3, tzinfo=timezone.utc)
STRATEGY = "maker-condition-v5-test"
EVIDENCE = "maker-evidence-v5-test"


def quote_intent(*, issued_at: datetime = NOW) -> QuoteIntent:
    return QuoteIntent(
        market_id="market-1",
        event_id="event-1",
        token_id="yes-token",
        complement_token_id="no-token",
        side="BUY",
        purpose=QuotePurpose.ENTRY,
        price_range=PriceTickRange(0.39, 0.41, 0.01),
        minimum_remaining_size=8.0,
        target_remaining_size=10.0,
        maximum_remaining_size=12.0,
        expected_net_ev_lcb_usdc=0.05,
        condition_risk_permitted=True,
        portfolio_risk_permitted=True,
        market_phase=MarketPhase.NORMAL.value,
        issued_at=issued_at,
        valid_until=issued_at + timedelta(minutes=10),
        strategy_version=STRATEGY,
        evidence_version=EVIDENCE,
        watermark_identity="watermark-100",
    )


def envelope() -> QuoteIntentEnvelope:
    return QuoteIntentEnvelope(0.39, 0.40, 0.41, 8.0, 10.0, 12.0)


class MakerOrderControlStoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.path = Path(self.temporary.name) / "control.sqlite3"
        self.db = TradingCoreDB(self.path)
        self.db.migrate()
        self.store = MakerOrderControlStore(self.db)
        self.intent = quote_intent()
        self.revision_id = self.store.record_quote_intent(
            mode=ExecutionMode.SHADOW,
            intent=self.intent,
            metadata={"source": "test"},
        )

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def _working_order(self) -> str:
        order_id = MakerStore(self.db).create_order(
            client_order_id=f"client-{self.id()}",
            mode=ExecutionMode.SHADOW,
            strategy_version=STRATEGY,
            data_quality_version=EVIDENCE,
            market_id="market-1",
            token_id="yes-token",
            complement_token_id="no-token",
            side="BUY",
            price=0.40,
            size=10.0,
            queue_ahead=100.0,
            now=NOW,
        )
        return order_id

    def _decision(
        self,
        *,
        working: bool = False,
        case: str = "",
    ) -> tuple[str, OrderLifecycleState]:
        order_id = self._working_order() if working else ""
        state = OrderLifecycleState(
            health=HealthState.HEALTHY,
            has_working_order=working,
            intent=envelope(),
            order_price=0.40 if working else None,
            remaining_size=10.0 if working else 0.0,
            keep_value_lcb=0.05 if working else None,
            replacement_value_lcb=0.06 if working else None,
            replacement_advantage_lcb=0.001 if working else None,
            minimum_replacement_advantage=0.01,
        )
        decision = decide_order_lifecycle(state)
        decision_id = self.store.record_decision(
            mode=ExecutionMode.SHADOW,
            strategy_version=STRATEGY,
            evidence_version=EVIDENCE,
            state=state,
            decision=decision,
            observed_at=NOW,
            intent_revision_id=self.revision_id,
            order_id=order_id or None,
            details={"case": case or ("working" if working else "new")},
        )
        return decision_id, state

    def _prepared_submit(self, *, case: str) -> tuple[str, dict]:
        decision_id, _ = self._decision(case=case)
        prepared = self.store.prepare_submit(
            decision_id=decision_id,
            mode=ExecutionMode.SHADOW,
            intent=self.intent,
            size=self.intent.target_remaining_size,
            queue_ahead=100.0,
            diagnostics={"case": case},
            now=NOW,
        )
        return decision_id, prepared

    def test_migration_12_has_only_control_plane_tables_and_is_repeatable(self) -> None:
        self.db.migrate()
        conn = self.db.connect()
        try:
            tables = {
                str(row[0])
                for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
            version = conn.execute("SELECT MAX(version) FROM core_schema_version").fetchone()[0]
        finally:
            conn.close()
        self.assertGreaterEqual(len(MIGRATIONS), 12)
        self.assertEqual(version, len(MIGRATIONS))
        self.assertTrue({
            "maker_quote_intent", "maker_order_decision", "maker_execution_command",
        }.issubset(tables))
        self.assertIn("maker_order", tables)
        self.assertIn("maker_fill", tables)
        self.assertIn("maker_inventory_versioned", tables)
        self.assertNotIn("maker_control_fill", tables)
        self.assertNotIn("maker_control_inventory", tables)

    def test_quote_intent_is_content_idempotent_and_immutable(self) -> None:
        replay = self.store.record_quote_intent(
            mode=ExecutionMode.SHADOW,
            intent=self.intent,
            metadata={"source": "test"},
        )
        self.assertEqual(replay, self.revision_id)
        loaded = self.store.quote_intent(self.revision_id)
        self.assertIsNotNone(loaded)
        self.assertEqual(loaded.placement_price, self.intent.placement_price)
        replay_with_different_metadata = self.store.record_quote_intent(
            mode=ExecutionMode.SHADOW,
            intent=self.intent,
            metadata={"source": "different"},
        )
        self.assertEqual(replay_with_different_metadata, self.revision_id)
        conn = self.db.connect()
        try:
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute(
                    "UPDATE maker_quote_intent SET maximum_price=0.42 WHERE revision_id=?",
                    (self.revision_id,),
                )
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute(
                    "DELETE FROM maker_quote_intent WHERE revision_id=?",
                    (self.revision_id,),
                )
        finally:
            conn.close()

        risk_reducing = replace(
            self.intent,
            purpose=QuotePurpose.RISK_REDUCING_BUY,
            expected_net_ev_lcb_usdc=-0.01,
            market_phase=MarketPhase.REDUCE_ONLY.value,
        )
        self.assertEqual(
            self.store.record_quote_intent(
                mode=ExecutionMode.SHADOW,
                intent=risk_reducing,
            ),
            risk_reducing.revision_id,
        )

    def test_legacy_intent_without_placement_risk_contract_fails_closed(self) -> None:
        # Simulate an immutable row written by the pre-v5.1.2 binary.  Dropping
        # the trigger is confined to this disposable fixture; production rows
        # remain append-only and are retained as non-executable audit evidence.
        conn = self.db.connect()
        try:
            conn.execute("DROP TRIGGER trg_maker_quote_intent_no_update")
            conn.execute(
                "UPDATE maker_quote_intent SET payload_json='{}' WHERE revision_id=?",
                (self.revision_id,),
            )
            conn.commit()
        finally:
            conn.close()
        self.assertIsNone(self.store.quote_intent(self.revision_id))

    def test_decision_references_existing_order_ledger_and_is_immutable(self) -> None:
        decision_id, state = self._decision(working=True)
        read_conn = self.store.db.connect_read_only()
        try:
            order_id = str(read_conn.execute(
                "SELECT order_id FROM maker_order LIMIT 1"
            ).fetchone()[0])
        finally:
            read_conn.close()
        replay = self.store.record_decision(
            mode=ExecutionMode.SHADOW,
            strategy_version=STRATEGY,
            evidence_version=EVIDENCE,
            state=state,
            decision=decide_order_lifecycle(state),
            observed_at=NOW,
            intent_revision_id=self.revision_id,
            order_id=order_id,
            details={"case": "working"},
        )
        self.assertEqual(replay, decision_id)
        conn = self.db.connect()
        try:
            row = conn.execute(
                "SELECT order_id,state_hash,action FROM maker_order_decision WHERE decision_id=?",
                (decision_id,),
            ).fetchone()
            self.assertTrue(row["order_id"])
            self.assertTrue(str(row["state_hash"]).startswith("maker_order_lifecycle_state_"))
            self.assertEqual(row["action"], LifecycleAction.KEEP.value)
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute(
                    "UPDATE maker_order_decision SET reason='changed' WHERE decision_id=?",
                    (decision_id,),
                )
        finally:
            conn.close()

    def test_inconsistent_decision_and_cross_partition_links_fail_closed(self) -> None:
        state = OrderLifecycleState(
            health=HealthState.HEALTHY,
            has_working_order=False,
            intent=envelope(),
        )
        wrong = OrderLifecycleDecision(
            action=LifecycleAction.CANCEL,
            reason=DecisionReason.NO_ACTIVE_INTENT,
            price_within_intent=None,
            size_within_intent=None,
            keep_value_lcb=None,
            replacement_value_lcb=None,
            replacement_advantage_lcb=None,
        )
        with self.assertRaises(ValueError):
            self.store.record_decision(
                mode=ExecutionMode.SHADOW,
                strategy_version=STRATEGY,
                evidence_version=EVIDENCE,
                state=state,
                decision=wrong,
                observed_at=NOW,
                intent_revision_id=self.revision_id,
            )
        with self.assertRaises(ValueError):
            self.store.record_decision(
                mode=ExecutionMode.SHADOW,
                strategy_version=STRATEGY,
                evidence_version="wrong-evidence",
                state=state,
                decision=decide_order_lifecycle(state),
                observed_at=NOW,
                intent_revision_id=self.revision_id,
            )

    def test_command_outbox_transition_graph_and_restart_enumeration(self) -> None:
        _, pending_prepared = self._prepared_submit(case="pending")
        pending = str(pending_prepared["command_id"])
        _, dispatching_prepared = self._prepared_submit(case="dispatching")
        dispatching = str(dispatching_prepared["command_id"])
        self.store.transition_command(
            dispatching, ExecutionCommandStatus.DISPATCHING, now=NOW + timedelta(seconds=2),
        )
        _, unknown_prepared = self._prepared_submit(case="unknown")
        unknown = str(unknown_prepared["command_id"])
        self.store.transition_command(
            unknown, ExecutionCommandStatus.DISPATCHING, now=NOW + timedelta(seconds=4),
        )
        self.store.transition_command(
            unknown,
            ExecutionCommandStatus.UNKNOWN,
            error="venue timeout; outcome unknown",
            now=NOW + timedelta(seconds=5),
        )
        _, acked_prepared = self._prepared_submit(case="acked")
        acked = str(acked_prepared["command_id"])
        self.store.transition_command(acked, ExecutionCommandStatus.DISPATCHING)
        self.store.transition_command(
            acked, ExecutionCommandStatus.ACKED, response={"order_id": "venue-1"},
        )
        _, failed_prepared = self._prepared_submit(case="failed")
        failed = str(failed_prepared["command_id"])
        self.store.transition_command(
            failed, ExecutionCommandStatus.FAILED, error="preflight rejected",
        )

        restarted = MakerOrderControlStore(TradingCoreDB(self.path))
        unresolved = restarted.unresolved_commands(
            mode=ExecutionMode.SHADOW,
            strategy_version=self.intent.strategy_version,
            evidence_version=self.intent.evidence_version,
        )
        self.assertEqual(
            {row["command_id"] for row in unresolved},
            {pending, dispatching, unknown},
        )
        by_id = {row["command_id"]: row for row in unresolved}
        self.assertEqual(by_id[pending]["attempt_count"], 0)
        self.assertEqual(by_id[dispatching]["attempt_count"], 1)
        self.assertEqual(by_id[unknown]["status"], ExecutionCommandStatus.UNKNOWN.value)

    def test_invalid_command_transition_and_terminal_mutation_are_blocked(self) -> None:
        _, prepared = self._prepared_submit(case="invalid-transition")
        command_id = str(prepared["command_id"])
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.transition_command(command_id, ExecutionCommandStatus.ACKED)
        self.store.transition_command(command_id, ExecutionCommandStatus.DISPATCHING)
        self.store.transition_command(command_id, ExecutionCommandStatus.ACKED)
        conn = self.db.connect()
        try:
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute(
                    "UPDATE maker_execution_command SET last_error='changed' WHERE command_id=?",
                    (command_id,),
                )
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute(
                    "DELETE FROM maker_execution_command WHERE command_id=?",
                    (command_id,),
                )
        finally:
            conn.close()

    def test_submit_preparation_is_atomic_and_idempotent(self) -> None:
        decision_id, _ = self._decision(case="stable-submit")
        first = self.store.prepare_submit(
            decision_id=decision_id,
            mode=ExecutionMode.SHADOW,
            intent=self.intent,
            size=self.intent.target_remaining_size,
            queue_ahead=100.0,
            diagnostics={"case": "stable-submit"},
            now=NOW,
        )
        replay = self.store.prepare_submit(
            decision_id=decision_id,
            mode=ExecutionMode.SHADOW,
            intent=self.intent,
            size=self.intent.target_remaining_size,
            queue_ahead=100.0,
            diagnostics={"case": "stable-submit"},
            now=NOW,
        )
        self.assertEqual(replay["order_id"], first["order_id"])
        self.assertEqual(replay["command_id"], first["command_id"])
        self.assertTrue(replay["replayed"])
        conn = self.db.connect_read_only()
        try:
            self.assertEqual(
                conn.execute(
                    "SELECT COUNT(*) FROM maker_order WHERE order_id=?",
                    (first["order_id"],),
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                conn.execute(
                    "SELECT COUNT(*) FROM maker_execution_command WHERE decision_id=?",
                    (decision_id,),
                ).fetchone()[0],
                1,
            )
        finally:
            conn.close()
        with self.assertRaises(ValueError):
            self.store.prepare_submit(
                decision_id=decision_id,
                mode=ExecutionMode.SHADOW,
                intent=self.intent,
                size=self.intent.target_remaining_size,
                queue_ahead=100.0,
                diagnostics={"quote_intent_revision_id": "forged"},
            )

    def test_keep_decision_cannot_emit_an_execution_command(self) -> None:
        decision_id, _ = self._decision(working=True)
        conn = self.store.db.connect_read_only()
        try:
            order_id = str(conn.execute(
                "SELECT order_id FROM maker_order LIMIT 1"
            ).fetchone()[0])
        finally:
            conn.close()
        with self.assertRaises(ValueError):
            self.store.create_command(
                decision_id=decision_id,
                command_type=ExecutionCommandType.CANCEL,
                idempotency_key="illegal-command-for-keep",
                order_id=order_id,
            )

    def test_submit_command_requires_prepared_order(self) -> None:
        decision_id, _ = self._decision()
        with self.assertRaises(ValueError):
            self.store.create_command(
                decision_id=decision_id,
                command_type=ExecutionCommandType.SUBMIT,
                idempotency_key="submit-without-order",
            )


if __name__ == "__main__":
    unittest.main()
