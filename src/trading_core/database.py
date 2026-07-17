"""SQLite runtime store for the evidence-gated trading core."""

from __future__ import annotations

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
from typing import Iterator


MIGRATIONS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS core_schema_version (
        version INTEGER PRIMARY KEY,
        applied_at TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS canonical_event (
        event_id TEXT PRIMARY KEY,
        source TEXT NOT NULL,
        source_id TEXT NOT NULL,
        event_type TEXT NOT NULL,
        event_time TEXT NOT NULL,
        available_at TEXT NOT NULL,
        ingested_at TEXT NOT NULL,
        market_id TEXT NOT NULL DEFAULT '',
        token_id TEXT NOT NULL DEFAULT '',
        actor TEXT NOT NULL DEFAULT '',
        actor_role TEXT NOT NULL DEFAULT 'unknown',
        economic_side TEXT NOT NULL DEFAULT '',
        shares REAL NOT NULL DEFAULT 0 CHECK(shares >= 0),
        notional_usdc REAL NOT NULL DEFAULT 0 CHECK(notional_usdc >= 0),
        price REAL,
        block_number INTEGER,
        tx_hash TEXT NOT NULL DEFAULT '',
        log_index INTEGER,
        normalizer_version TEXT NOT NULL,
        quality TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        schema_version INTEGER NOT NULL,
        UNIQUE(source, source_id)
    );
    CREATE INDEX IF NOT EXISTS idx_core_event_time ON canonical_event(event_time, event_id);
    CREATE INDEX IF NOT EXISTS idx_core_available ON canonical_event(available_at, event_id);
    CREATE INDEX IF NOT EXISTS idx_core_market ON canonical_event(market_id, token_id, event_time);

    CREATE TABLE IF NOT EXISTS source_watermark (
        source TEXT NOT NULL,
        stream TEXT NOT NULL,
        covered_from TEXT NOT NULL,
        covered_until TEXT NOT NULL,
        observed_count INTEGER NOT NULL CHECK(observed_count >= 0),
        cursor TEXT NOT NULL DEFAULT '',
        complete INTEGER NOT NULL CHECK(complete IN (0, 1)),
        checked_at TEXT NOT NULL,
        details_json TEXT NOT NULL DEFAULT '{}',
        PRIMARY KEY(source, stream)
    );

    CREATE TABLE IF NOT EXISTS feature_snapshot (
        snapshot_id TEXT PRIMARY KEY,
        as_of TEXT NOT NULL,
        market_id TEXT NOT NULL,
        token_id TEXT NOT NULL,
        feature_version TEXT NOT NULL,
        inputs_hash TEXT NOT NULL,
        features_json TEXT NOT NULL,
        created_at TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS signal_decision (
        signal_id TEXT PRIMARY KEY,
        snapshot_id TEXT NOT NULL REFERENCES feature_snapshot(snapshot_id),
        model_version TEXT NOT NULL,
        mode TEXT NOT NULL CHECK(mode IN ('dry_run','shadow','live')),
        decision TEXT NOT NULL CHECK(decision IN ('TRADE','ABSTAIN')),
        event_cluster_id TEXT NOT NULL DEFAULT '',
        as_of TEXT NOT NULL,
        expires_at TEXT NOT NULL,
        payload_json TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS intention_to_trade (
        candidate_id TEXT PRIMARY KEY,
        signal_id TEXT,
        mode TEXT NOT NULL CHECK(mode IN ('dry_run','shadow','live')),
        outcome TEXT NOT NULL,
        reason TEXT NOT NULL,
        occurred_at TEXT NOT NULL,
        payload_json TEXT NOT NULL DEFAULT '{}'
    );

    CREATE TABLE IF NOT EXISTS risk_reservation (
        reservation_id TEXT PRIMARY KEY,
        signal_id TEXT NOT NULL,
        event_cluster_id TEXT NOT NULL,
        amount_usdc REAL NOT NULL CHECK(amount_usdc > 0),
        max_loss_usdc REAL NOT NULL CHECK(max_loss_usdc > 0),
        status TEXT NOT NULL CHECK(status IN ('ACTIVE','CONSUMED','RELEASED','EXPIRED')),
        created_at TEXT NOT NULL,
        expires_at TEXT NOT NULL,
        released_at TEXT
    );
    CREATE INDEX IF NOT EXISTS idx_risk_active ON risk_reservation(status, expires_at, event_cluster_id);

    CREATE TABLE IF NOT EXISTS core_trade_intent (
        intent_id TEXT PRIMARY KEY,
        signal_id TEXT NOT NULL,
        reservation_id TEXT NOT NULL REFERENCES risk_reservation(reservation_id),
        idempotency_key TEXT NOT NULL UNIQUE,
        mode TEXT NOT NULL CHECK(mode IN ('dry_run','shadow','live')),
        status TEXT NOT NULL,
        market_id TEXT NOT NULL,
        token_id TEXT NOT NULL,
        event_cluster_id TEXT NOT NULL,
        created_at TEXT NOT NULL,
        expires_at TEXT NOT NULL,
        payload_json TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS intent_transition (
        transition_id INTEGER PRIMARY KEY AUTOINCREMENT,
        intent_id TEXT NOT NULL REFERENCES core_trade_intent(intent_id),
        from_status TEXT,
        to_status TEXT NOT NULL,
        occurred_at TEXT NOT NULL,
        reason TEXT NOT NULL,
        details_json TEXT NOT NULL DEFAULT '{}'
    );
    CREATE INDEX IF NOT EXISTS idx_intent_transition ON intent_transition(intent_id, transition_id);
    CREATE TABLE IF NOT EXISTS core_fill (
        fill_id TEXT PRIMARY KEY,
        intent_id TEXT NOT NULL REFERENCES core_trade_intent(intent_id),
        order_attempt_id TEXT NOT NULL,
        exchange_order_id TEXT NOT NULL,
        token_id TEXT NOT NULL,
        occurred_at TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        UNIQUE(exchange_order_id, fill_id)
    );

    CREATE TABLE IF NOT EXISTS root_position (
        root_position_id TEXT PRIMARY KEY,
        strategy_version TEXT NOT NULL,
        mode TEXT NOT NULL CHECK(mode IN ('dry_run','shadow','live')),
        market_id TEXT NOT NULL,
        token_id TEXT NOT NULL,
        event_cluster_id TEXT NOT NULL,
        status TEXT NOT NULL,
        opened_at TEXT,
        closed_at TEXT,
        shares REAL NOT NULL DEFAULT 0,
        cost_basis_usdc REAL NOT NULL DEFAULT 0,
        realized_pnl_usdc REAL,
        censored_reason TEXT NOT NULL DEFAULT '',
        updated_at TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS position_event (
        position_event_id TEXT PRIMARY KEY,
        root_position_id TEXT NOT NULL REFERENCES root_position(root_position_id),
        event_type TEXT NOT NULL,
        occurred_at TEXT NOT NULL,
        external_ref TEXT NOT NULL DEFAULT '',
        payload_json TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS ledger_batch (
        batch_id TEXT PRIMARY KEY,
        external_ref TEXT NOT NULL UNIQUE,
        event_type TEXT NOT NULL,
        occurred_at TEXT NOT NULL,
        mode TEXT NOT NULL CHECK(mode IN ('dry_run','shadow','live')),
        root_position_id TEXT,
        created_at TEXT NOT NULL,
        previous_hash TEXT NOT NULL,
        batch_hash TEXT NOT NULL UNIQUE,
        metadata_json TEXT NOT NULL DEFAULT '{}'
    );
    CREATE TABLE IF NOT EXISTS ledger_line (
        line_id INTEGER PRIMARY KEY AUTOINCREMENT,
        batch_id TEXT NOT NULL REFERENCES ledger_batch(batch_id),
        account TEXT NOT NULL,
        asset TEXT NOT NULL,
        debit REAL NOT NULL DEFAULT 0 CHECK(debit >= 0),
        credit REAL NOT NULL DEFAULT 0 CHECK(credit >= 0),
        valuation_usdc REAL NOT NULL,
        memo TEXT NOT NULL DEFAULT '',
        CHECK((debit > 0 AND credit = 0) OR (credit > 0 AND debit = 0))
    );
    CREATE INDEX IF NOT EXISTS idx_ledger_position ON ledger_batch(root_position_id, occurred_at);

    CREATE TABLE IF NOT EXISTS account_snapshot (
        snapshot_id TEXT PRIMARY KEY,
        source TEXT NOT NULL,
        observed_at TEXT NOT NULL,
        cash_usdc REAL NOT NULL,
        positions_value_usdc REAL NOT NULL,
        equity_usdc REAL NOT NULL,
        payload_json TEXT NOT NULL,
        source_hash TEXT NOT NULL UNIQUE
    );
    CREATE TABLE IF NOT EXISTS reconciliation_break (
        break_id TEXT PRIMARY KEY,
        snapshot_id TEXT NOT NULL REFERENCES account_snapshot(snapshot_id),
        severity TEXT NOT NULL,
        difference_usdc REAL NOT NULL,
        status TEXT NOT NULL CHECK(status IN ('OPEN','EXPLAINED','RESOLVED')),
        detected_at TEXT NOT NULL,
        resolved_at TEXT,
        explanation TEXT NOT NULL DEFAULT ''
    );

    CREATE TABLE IF NOT EXISTS live_arm (
        arm_id TEXT PRIMARY KEY,
        issued_at TEXT NOT NULL,
        expires_at TEXT NOT NULL,
        max_total_usdc REAL NOT NULL CHECK(max_total_usdc > 0),
        max_order_usdc REAL NOT NULL CHECK(max_order_usdc > 0),
        consumed_usdc REAL NOT NULL DEFAULT 0 CHECK(consumed_usdc >= 0),
        revoked_at TEXT,
        operator_hash TEXT NOT NULL,
        reason TEXT NOT NULL
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS evaluation_record (
        root_position_id TEXT PRIMARY KEY REFERENCES root_position(root_position_id),
        strategy_version TEXT NOT NULL,
        feature_version TEXT NOT NULL,
        mode TEXT NOT NULL CHECK(mode IN ('dry_run','shadow','live')),
        market_id TEXT NOT NULL,
        market_cohort TEXT NOT NULL,
        event_cluster_id TEXT NOT NULL,
        event_time TEXT NOT NULL,
        decision_at TEXT NOT NULL,
        available_at TEXT NOT NULL,
        ingested_at TEXT NOT NULL,
        resolved_at TEXT NOT NULL,
        status TEXT NOT NULL,
        outcome INTEGER CHECK(outcome IN (0,1) OR outcome IS NULL),
        predicted_probability REAL NOT NULL CHECK(predicted_probability BETWEEN 0 AND 1),
        market_probability REAL NOT NULL CHECK(market_probability BETWEEN 0 AND 1),
        pnl_usdc REAL,
        fee_usdc REAL NOT NULL DEFAULT 0,
        payload_json TEXT NOT NULL DEFAULT '{}',
        created_at TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_evaluation_partition
        ON evaluation_record(mode,strategy_version,resolved_at);

    CREATE TABLE IF NOT EXISTS feature_snapshot_event (
        snapshot_id TEXT NOT NULL REFERENCES feature_snapshot(snapshot_id),
        event_id TEXT NOT NULL REFERENCES canonical_event(event_id),
        PRIMARY KEY(snapshot_id,event_id)
    );
    CREATE TRIGGER IF NOT EXISTS trg_snapshot_event_no_update
    BEFORE UPDATE ON feature_snapshot_event BEGIN
        SELECT RAISE(ABORT, 'snapshot evidence is immutable');
    END;
    CREATE TRIGGER IF NOT EXISTS trg_snapshot_event_no_delete
    BEFORE DELETE ON feature_snapshot_event BEGIN
        SELECT RAISE(ABORT, 'snapshot evidence is immutable');
    END;

    CREATE TABLE IF NOT EXISTS admission_run (
        admission_id TEXT PRIMARY KEY,
        model_version TEXT NOT NULL,
        feature_version TEXT NOT NULL,
        mode TEXT NOT NULL CHECK(mode='shadow'),
        period_start TEXT NOT NULL,
        period_end TEXT NOT NULL,
        root_position_count INTEGER NOT NULL CHECK(root_position_count >= 0),
        passed INTEGER NOT NULL CHECK(passed IN (0,1)),
        report_json TEXT NOT NULL,
        created_at TEXT NOT NULL,
        expires_at TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_admission_live_gate
        ON admission_run(passed,model_version,expires_at,created_at);

    CREATE TABLE IF NOT EXISTS model_artifact (
        model_version TEXT PRIMARY KEY,
        feature_version TEXT NOT NULL,
        training_mode TEXT NOT NULL CHECK(training_mode='shadow'),
        training_start TEXT NOT NULL,
        training_end TEXT NOT NULL,
        sample_count INTEGER NOT NULL CHECK(sample_count >= 0),
        artifact_json TEXT NOT NULL,
        metrics_json TEXT NOT NULL DEFAULT '{}',
        created_at TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS reconciliation_break_resolution (
        resolution_id TEXT PRIMARY KEY,
        break_id TEXT NOT NULL REFERENCES reconciliation_break(break_id),
        evidence_snapshot_id TEXT NOT NULL REFERENCES account_snapshot(snapshot_id),
        resolved_at TEXT NOT NULL,
        explanation TEXT NOT NULL,
        UNIQUE(break_id,evidence_snapshot_id)
    );

    CREATE TABLE IF NOT EXISTS history_rebuild_run (
        rebuild_id TEXT PRIMARY KEY,
        source_watermark_id TEXT NOT NULL,
        event_count INTEGER NOT NULL,
        complete INTEGER NOT NULL CHECK(complete IN (0,1)),
        report_json TEXT NOT NULL,
        created_at TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS worker_cursor (
        worker_name TEXT PRIMARY KEY,
        cursor_value TEXT NOT NULL,
        updated_at TEXT NOT NULL
    );

    CREATE TRIGGER IF NOT EXISTS trg_evaluation_no_update
    BEFORE UPDATE ON evaluation_record BEGIN
        SELECT RAISE(ABORT, 'evaluation records are immutable');
    END;
    CREATE TRIGGER IF NOT EXISTS trg_evaluation_no_delete
    BEFORE DELETE ON evaluation_record BEGIN
        SELECT RAISE(ABORT, 'evaluation records are immutable');
    END;
    CREATE TRIGGER IF NOT EXISTS trg_admission_no_update
    BEFORE UPDATE ON admission_run BEGIN
        SELECT RAISE(ABORT, 'admission runs are immutable');
    END;
    CREATE TRIGGER IF NOT EXISTS trg_admission_no_delete
    BEFORE DELETE ON admission_run BEGIN
        SELECT RAISE(ABORT, 'admission runs are immutable');
    END;
    CREATE TRIGGER IF NOT EXISTS trg_model_artifact_no_update
    BEFORE UPDATE ON model_artifact BEGIN
        SELECT RAISE(ABORT, 'model artifacts are immutable');
    END;
    CREATE TRIGGER IF NOT EXISTS trg_model_artifact_no_delete
    BEFORE DELETE ON model_artifact BEGIN
        SELECT RAISE(ABORT, 'model artifacts are immutable');
    END;
    CREATE TRIGGER IF NOT EXISTS trg_break_resolution_no_update
    BEFORE UPDATE ON reconciliation_break_resolution BEGIN
        SELECT RAISE(ABORT, 'break resolutions are immutable');
    END;
    CREATE TRIGGER IF NOT EXISTS trg_break_resolution_no_delete
    BEFORE DELETE ON reconciliation_break_resolution BEGIN
        SELECT RAISE(ABORT, 'break resolutions are immutable');
    END;
    CREATE TRIGGER IF NOT EXISTS trg_history_rebuild_no_update
    BEFORE UPDATE ON history_rebuild_run BEGIN
        SELECT RAISE(ABORT, 'history rebuild reports are immutable');
    END;
    CREATE TRIGGER IF NOT EXISTS trg_history_rebuild_no_delete
    BEFORE DELETE ON history_rebuild_run BEGIN
        SELECT RAISE(ABORT, 'history rebuild reports are immutable');
    END;
    """,
    """
    CREATE TABLE IF NOT EXISTS maker_order (
        order_id TEXT PRIMARY KEY,
        client_order_id TEXT NOT NULL UNIQUE,
        exchange_order_id TEXT NOT NULL DEFAULT '',
        mode TEXT NOT NULL CHECK(mode IN ('shadow','live')),
        strategy_version TEXT NOT NULL,
        market_id TEXT NOT NULL,
        token_id TEXT NOT NULL,
        complement_token_id TEXT NOT NULL DEFAULT '',
        side TEXT NOT NULL CHECK(side IN ('BUY','SELL')),
        price REAL NOT NULL CHECK(price > 0 AND price < 1),
        size REAL NOT NULL CHECK(size > 0),
        filled_size REAL NOT NULL DEFAULT 0 CHECK(filled_size >= 0),
        queue_ahead REAL NOT NULL DEFAULT 0 CHECK(queue_ahead >= 0),
        status TEXT NOT NULL CHECK(status IN (
            'PENDING','RESTING','PARTIAL','FILLED','CANCEL_PENDING','CANCELED',
            'REJECTED','ACK_UNKNOWN','EXPIRED'
        )),
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        last_error TEXT NOT NULL DEFAULT '',
        metadata_json TEXT NOT NULL DEFAULT '{}'
    );
    CREATE INDEX IF NOT EXISTS idx_maker_order_active
        ON maker_order(mode,status,token_id,created_at);
    CREATE INDEX IF NOT EXISTS idx_maker_exchange_order
        ON maker_order(exchange_order_id);

    CREATE TABLE IF NOT EXISTS maker_order_event (
        event_id TEXT PRIMARY KEY,
        order_id TEXT NOT NULL REFERENCES maker_order(order_id),
        from_status TEXT,
        to_status TEXT NOT NULL,
        occurred_at TEXT NOT NULL,
        reason TEXT NOT NULL,
        details_json TEXT NOT NULL DEFAULT '{}'
    );
    CREATE INDEX IF NOT EXISTS idx_maker_order_event
        ON maker_order_event(order_id,occurred_at);

    CREATE TABLE IF NOT EXISTS maker_fill (
        fill_id TEXT PRIMARY KEY,
        order_id TEXT NOT NULL REFERENCES maker_order(order_id),
        exchange_trade_id TEXT NOT NULL DEFAULT '',
        source_event_id TEXT NOT NULL DEFAULT '',
        mode TEXT NOT NULL CHECK(mode IN ('shadow','live')),
        market_id TEXT NOT NULL,
        token_id TEXT NOT NULL,
        side TEXT NOT NULL CHECK(side IN ('BUY','SELL')),
        price REAL NOT NULL CHECK(price >= 0 AND price <= 1),
        size REAL NOT NULL CHECK(size > 0),
        fee_usdc REAL NOT NULL DEFAULT 0 CHECK(fee_usdc >= 0),
        rebate_usdc REAL NOT NULL DEFAULT 0 CHECK(rebate_usdc >= 0),
        occurred_at TEXT NOT NULL,
        metadata_json TEXT NOT NULL DEFAULT '{}',
        UNIQUE(order_id,source_event_id)
    );
    CREATE INDEX IF NOT EXISTS idx_maker_fill_time
        ON maker_fill(mode,occurred_at,token_id);

    CREATE TABLE IF NOT EXISTS maker_inventory (
        mode TEXT NOT NULL CHECK(mode IN ('shadow','live')),
        token_id TEXT NOT NULL,
        shares REAL NOT NULL DEFAULT 0,
        cost_basis_usdc REAL NOT NULL DEFAULT 0,
        realized_pnl_usdc REAL NOT NULL DEFAULT 0,
        fee_usdc REAL NOT NULL DEFAULT 0,
        rebate_usdc REAL NOT NULL DEFAULT 0,
        updated_at TEXT NOT NULL,
        PRIMARY KEY(mode,token_id)
    );

    CREATE TABLE IF NOT EXISTS maker_metric_snapshot (
        snapshot_id TEXT PRIMARY KEY,
        mode TEXT NOT NULL CHECK(mode IN ('shadow','live')),
        observed_at TEXT NOT NULL,
        cash_reserved_usdc REAL NOT NULL,
        inventory_value_usdc REAL NOT NULL,
        realized_pnl_usdc REAL NOT NULL,
        unrealized_pnl_usdc REAL NOT NULL,
        fee_usdc REAL NOT NULL,
        rebate_usdc REAL NOT NULL,
        fill_count INTEGER NOT NULL CHECK(fill_count >= 0),
        payload_json TEXT NOT NULL DEFAULT '{}'
    );
    CREATE INDEX IF NOT EXISTS idx_maker_metric_time
        ON maker_metric_snapshot(mode,observed_at);

    CREATE TABLE IF NOT EXISTS maker_worker_cursor (
        worker_name TEXT PRIMARY KEY,
        event_rowid INTEGER NOT NULL DEFAULT 0 CHECK(event_rowid >= 0),
        updated_at TEXT NOT NULL
    );

    CREATE TRIGGER IF NOT EXISTS trg_maker_fill_no_update
    BEFORE UPDATE ON maker_fill BEGIN SELECT RAISE(ABORT, 'maker fills are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_fill_no_delete
    BEFORE DELETE ON maker_fill BEGIN SELECT RAISE(ABORT, 'maker fills are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_order_event_no_update
    BEFORE UPDATE ON maker_order_event BEGIN SELECT RAISE(ABORT, 'maker order events are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_order_event_no_delete
    BEFORE DELETE ON maker_order_event BEGIN SELECT RAISE(ABORT, 'maker order events are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_metric_no_update
    BEFORE UPDATE ON maker_metric_snapshot BEGIN SELECT RAISE(ABORT, 'maker metrics are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_metric_no_delete
    BEFORE DELETE ON maker_metric_snapshot BEGIN SELECT RAISE(ABORT, 'maker metrics are immutable'); END;
    """,
    """
    -- maker metric evidence versioning (applied compatibly by migrate())
    """,
    """
    -- maker strategy evidence lineage (applied compatibly by migrate())
    """,
    """
    CREATE TABLE IF NOT EXISTS clob_book_state (
        token_id TEXT PRIMARY KEY,
        market_id TEXT NOT NULL,
        event_time TEXT NOT NULL,
        available_at TEXT NOT NULL,
        snapshot_at TEXT NOT NULL,
        connection_epoch TEXT NOT NULL,
        tick_size REAL NOT NULL CHECK(tick_size > 0),
        bids_json TEXT NOT NULL,
        asks_json TEXT NOT NULL,
        updated_at TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_clob_book_state_updated
        ON clob_book_state(updated_at,token_id);

    CREATE TABLE IF NOT EXISTS clob_mid_sample (
        token_id TEXT NOT NULL,
        sample_second INTEGER NOT NULL,
        market_id TEXT NOT NULL,
        mid_price REAL NOT NULL CHECK(mid_price > 0 AND mid_price < 1),
        best_bid REAL NOT NULL CHECK(best_bid > 0 AND best_bid < 1),
        best_ask REAL NOT NULL CHECK(best_ask > 0 AND best_ask < 1),
        available_at TEXT NOT NULL,
        PRIMARY KEY(token_id,sample_second)
    );
    CREATE INDEX IF NOT EXISTS idx_clob_mid_sample_time
        ON clob_mid_sample(sample_second,token_id);
    CREATE INDEX IF NOT EXISTS idx_clob_trade_available
        ON canonical_event(available_at,token_id,event_id)
        WHERE source='clob_market_ws' AND event_type='CLOB_TRADE';
    """,
    """
    CREATE TABLE IF NOT EXISTS market_registry (
        market_id TEXT PRIMARY KEY,
        event_id TEXT NOT NULL DEFAULT '',
        question TEXT NOT NULL DEFAULT '',
        end_date TEXT NOT NULL DEFAULT '',
        active INTEGER NOT NULL DEFAULT 1 CHECK(active IN (0,1)),
        resolved INTEGER NOT NULL DEFAULT 0 CHECK(resolved IN (0,1)),
        first_seen_at TEXT NOT NULL,
        last_seen_at TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS market_registry_token (
        market_id TEXT NOT NULL REFERENCES market_registry(market_id),
        token_id TEXT NOT NULL UNIQUE,
        outcome_index INTEGER NOT NULL CHECK(outcome_index >= 0),
        outcome_label TEXT NOT NULL DEFAULT '',
        PRIMARY KEY(market_id,token_id)
    );
    CREATE INDEX IF NOT EXISTS idx_market_registry_state
        ON market_registry(resolved,active,last_seen_at,market_id);

    CREATE TABLE IF NOT EXISTS market_resolution (
        resolution_id TEXT PRIMARY KEY,
        source_event_id TEXT NOT NULL UNIQUE,
        source TEXT NOT NULL,
        market_id TEXT NOT NULL,
        resolved_at TEXT NOT NULL,
        payout_json TEXT NOT NULL,
        status TEXT NOT NULL CHECK(status IN ('APPLIED','DUPLICATE','CONFLICT','REJECTED')),
        conflict_with TEXT NOT NULL DEFAULT '',
        payload_json TEXT NOT NULL DEFAULT '{}',
        created_at TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_market_resolution_market
        ON market_resolution(market_id,resolved_at,resolution_id);
    CREATE TABLE IF NOT EXISTS market_terminal_payout (
        market_id TEXT NOT NULL REFERENCES market_registry(market_id),
        token_id TEXT NOT NULL UNIQUE,
        payout_rate REAL NOT NULL CHECK(payout_rate >= 0 AND payout_rate <= 1),
        resolution_id TEXT NOT NULL REFERENCES market_resolution(resolution_id),
        resolved_at TEXT NOT NULL,
        PRIMARY KEY(market_id,token_id)
    );
    CREATE TABLE IF NOT EXISTS market_lifecycle_cursor (
        worker_name TEXT PRIMARY KEY,
        event_rowid INTEGER NOT NULL DEFAULT 0 CHECK(event_rowid >= 0),
        updated_at TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_core_resolution_row
        ON canonical_event(event_type,event_id)
        WHERE event_type='MARKET_RESOLVED';

    CREATE TABLE IF NOT EXISTS maker_settlement (
        settlement_id TEXT PRIMARY KEY,
        resolution_id TEXT NOT NULL REFERENCES market_resolution(resolution_id),
        mode TEXT NOT NULL CHECK(mode IN ('shadow','live')),
        market_id TEXT NOT NULL,
        token_id TEXT NOT NULL,
        strategy_version TEXT NOT NULL,
        data_quality_version TEXT NOT NULL,
        shares REAL NOT NULL CHECK(shares > 0),
        payout_rate REAL NOT NULL CHECK(payout_rate >= 0 AND payout_rate <= 1),
        proceeds_usdc REAL NOT NULL CHECK(proceeds_usdc >= 0),
        cost_basis_released_usdc REAL NOT NULL CHECK(cost_basis_released_usdc >= 0),
        realized_pnl_delta_usdc REAL NOT NULL,
        occurred_at TEXT NOT NULL,
        created_at TEXT NOT NULL,
        UNIQUE(resolution_id,mode,token_id,strategy_version,data_quality_version)
    );
    CREATE INDEX IF NOT EXISTS idx_maker_settlement_time
        ON maker_settlement(mode,occurred_at,token_id);

    CREATE TRIGGER IF NOT EXISTS trg_market_resolution_no_update
    BEFORE UPDATE ON market_resolution BEGIN SELECT RAISE(ABORT, 'market resolutions are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_market_resolution_no_delete
    BEFORE DELETE ON market_resolution BEGIN SELECT RAISE(ABORT, 'market resolutions are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_market_terminal_no_update
    BEFORE UPDATE ON market_terminal_payout BEGIN SELECT RAISE(ABORT, 'terminal payouts are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_market_terminal_no_delete
    BEFORE DELETE ON market_terminal_payout BEGIN SELECT RAISE(ABORT, 'terminal payouts are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_settlement_no_update
    BEFORE UPDATE ON maker_settlement BEGIN SELECT RAISE(ABORT, 'maker settlements are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_settlement_no_delete
    BEFORE DELETE ON maker_settlement BEGIN SELECT RAISE(ABORT, 'maker settlements are immutable'); END;
    """,
    """
    CREATE TABLE IF NOT EXISTS maker_shadow_trade_application (
        application_id TEXT PRIMARY KEY,
        order_id TEXT NOT NULL REFERENCES maker_order(order_id),
        source_event_id TEXT NOT NULL,
        event_price REAL NOT NULL CHECK(event_price >= 0 AND event_price <= 1),
        event_size REAL NOT NULL CHECK(event_size > 0),
        quote_price REAL NOT NULL CHECK(quote_price > 0 AND quote_price < 1),
        strictly_through INTEGER NOT NULL CHECK(strictly_through IN (0,1)),
        queue_before REAL NOT NULL CHECK(queue_before >= 0),
        queue_after REAL NOT NULL CHECK(queue_after >= 0),
        fill_size REAL NOT NULL CHECK(fill_size >= 0),
        fill_id TEXT NOT NULL DEFAULT '',
        applied_at TEXT NOT NULL,
        metadata_json TEXT NOT NULL DEFAULT '{}',
        UNIQUE(order_id,source_event_id)
    );
    CREATE INDEX IF NOT EXISTS idx_shadow_trade_application_event
        ON maker_shadow_trade_application(source_event_id,order_id);
    CREATE TABLE IF NOT EXISTS maker_evidence_invalidation (
        invalidation_id TEXT PRIMARY KEY,
        mode TEXT NOT NULL CHECK(mode IN ('shadow','live')),
        strategy_version TEXT NOT NULL,
        data_quality_version TEXT NOT NULL,
        reason TEXT NOT NULL,
        invalidated_at TEXT NOT NULL,
        metadata_json TEXT NOT NULL DEFAULT '{}',
        UNIQUE(mode,strategy_version,data_quality_version,reason)
    );
    CREATE INDEX IF NOT EXISTS idx_maker_evidence_invalidation_version
        ON maker_evidence_invalidation(mode,strategy_version,data_quality_version);
    CREATE TRIGGER IF NOT EXISTS trg_shadow_trade_application_no_update
    BEFORE UPDATE ON maker_shadow_trade_application
    BEGIN SELECT RAISE(ABORT, 'shadow trade applications are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_shadow_trade_application_no_delete
    BEFORE DELETE ON maker_shadow_trade_application
    BEGIN SELECT RAISE(ABORT, 'shadow trade applications are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_evidence_invalidation_no_update
    BEFORE UPDATE ON maker_evidence_invalidation
    BEGIN SELECT RAISE(ABORT, 'maker evidence invalidations are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_evidence_invalidation_no_delete
    BEFORE DELETE ON maker_evidence_invalidation
    BEGIN SELECT RAISE(ABORT, 'maker evidence invalidations are immutable'); END;
    """,
    """
    CREATE TABLE IF NOT EXISTS external_redemption_attempt (
        attempt_id TEXT PRIMARY KEY,
        condition_id TEXT NOT NULL UNIQUE,
        owner_address TEXT NOT NULL,
        wallet_address TEXT NOT NULL,
        status TEXT NOT NULL CHECK(status IN (
            'PREPARED','SUBMITTING','SUBMISSION_UNKNOWN','SUBMITTED',
            'CONFIRMED','RECONCILED','FAILED'
        )),
        root_position_ids_json TEXT NOT NULL,
        items_json TEXT NOT NULL,
        plan_json TEXT NOT NULL,
        request_json TEXT NOT NULL,
        relayer_transaction_id TEXT NOT NULL DEFAULT '',
        transaction_hash TEXT NOT NULL DEFAULT '',
        expected_proceeds_usdc REAL NOT NULL CHECK(expected_proceeds_usdc >= 0),
        pusd_before_usdc REAL NOT NULL CHECK(pusd_before_usdc >= 0),
        usdce_before_usdc REAL NOT NULL CHECK(usdce_before_usdc >= 0),
        actual_proceeds_usdc REAL,
        created_at TEXT NOT NULL,
        submitted_at TEXT,
        confirmed_at TEXT,
        reconciled_at TEXT,
        updated_at TEXT NOT NULL,
        error TEXT NOT NULL DEFAULT ''
    );
    CREATE INDEX IF NOT EXISTS idx_external_redemption_status
        ON external_redemption_attempt(status,updated_at);
    CREATE TABLE IF NOT EXISTS external_redemption_event (
        event_id TEXT PRIMARY KEY,
        attempt_id TEXT NOT NULL REFERENCES external_redemption_attempt(attempt_id),
        from_status TEXT NOT NULL,
        to_status TEXT NOT NULL,
        occurred_at TEXT NOT NULL,
        details_json TEXT NOT NULL DEFAULT '{}'
    );
    CREATE INDEX IF NOT EXISTS idx_external_redemption_event_attempt
        ON external_redemption_event(attempt_id,occurred_at,event_id);
    CREATE TRIGGER IF NOT EXISTS trg_external_redemption_attempt_no_delete
    BEFORE DELETE ON external_redemption_attempt
    BEGIN SELECT RAISE(ABORT, 'redemption attempts cannot be deleted'); END;
    CREATE TRIGGER IF NOT EXISTS trg_external_redemption_attempt_status
    BEFORE UPDATE OF status ON external_redemption_attempt
    WHEN NOT (
        NEW.status = OLD.status
        OR (OLD.status='PREPARED' AND NEW.status='SUBMITTING')
        OR (OLD.status='SUBMITTING' AND NEW.status IN ('SUBMISSION_UNKNOWN','SUBMITTED'))
        OR (OLD.status='SUBMISSION_UNKNOWN' AND NEW.status IN ('SUBMITTED','FAILED'))
        OR (OLD.status='SUBMITTED' AND NEW.status IN ('CONFIRMED','FAILED'))
        OR (OLD.status='CONFIRMED' AND NEW.status='RECONCILED')
    )
    BEGIN SELECT RAISE(ABORT, 'invalid redemption attempt transition'); END;
    CREATE TRIGGER IF NOT EXISTS trg_external_redemption_event_no_update
    BEFORE UPDATE ON external_redemption_event
    BEGIN SELECT RAISE(ABORT, 'redemption events are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_external_redemption_event_no_delete
    BEFORE DELETE ON external_redemption_event
    BEGIN SELECT RAISE(ABORT, 'redemption events are immutable'); END;
    """,
    """
    CREATE TABLE IF NOT EXISTS account_maintenance_attempt (
        attempt_id TEXT PRIMARY KEY,
        operation TEXT NOT NULL UNIQUE,
        owner_address TEXT NOT NULL,
        wallet_address TEXT NOT NULL,
        status TEXT NOT NULL CHECK(status IN (
            'PREPARED','SUBMITTING','SUBMISSION_UNKNOWN','SUBMITTED',
            'CONFIRMED','RECONCILED','FAILED'
        )),
        request_json TEXT NOT NULL,
        relayer_transaction_id TEXT NOT NULL DEFAULT '',
        transaction_hash TEXT NOT NULL DEFAULT '',
        amount_units INTEGER NOT NULL CHECK(amount_units > 0),
        pusd_before_usdc REAL NOT NULL CHECK(pusd_before_usdc >= 0),
        usdce_before_usdc REAL NOT NULL CHECK(usdce_before_usdc >= 0),
        pusd_after_usdc REAL,
        usdce_after_usdc REAL,
        created_at TEXT NOT NULL,
        submitted_at TEXT,
        confirmed_at TEXT,
        reconciled_at TEXT,
        updated_at TEXT NOT NULL,
        error TEXT NOT NULL DEFAULT ''
    );
    CREATE TABLE IF NOT EXISTS account_maintenance_event (
        event_id TEXT PRIMARY KEY,
        attempt_id TEXT NOT NULL REFERENCES account_maintenance_attempt(attempt_id),
        from_status TEXT NOT NULL,
        to_status TEXT NOT NULL,
        occurred_at TEXT NOT NULL,
        details_json TEXT NOT NULL DEFAULT '{}'
    );
    CREATE INDEX IF NOT EXISTS idx_account_maintenance_event_attempt
        ON account_maintenance_event(attempt_id,occurred_at,event_id);
    CREATE TRIGGER IF NOT EXISTS trg_account_maintenance_attempt_no_delete
    BEFORE DELETE ON account_maintenance_attempt
    BEGIN SELECT RAISE(ABORT, 'account maintenance attempts cannot be deleted'); END;
    CREATE TRIGGER IF NOT EXISTS trg_account_maintenance_attempt_status
    BEFORE UPDATE OF status ON account_maintenance_attempt
    WHEN NOT (
        NEW.status = OLD.status
        OR (OLD.status='PREPARED' AND NEW.status='SUBMITTING')
        OR (OLD.status='SUBMITTING' AND NEW.status IN ('SUBMISSION_UNKNOWN','SUBMITTED'))
        OR (OLD.status='SUBMISSION_UNKNOWN' AND NEW.status IN ('SUBMITTED','FAILED'))
        OR (OLD.status='SUBMITTED' AND NEW.status IN ('CONFIRMED','FAILED'))
        OR (OLD.status='CONFIRMED' AND NEW.status='RECONCILED')
    )
    BEGIN SELECT RAISE(ABORT, 'invalid account maintenance transition'); END;
    CREATE TRIGGER IF NOT EXISTS trg_account_maintenance_event_no_update
    BEFORE UPDATE ON account_maintenance_event
    BEGIN SELECT RAISE(ABORT, 'account maintenance events are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_account_maintenance_event_no_delete
    BEFORE DELETE ON account_maintenance_event
    BEGIN SELECT RAISE(ABORT, 'account maintenance events are immutable'); END;
    """,
    """
    CREATE TABLE IF NOT EXISTS maker_fill_markout (
        markout_id TEXT PRIMARY KEY,
        fill_id TEXT NOT NULL REFERENCES maker_fill(fill_id),
        token_id TEXT NOT NULL,
        side TEXT NOT NULL CHECK(side IN ('BUY','SELL')),
        horizon_seconds INTEGER NOT NULL CHECK(horizon_seconds IN (1,10,60,300)),
        fill_price REAL NOT NULL CHECK(fill_price >= 0 AND fill_price <= 1),
        reference_mid REAL CHECK(reference_mid >= 0 AND reference_mid <= 1),
        signed_markout REAL,
        observed_at TEXT NOT NULL,
        feed_complete INTEGER NOT NULL CHECK(feed_complete IN (0,1)),
        censored_reason TEXT NOT NULL DEFAULT '',
        mode TEXT NOT NULL CHECK(mode IN ('shadow','live')),
        strategy_version TEXT NOT NULL,
        data_quality_version TEXT NOT NULL,
        projector_version TEXT NOT NULL,
        metadata_json TEXT NOT NULL DEFAULT '{}',
        UNIQUE(fill_id,horizon_seconds,projector_version)
    );
    CREATE INDEX IF NOT EXISTS idx_maker_fill_markout_evidence
        ON maker_fill_markout(
            mode,strategy_version,data_quality_version,token_id,horizon_seconds,observed_at
        );
    CREATE TABLE IF NOT EXISTS maker_reward_receipt (
        receipt_id TEXT PRIMARY KEY,
        external_reward_id TEXT NOT NULL UNIQUE,
        mode TEXT NOT NULL CHECK(mode='live'),
        market_id TEXT NOT NULL,
        event_id TEXT NOT NULL DEFAULT '',
        reward_period TEXT NOT NULL,
        amount_usdc REAL NOT NULL CHECK(amount_usdc > 0),
        received_at TEXT NOT NULL,
        source TEXT NOT NULL,
        account_snapshot_id TEXT NOT NULL DEFAULT '',
        tx_hash TEXT NOT NULL DEFAULT '',
        strategy_version TEXT NOT NULL,
        data_quality_version TEXT NOT NULL,
        metadata_json TEXT NOT NULL DEFAULT '{}'
    );
    CREATE INDEX IF NOT EXISTS idx_maker_reward_receipt_evidence
        ON maker_reward_receipt(
            strategy_version,data_quality_version,reward_period,market_id
        );
    CREATE TRIGGER IF NOT EXISTS trg_maker_fill_markout_no_update
    BEFORE UPDATE ON maker_fill_markout
    BEGIN SELECT RAISE(ABORT, 'maker fill markouts are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_fill_markout_no_delete
    BEFORE DELETE ON maker_fill_markout
    BEGIN SELECT RAISE(ABORT, 'maker fill markouts are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_reward_receipt_no_update
    BEFORE UPDATE ON maker_reward_receipt
    BEGIN SELECT RAISE(ABORT, 'maker reward receipts are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_reward_receipt_no_delete
    BEFORE DELETE ON maker_reward_receipt
    BEGIN SELECT RAISE(ABORT, 'maker reward receipts are immutable'); END;
    """,
    """
    CREATE TABLE IF NOT EXISTS maker_quote_intent (
        revision_id TEXT PRIMARY KEY,
        intent_id TEXT NOT NULL,
        mode TEXT NOT NULL CHECK(mode IN ('shadow','live')),
        strategy_version TEXT NOT NULL,
        evidence_version TEXT NOT NULL,
        market_id TEXT NOT NULL,
        event_id TEXT NOT NULL,
        token_id TEXT NOT NULL,
        complement_token_id TEXT NOT NULL,
        side TEXT NOT NULL CHECK(side IN ('BUY','SELL')),
        purpose TEXT NOT NULL CHECK(purpose IN (
            'ENTRY','RESEARCH_ENTRY','RISK_REDUCING_BUY','EXIT'
        )),
        minimum_price REAL NOT NULL CHECK(minimum_price > 0 AND minimum_price < 1),
        maximum_price REAL NOT NULL CHECK(maximum_price > 0 AND maximum_price < 1),
        tick_size REAL NOT NULL CHECK(tick_size > 0 AND tick_size < 1),
        minimum_remaining_size REAL NOT NULL CHECK(minimum_remaining_size >= 0),
        target_remaining_size REAL NOT NULL CHECK(target_remaining_size > 0),
        maximum_remaining_size REAL NOT NULL CHECK(maximum_remaining_size > 0),
        expected_net_ev_lcb_usdc REAL NOT NULL,
        market_phase TEXT NOT NULL,
        watermark_identity TEXT NOT NULL,
        issued_at TEXT NOT NULL,
        valid_until TEXT NOT NULL,
        payload_json TEXT NOT NULL DEFAULT '{}',
        CHECK(minimum_price <= maximum_price),
        CHECK(minimum_remaining_size <= target_remaining_size),
        CHECK(target_remaining_size <= maximum_remaining_size),
        CHECK(valid_until > issued_at),
        UNIQUE(intent_id,revision_id)
    );
    CREATE INDEX IF NOT EXISTS idx_maker_quote_intent_lane
        ON maker_quote_intent(
            mode,strategy_version,evidence_version,intent_id,issued_at
        );
    CREATE INDEX IF NOT EXISTS idx_maker_quote_intent_token_validity
        ON maker_quote_intent(mode,token_id,side,valid_until);

    CREATE TABLE IF NOT EXISTS maker_order_decision (
        decision_id TEXT PRIMARY KEY,
        intent_revision_id TEXT REFERENCES maker_quote_intent(revision_id),
        order_id TEXT REFERENCES maker_order(order_id),
        mode TEXT NOT NULL CHECK(mode IN ('shadow','live')),
        strategy_version TEXT NOT NULL,
        evidence_version TEXT NOT NULL,
        action TEXT NOT NULL CHECK(action IN (
            'keep','freeze','add','cancel','cancel_then_replace','reconcile_unknown'
        )),
        reason TEXT NOT NULL,
        state_hash TEXT NOT NULL,
        price_within_intent INTEGER CHECK(price_within_intent IN (0,1)),
        size_within_intent INTEGER CHECK(size_within_intent IN (0,1)),
        keep_value_lcb REAL,
        replacement_value_lcb REAL,
        replacement_advantage_lcb REAL,
        observed_at TEXT NOT NULL,
        state_json TEXT NOT NULL,
        details_json TEXT NOT NULL DEFAULT '{}'
    );
    CREATE INDEX IF NOT EXISTS idx_maker_order_decision_intent_time
        ON maker_order_decision(intent_revision_id,observed_at,decision_id);
    CREATE INDEX IF NOT EXISTS idx_maker_order_decision_order_time
        ON maker_order_decision(order_id,observed_at,decision_id);
    CREATE INDEX IF NOT EXISTS idx_maker_order_decision_evidence
        ON maker_order_decision(
            mode,strategy_version,evidence_version,observed_at,action
        );

    CREATE TABLE IF NOT EXISTS maker_execution_command (
        command_id TEXT PRIMARY KEY,
        decision_id TEXT NOT NULL REFERENCES maker_order_decision(decision_id),
        order_id TEXT REFERENCES maker_order(order_id),
        command_type TEXT NOT NULL CHECK(command_type IN (
            'SUBMIT','CANCEL','CANCEL_ALL','RECONCILE'
        )),
        idempotency_key TEXT NOT NULL UNIQUE,
        status TEXT NOT NULL CHECK(status IN (
            'PENDING','DISPATCHING','ACKED','UNKNOWN','FAILED'
        )),
        attempt_count INTEGER NOT NULL DEFAULT 0 CHECK(attempt_count >= 0),
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        last_error TEXT NOT NULL DEFAULT '',
        payload_json TEXT NOT NULL DEFAULT '{}',
        response_json TEXT NOT NULL DEFAULT '{}'
    );
    CREATE INDEX IF NOT EXISTS idx_maker_execution_command_unresolved
        ON maker_execution_command(status,created_at,command_id);
    CREATE INDEX IF NOT EXISTS idx_maker_execution_command_decision
        ON maker_execution_command(decision_id,created_at,command_id);

    CREATE TRIGGER IF NOT EXISTS trg_maker_quote_intent_no_update
    BEFORE UPDATE ON maker_quote_intent
    BEGIN SELECT RAISE(ABORT, 'maker quote intents are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_quote_intent_no_delete
    BEFORE DELETE ON maker_quote_intent
    BEGIN SELECT RAISE(ABORT, 'maker quote intents are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_order_decision_no_update
    BEFORE UPDATE ON maker_order_decision
    BEGIN SELECT RAISE(ABORT, 'maker order decisions are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_order_decision_no_delete
    BEFORE DELETE ON maker_order_decision
    BEGIN SELECT RAISE(ABORT, 'maker order decisions are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_execution_command_no_delete
    BEFORE DELETE ON maker_execution_command
    BEGIN SELECT RAISE(ABORT, 'maker execution commands cannot be deleted'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_execution_command_identity_immutable
    BEFORE UPDATE OF
        command_id,decision_id,order_id,command_type,idempotency_key,created_at,payload_json
    ON maker_execution_command
    BEGIN SELECT RAISE(ABORT, 'maker execution command identity is immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_execution_command_terminal_immutable
    BEFORE UPDATE ON maker_execution_command
    WHEN OLD.status IN ('ACKED','FAILED')
    BEGIN SELECT RAISE(ABORT, 'terminal maker execution commands are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_execution_command_attempt_sequence
    BEFORE UPDATE OF attempt_count ON maker_execution_command
    WHEN NOT (
        NEW.attempt_count = OLD.attempt_count
        OR (
            OLD.status IN ('PENDING','UNKNOWN')
            AND NEW.status='DISPATCHING'
            AND NEW.attempt_count = OLD.attempt_count + 1
        )
    )
    BEGIN SELECT RAISE(ABORT, 'invalid maker execution attempt sequence'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_execution_command_status
    BEFORE UPDATE OF status ON maker_execution_command
    WHEN NOT (
        NEW.status = OLD.status
        OR (OLD.status='PENDING' AND NEW.status IN ('DISPATCHING','FAILED'))
        OR (OLD.status='DISPATCHING' AND NEW.status IN ('ACKED','UNKNOWN','FAILED'))
        OR (OLD.status='UNKNOWN' AND NEW.status IN ('DISPATCHING','ACKED','FAILED'))
    )
    BEGIN SELECT RAISE(ABORT, 'invalid maker execution command transition'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_execution_command_failure_reason
    BEFORE UPDATE ON maker_execution_command
    WHEN NEW.status IN ('UNKNOWN','FAILED') AND length(trim(NEW.last_error))=0
    BEGIN SELECT RAISE(ABORT, 'unknown or failed maker command requires a reason'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_execution_command_time_monotonic
    BEFORE UPDATE ON maker_execution_command
    WHEN NEW.updated_at < OLD.updated_at
    BEGIN SELECT RAISE(ABORT, 'maker execution command time cannot move backwards'); END;
    """,
    """
    CREATE TABLE IF NOT EXISTS maker_live_arm_reservation (
        reservation_id TEXT PRIMARY KEY,
        arm_id TEXT NOT NULL REFERENCES live_arm(arm_id),
        order_id TEXT NOT NULL UNIQUE REFERENCES maker_order(order_id),
        amount_usdc REAL NOT NULL CHECK(amount_usdc > 0),
        status TEXT NOT NULL CHECK(status IN ('RESERVED','CONSUMED','RELEASED')),
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        reason TEXT NOT NULL DEFAULT ''
    );
    CREATE INDEX IF NOT EXISTS idx_maker_live_arm_reservation_status
        ON maker_live_arm_reservation(status,arm_id,created_at);
    CREATE TRIGGER IF NOT EXISTS trg_maker_live_arm_reservation_identity
    BEFORE UPDATE OF reservation_id,arm_id,order_id,amount_usdc,created_at
    ON maker_live_arm_reservation
    BEGIN SELECT RAISE(ABORT, 'live arm reservation identity is immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_live_arm_reservation_status
    BEFORE UPDATE OF status ON maker_live_arm_reservation
    WHEN NOT (
        NEW.status=OLD.status
        OR (OLD.status='RESERVED' AND NEW.status IN ('CONSUMED','RELEASED'))
    )
    BEGIN SELECT RAISE(ABORT, 'invalid live arm reservation transition'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_live_arm_reservation_terminal
    BEFORE UPDATE ON maker_live_arm_reservation
    WHEN OLD.status IN ('CONSUMED','RELEASED')
    BEGIN SELECT RAISE(ABORT, 'terminal live arm reservation is immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_live_arm_reservation_no_delete
    BEFORE DELETE ON maker_live_arm_reservation
    BEGIN SELECT RAISE(ABORT, 'live arm reservations cannot be deleted'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_submit_command_requires_order
    BEFORE INSERT ON maker_execution_command
    WHEN NEW.command_type='SUBMIT' AND NEW.order_id IS NULL
    BEGIN SELECT RAISE(ABORT, 'SUBMIT command requires a prepared order'); END;
    """,
    """
    CREATE TABLE IF NOT EXISTS maker_markout_model_artifact (
        artifact_id TEXT PRIMARY KEY,
        source_mode TEXT NOT NULL CHECK(source_mode='shadow'),
        strategy_version TEXT NOT NULL,
        data_quality_version TEXT NOT NULL,
        trained_from TEXT NOT NULL,
        trained_through TEXT NOT NULL,
        sample_count INTEGER NOT NULL CHECK(sample_count > 0),
        sample_ids_json TEXT NOT NULL,
        sample_payload_json TEXT NOT NULL,
        content_sha256 TEXT NOT NULL CHECK(length(content_sha256)=64),
        model_schema TEXT NOT NULL,
        created_at TEXT NOT NULL,
        metadata_json TEXT NOT NULL DEFAULT '{}',
        CHECK(trained_through >= trained_from)
    );
    CREATE INDEX IF NOT EXISTS idx_maker_markout_model_source
        ON maker_markout_model_artifact(
            source_mode,strategy_version,data_quality_version,trained_through
        );
    CREATE TRIGGER IF NOT EXISTS trg_maker_markout_model_artifact_no_update
    BEFORE UPDATE ON maker_markout_model_artifact
    BEGIN SELECT RAISE(ABORT, 'maker markout model artifacts are immutable'); END;
    CREATE TRIGGER IF NOT EXISTS trg_maker_markout_model_artifact_no_delete
    BEFORE DELETE ON maker_markout_model_artifact
    BEGIN SELECT RAISE(ABORT, 'maker markout model artifacts are immutable'); END;
    """,
)


class TradingCoreDB:
    """Owns schema creation and short SQLite transactions.

    The object intentionally creates a fresh connection for each transaction;
    this avoids sharing a connection between ingestion and execution workers.
    """

    def __init__(self, path: str | Path):
        self.path = Path(path)

    def connect(self) -> sqlite3.Connection:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        if str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower() != "wal":
            conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA busy_timeout=30000")
        return conn

    def connect_read_only(self) -> sqlite3.Connection:
        """Open a coordinated live read, never an immutable/nolock snapshot."""

        conn = sqlite3.connect(
            f"file:{self.path.resolve().as_posix()}?mode=ro",
            uri=True,
            timeout=30.0,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA query_only=ON")
        conn.execute("PRAGMA busy_timeout=30000")
        return conn

    @contextmanager
    def transaction(self, *, immediate: bool = True) -> Iterator[sqlite3.Connection]:
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE" if immediate else "BEGIN")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def migrate(self) -> None:
        with self.transaction() as conn:
            for index, sql in enumerate(MIGRATIONS, start=1):
                try:
                    applied = conn.execute(
                        "SELECT 1 FROM core_schema_version WHERE version=?", (index,),
                    ).fetchone()
                except sqlite3.OperationalError:
                    applied = None
                if applied is not None:
                    continue
                if "maker metric evidence versioning" in sql:
                    columns = {
                        str(row[1]) for row in conn.execute(
                            "PRAGMA table_info(maker_metric_snapshot)",
                        )
                    }
                    if "strategy_version" not in columns:
                        conn.execute(
                            """ALTER TABLE maker_metric_snapshot ADD COLUMN
                               strategy_version TEXT NOT NULL DEFAULT 'legacy-unversioned'"""
                        )
                    if "data_quality_version" not in columns:
                        conn.execute(
                            """ALTER TABLE maker_metric_snapshot ADD COLUMN
                               data_quality_version TEXT NOT NULL DEFAULT 'legacy-unversioned'"""
                        )
                    conn.execute(
                        """CREATE INDEX IF NOT EXISTS idx_maker_metric_strategy_time
                           ON maker_metric_snapshot(
                               mode,strategy_version,data_quality_version,observed_at
                           )"""
                    )
                elif "maker strategy evidence lineage" in sql:
                    order_columns = {
                        str(row[1]) for row in conn.execute("PRAGMA table_info(maker_order)")
                    }
                    if "data_quality_version" not in order_columns:
                        conn.execute(
                            """ALTER TABLE maker_order ADD COLUMN data_quality_version
                               TEXT NOT NULL DEFAULT 'legacy-unversioned'"""
                        )
                    fill_columns = {
                        str(row[1]) for row in conn.execute("PRAGMA table_info(maker_fill)")
                    }
                    if "strategy_version" not in fill_columns:
                        conn.execute(
                            """ALTER TABLE maker_fill ADD COLUMN strategy_version
                               TEXT NOT NULL DEFAULT 'legacy-unversioned'"""
                        )
                    if "data_quality_version" not in fill_columns:
                        conn.execute(
                            """ALTER TABLE maker_fill ADD COLUMN data_quality_version
                               TEXT NOT NULL DEFAULT 'legacy-unversioned'"""
                        )
                    conn.executescript(
                        """
                        CREATE INDEX IF NOT EXISTS idx_maker_fill_strategy_time
                            ON maker_fill(
                                mode,strategy_version,data_quality_version,occurred_at,token_id
                            );
                        CREATE TABLE IF NOT EXISTS maker_inventory_versioned (
                            mode TEXT NOT NULL CHECK(mode IN ('shadow','live')),
                            strategy_version TEXT NOT NULL,
                            data_quality_version TEXT NOT NULL,
                            token_id TEXT NOT NULL,
                            shares REAL NOT NULL DEFAULT 0,
                            cost_basis_usdc REAL NOT NULL DEFAULT 0,
                            realized_pnl_usdc REAL NOT NULL DEFAULT 0,
                            fee_usdc REAL NOT NULL DEFAULT 0,
                            rebate_usdc REAL NOT NULL DEFAULT 0,
                            updated_at TEXT NOT NULL,
                            PRIMARY KEY(mode,strategy_version,data_quality_version,token_id)
                        );
                        CREATE INDEX IF NOT EXISTS idx_maker_inventory_versioned_token
                            ON maker_inventory_versioned(mode,token_id,strategy_version,data_quality_version);
                        CREATE TABLE IF NOT EXISTS maker_evidence_observation (
                            observation_id TEXT PRIMARY KEY,
                            mode TEXT NOT NULL CHECK(mode IN ('shadow','live')),
                            strategy_version TEXT NOT NULL,
                            data_quality_version TEXT NOT NULL,
                            observed_at TEXT NOT NULL,
                            state TEXT NOT NULL,
                            complete INTEGER NOT NULL CHECK(complete IN (0,1)),
                            payload_json TEXT NOT NULL DEFAULT '{}'
                        );
                        CREATE INDEX IF NOT EXISTS idx_maker_evidence_observation_time
                            ON maker_evidence_observation(
                                mode,strategy_version,data_quality_version,observed_at,complete
                            );
                        """
                    )
                else:
                    conn.executescript(sql)
                conn.execute(
                    "INSERT OR IGNORE INTO core_schema_version(version, applied_at) VALUES(?, datetime('now'))",
                    (index,),
                )

    def quick_check(self) -> str:
        conn = self.connect_read_only()
        try:
            return str(conn.execute("PRAGMA quick_check").fetchone()[0])
        finally:
            conn.close()

    def backup_to(self, destination: str | Path) -> Path:
        """Create and validate an atomic compact snapshot of a live database.

        Incremental ``sqlite3_backup`` restarts whenever another process writes
        to the source.  A continuously ingested market database can therefore
        starve forever.  ``VACUUM INTO`` holds one WAL read snapshot instead,
        so writers continue and the copy has bounded forward progress.
        """

        target = Path(destination)
        if target.exists():
            raise FileExistsError(target)
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_name(f".{target.name}.partial-{os.getpid()}")
        if temporary.exists():
            temporary.unlink()
        source = sqlite3.connect(
            f"file:{self.path.resolve().as_posix()}?mode=rw",
            uri=True,
            timeout=30.0,
            isolation_level=None,
        )
        source.execute("PRAGMA busy_timeout=30000")
        backup: sqlite3.Connection | None = None
        try:
            source.execute("VACUUM INTO ?", (str(temporary.resolve()),))
            source.close()
            backup = sqlite3.connect(temporary, timeout=30.0)
            result = str(backup.execute("PRAGMA quick_check").fetchone()[0])
            if result != "ok":
                raise RuntimeError(f"backup quick_check failed: {result}")
            backup.close()
        except Exception:
            if backup is not None:
                backup.close()
            source.close()
            temporary.unlink(missing_ok=True)
            for suffix in ("-journal", "-wal", "-shm"):
                Path(str(temporary) + suffix).unlink(missing_ok=True)
            raise
        if os.name != "nt":
            descriptor = os.open(temporary, os.O_RDONLY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
        os.chmod(temporary, 0o600)
        os.replace(temporary, target)
        return target
