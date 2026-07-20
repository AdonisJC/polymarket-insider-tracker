"""Operations CLI for schema, evidence import, audit, and live-arm control."""

from __future__ import annotations

import argparse
import asyncio
from datetime import timedelta
import json
import os
from pathlib import Path
import sys

from .audit import SystemAuditor, report_dict
from .config import CoreConfig
from .contracts import ExecutionMode, iso_utc, parse_utc, stable_id, utc_now
from .database import TradingCoreDB


LIVE_CONFIRMATION = "ARM_TINY_LIVE_WITH_REAL_MONEY"


def _database(path: str | None) -> TradingCoreDB:
    config = CoreConfig.from_env()
    db = TradingCoreDB(path or config.core_db_path)
    db.migrate()
    # Install the append-only guards owned by these domain services.  The
    # objects do not fetch data or post entries during construction.
    from .accounting import AccountingLedger
    from .event_store import EventStore

    EventStore(db, migrate=False)
    AccountingLedger(db, migrate=False)
    return db


def command_init(args: argparse.Namespace) -> int:
    db = _database(args.db)
    print(json.dumps({"database": str(db.path), "quick_check": db.quick_check()}, indent=2))
    return 0


def command_import_cache(args: argparse.Namespace) -> int:
    from .event_store import EventStore
    from .legacy_import import LegacyCacheImporter

    db = _database(args.db)
    result = LegacyCacheImporter(EventStore(db)).import_cache(args.cache)
    print(json.dumps({"database": str(db.path), "imported": result}, indent=2))
    return 0


def command_audit(args: argparse.Namespace) -> int:
    report = SystemAuditor(_database(args.db)).run(freshness_seconds=args.freshness_seconds)
    print(json.dumps(report_dict(report), indent=2, ensure_ascii=False, default=str))
    return 0 if report.passed else 2


def command_arm(args: argparse.Namespace) -> int:
    config = CoreConfig.from_env()
    if args.confirm != LIVE_CONFIRMATION:
        raise SystemExit(f"refusing live arm: --confirm must equal {LIVE_CONFIRMATION}")
    if args.ttl_seconds <= 0 or args.ttl_seconds > config.live_arm_max_ttl_seconds:
        raise SystemExit(f"ttl must be within 1..{config.live_arm_max_ttl_seconds} seconds")
    if args.max_order <= 0 or args.max_total < args.max_order:
        raise SystemExit("max_total must be >= positive max_order")
    if not args.operator or not args.reason:
        raise SystemExit("operator and reason are required")
    db = _database(args.db)
    audit = SystemAuditor(db).run()
    if not audit.live_eligible:
        raise SystemExit(f"refusing live arm: system audit failed {audit.failures}")
    now = utc_now()
    expires_at = now + timedelta(seconds=args.ttl_seconds)
    arm_id = stable_id(
        "arm",
        {
            "issued_at": iso_utc(now),
            "operator": args.operator,
            "max_total": args.max_total,
            "max_order": args.max_order,
        },
    )
    with db.transaction() as conn:
        conn.execute("UPDATE live_arm SET revoked_at=? WHERE revoked_at IS NULL", (iso_utc(now),))
        conn.execute(
            """
            INSERT INTO live_arm(
                arm_id,issued_at,expires_at,max_total_usdc,max_order_usdc,
                consumed_usdc,revoked_at,operator_hash,reason
            ) VALUES(?,?,?,?,?,0,NULL,?,?)
            """,
            (
                arm_id,
                iso_utc(now),
                iso_utc(expires_at),
                args.max_total,
                args.max_order,
                stable_id("operator", {"name": args.operator}),
                args.reason,
            ),
        )
    print(json.dumps({"arm_id": arm_id, "expires_at": iso_utc(expires_at)}, indent=2))
    return 0


def command_revoke(args: argparse.Namespace) -> int:
    db = _database(args.db)
    now = iso_utc(utc_now())
    with db.transaction() as conn:
        count = conn.execute(
            "UPDATE live_arm SET revoked_at=? WHERE revoked_at IS NULL",
            (now,),
        ).rowcount
    print(json.dumps({"revoked": count, "at": now}, indent=2))
    return 0


def command_admit(args: argparse.Namespace) -> int:
    from .evaluation import EvaluationStore

    db = _database(args.db)
    passed, report = EvaluationStore(db).run_admission(
        model_version=args.model_version,
        feature_version=args.feature_version,
        initial_equity=args.initial_equity,
        iterations=args.iterations,
        validity_days=args.validity_days,
    )
    print(json.dumps({"passed": passed, "report": report}, indent=2, ensure_ascii=False, default=str))
    return 0 if passed else 2


def command_stream(args: argparse.Namespace) -> int:
    from .clob_stream import CLOBMarketStream
    from .event_store import EventStore

    tokens = list(args.token or ())
    token_file = args.token_file or os.getenv("POLYMARKET_CORE_TOKEN_FILE", "")
    if token_file and (tokens or args.stop_after_messages is not None):
        tokens.extend(
            line.strip()
            for line in Path(token_file).read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.lstrip().startswith("#")
        )
    stream = CLOBMarketStream(
        EventStore(_database(args.db), migrate=False),
        shard_size=args.shard_size,
        heartbeat_timeout_seconds=args.heartbeat_timeout,
        data_staleness_timeout_seconds=args.data_staleness_timeout,
        watchdog_notify_seconds=args.watchdog_notify,
    )
    if token_file and not tokens and args.stop_after_messages is None:
        received = asyncio.run(stream.run_following_file(token_file))
        assets = len(stream._read_token_file(Path(token_file)))
    else:
        received = asyncio.run(stream.run(tokens, stop_after_messages=args.stop_after_messages))
        assets = len(set(tokens))
    print(json.dumps({"messages": received, "assets": assets}, indent=2))
    return 0


def command_resolve_break(args: argparse.Namespace) -> int:
    from .reconciliation import ReconciliationResolutionService

    resolution_id = ReconciliationResolutionService(_database(args.db)).resolve(
        break_id=args.break_id,
        evidence_snapshot_id=args.snapshot_id,
        explanation=args.explanation,
    )
    print(json.dumps({"resolution_id": resolution_id}, indent=2))
    return 0


def command_import_external_positions(args: argparse.Namespace) -> int:
    from .accounting import (
        AccountingLedger,
        CASH_ACCOUNT,
        EXTERNAL_CAPITAL_ACCOUNT,
        POSITION_COST_PREFIX,
    )
    from .contracts import ExecutionMode, LedgerLine
    from .event_store import EventStore

    db = _database(args.db)
    ledger = AccountingLedger(db, migrate=False)
    conn = db.connect()
    try:
        positions = conn.execute(
            """SELECT root_position_id, token_id, cost_basis_usdc, shares
               FROM root_position
               WHERE strategy_version='external_unlinked'
               AND cost_basis_usdc > 0"""
        ).fetchall()
        snapshot = conn.execute(
            "SELECT cash_usdc, observed_at FROM account_snapshot ORDER BY observed_at DESC LIMIT 1"
        ).fetchone()
    finally:
        conn.close()

    if not positions and not snapshot:
        print(json.dumps({"imported": 0, "reason": "no external positions or snapshots found"}, indent=2))
        return 0

    imported = 0
    occurred_at = utc_now()
    mode = ExecutionMode.LIVE

    for pos in positions:
        cost = float(pos["cost_basis_usdc"])
        token_id = str(pos["token_id"])
        position_account = POSITION_COST_PREFIX + token_id
        external_ref = f"external_import:{pos['root_position_id']}"
        lines = [
            LedgerLine(position_account, token_id, debit=cost, valuation_usdc=cost, memo="external position import"),
            LedgerLine(EXTERNAL_CAPITAL_ACCOUNT, "USDC", credit=cost, valuation_usdc=cost, memo="external capital adoption"),
        ]
        ledger.post_batch(
            external_ref=external_ref,
            event_type="EXTERNAL_POSITION_IMPORT",
            occurred_at=occurred_at,
            mode=mode,
            lines=lines,
            root_position_id=str(pos["root_position_id"]),
        )
        imported += 1

    if snapshot and float(snapshot["cash_usdc"]) > 0:
        cash = float(snapshot["cash_usdc"])
        external_ref = "external_import:cash_balance"
        lines = [
            LedgerLine(CASH_ACCOUNT, "USDC", debit=cash, valuation_usdc=cash, memo="external cash adoption"),
            LedgerLine(EXTERNAL_CAPITAL_ACCOUNT, "USDC", credit=cash, valuation_usdc=cash, memo="external capital adoption"),
        ]
        ledger.post_batch(
            external_ref=external_ref,
            event_type="EXTERNAL_CASH_IMPORT",
            occurred_at=occurred_at,
            mode=mode,
            lines=lines,
        )
        imported += 1

    print(json.dumps({"imported": imported, "positions": len(positions)}, indent=2))
    return 0


def command_sync_account(args: argparse.Namespace) -> int:
    from .account_sync import OfficialAccountSync
    from .accounting import AccountingLedger
    from .event_store import EventStore
    from .polymarket_api import PolymarketDataAPI

    db = _database(args.db)
    address = args.address or os.getenv("POLYMARKET_FUNDER_ADDRESS") or os.getenv("POLYMARKET_WALLET_ADDRESS")
    if not address:
        raise SystemExit("--address or POLYMARKET_FUNDER_ADDRESS is required")
    report = OfficialAccountSync(
        PolymarketDataAPI(),
        EventStore(db, migrate=False),
        AccountingLedger(db, migrate=False),
    ).run(address)
    print(json.dumps(report, indent=2, ensure_ascii=False, default=str))
    return 0


def command_sync_onchain_cache(args: argparse.Namespace) -> int:
    from .onchain_bridge import OnchainCacheBridge

    cache_path = args.cache or os.getenv("POLYMARKET_CACHE_DB", "data/cache/polymarket_cache.sqlite")
    result = OnchainCacheBridge(_database(args.db), cache_path).run(
        limit=args.limit,
        bootstrap_seconds=args.bootstrap_seconds,
        minimum_notional_usdc=args.minimum_notional_usdc,
    )
    print(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    return 0 if result["confirmed_cache_complete"] else 2


def command_sync_collateral(args: argparse.Namespace) -> int:
    from web3 import Web3
    from .collateral_sync import PolygonCollateralTransferSync
    from .event_store import EventStore

    rpc = args.rpc or os.getenv("POLYGON_RPC_URL", "")
    if not rpc:
        raise SystemExit("--rpc or POLYGON_RPC_URL is required")
    web3 = Web3(Web3.HTTPProvider(rpc, request_kwargs={"timeout": 30}))
    if not web3.is_connected():
        raise SystemExit("Polygon RPC is not reachable")
    address = args.address or os.getenv("POLYMARKET_FUNDER_ADDRESS") or os.getenv("POLYMARKET_WALLET_ADDRESS")
    if not address:
        raise SystemExit("--address or POLYMARKET_FUNDER_ADDRESS is required")
    start_block = args.start_block
    if start_block is None:
        value = os.getenv("POLYMARKET_CORE_ACCOUNT_START_BLOCK", "")
        if not value:
            raise SystemExit("--start-block or POLYMARKET_CORE_ACCOUNT_START_BLOCK is required")
        start_block = int(value)
    result = PolygonCollateralTransferSync(
        web3,
        EventStore(_database(args.db), migrate=False),
        chunk_size=args.chunk_size,
    ).run(
        address,
        start_block=start_block,
        end_block=args.end_block,
        lifetime_start_confirmed=args.lifetime_start_confirmed,
    )
    print(json.dumps(result, indent=2))
    return 0


def command_rebuild_history(args: argparse.Namespace) -> int:
    from .history_rebuild import AccountHistoryRebuilder

    result = AccountHistoryRebuilder(_database(args.db)).run()
    print(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    return 0 if result["cashflow_complete"] else 2


def command_shadow_once(args: argparse.Namespace) -> int:
    from .shadow_worker import ShadowDecisionWorker

    config = CoreConfig.from_env()
    if config.mode is ExecutionMode.LIVE:
        raise SystemExit("shadow-once refuses live mode")
    token_file = Path(os.getenv("POLYMARKET_CORE_TOKEN_FILE", "data/runtime/active-token-ids.txt"))
    allowed_tokens = (
        {
            line.strip()
            for line in token_file.read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.lstrip().startswith("#")
        }
        if token_file.exists()
        else None
    )
    result = ShadowDecisionWorker(
        _database(args.db),
        config,
        minimum_source_notional_usdc=args.minimum_source_notional,
        lookback_seconds=args.lookback_seconds,
        allowed_token_ids=allowed_tokens,
    ).run_once(limit=args.limit)
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0 if not result["errors"] else 2


def command_refresh_universe(args: argparse.Namespace) -> int:
    from .event_store import EventStore
    from .market_universe import ActiveMarketUniverse

    output = args.output or os.getenv("POLYMARKET_CORE_TOKEN_FILE", "data/runtime/active-token-ids.txt")
    result = ActiveMarketUniverse(EventStore(_database(args.db), migrate=False)).refresh(
        output,
        event_liquidity_min=args.event_liquidity_min,
        market_liquidity_min=args.market_liquidity_min,
        horizon_days=args.horizon_days,
    )
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0


def command_geoblock_check(args: argparse.Namespace) -> int:
    from .event_store import EventStore
    from .geoblock import PolymarketGeoblockMonitor

    status = PolymarketGeoblockMonitor(
        EventStore(_database(args.db), migrate=False),
    ).run()
    print(json.dumps({
        "blocked": status.blocked,
        "country": status.country,
        "region": status.region,
        "checked_at": status.checked_at,
    }, indent=2))
    return 2 if status.blocked else 0


def command_market_make_once(args: argparse.Namespace) -> int:
    from .book_builder import LiveOrderBookManager
    from .maker_worker import MarketMakerWorker, build_venue

    config = CoreConfig.from_env()
    db = _database(args.db)
    venue = build_venue(config)
    worker = MarketMakerWorker(
        config,
        venue,
        db=db,
        book_manager=LiveOrderBookManager(),
        token_file=args.token_file,
        catalog_file=args.catalog_file,
        state_file=args.state_file,
    )
    result = worker.run_once()
    worker._write_state(result)
    print(json.dumps({
        "timestamp": result.timestamp,
        "tokens_evaluated": result.tokens_evaluated,
        "orders_submitted": result.orders_submitted,
        "orders_canceled": result.orders_canceled,
        "resting_count": result.resting_count,
        "errors": result.errors,
        "inventory_total_usdc": result.inventory_total_usdc,
        "details": result.details,
    }, indent=2, ensure_ascii=False))
    return 0 if not result.errors else 2


def command_market_make(args: argparse.Namespace) -> int:
    import time
    from .book_builder import LiveOrderBookManager
    from .maker_worker import MarketMakerWorker, build_venue

    config = CoreConfig.from_env()
    db = _database(args.db)
    venue = build_venue(config)
    worker = MarketMakerWorker(
        config,
        venue,
        db=db,
        book_manager=LiveOrderBookManager(),
        token_file=args.token_file,
        catalog_file=args.catalog_file,
        state_file=args.state_file,
    )
    interval = args.interval or config.maker_requote_interval_seconds
    print(json.dumps({"status": "starting", "interval_seconds": interval, "mode": config.mode.value}, indent=2))
    worker.run_loop(interval_seconds=interval)
    return 0


def command_maker_admission(args: argparse.Namespace) -> int:
    from .maker_admission import MakerAdmissionService

    config = CoreConfig.from_env()
    result = MakerAdmissionService(_database(args.db), config).run()
    print(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    return 0 if result["passed"] else 2


def command_freeze_maker_markout_model(args: argparse.Namespace) -> int:
    """Create an immutable Shadow training artifact for a clean cohort."""
    from .maker_store import MakerStore

    config = CoreConfig.from_env()
    if config.mode is not ExecutionMode.SHADOW:
        raise ValueError("maker markout models can only be frozen from Shadow evidence")
    trained_through = (
        parse_utc(args.trained_through)
        if args.trained_through else utc_now() - timedelta(minutes=10)
    )
    trained_from = (
        parse_utc(args.trained_from)
        if args.trained_from else trained_through - timedelta(days=28)
    )
    artifact = MakerStore(_database(args.db)).freeze_markout_model_artifact(
        strategy_version=config.maker_strategy_version,
        data_quality_version=config.maker_evidence_version,
        trained_from=trained_from,
        trained_through=trained_through,
    )
    print(json.dumps(artifact, indent=2, ensure_ascii=False))
    return 0


def command_reconcile_market_resolutions(args: argparse.Namespace) -> int:
    """Backfill missed terminal facts, project them, and settle Shadow inventory."""

    from .event_store import EventStore
    from .maker_store import MakerStore
    from .market_lifecycle import MarketLifecycleStore
    from .resolution_reconcile import ClosedMarketResolutionReconciler

    config = CoreConfig.from_env()
    db = _database(args.db)
    source_report = ClosedMarketResolutionReconciler(
        db,
        EventStore(db, migrate=False),
    ).run(max_markets=args.max_markets)
    lifecycle = MarketLifecycleStore(db)
    projection = {"scanned": 0, "applied": 0, "duplicate": 0, "conflict": 0, "rejected": 0}
    while True:
        batch = lifecycle.project_resolutions(limit=args.batch_size)
        for key in projection:
            projection[key] += int(getattr(batch, key))
        if batch.scanned < args.batch_size:
            break

    store = MakerStore(db)
    inventory_tokens = store.open_inventory_tokens(config.mode)
    payouts = lifecycle.terminal_payouts(inventory_tokens)
    settlements = (
        store.settle_shadow_inventory(payouts)
        if config.mode is ExecutionMode.SHADOW else []
    )
    remaining_tokens = store.open_inventory_tokens(config.mode)
    blocking_issues = lifecycle.blocking_issue_count(remaining_tokens)
    result = {
        "mode": config.mode.value,
        "source_reconciliation": source_report.as_dict(),
        "resolution_projection": projection,
        "settlements": settlements,
        "remaining_inventory_tokens": remaining_tokens,
        "blocking_resolution_issues": blocking_issues,
    }
    print(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    healthy = (
        source_report.healthy
        and projection["conflict"] == 0
        and projection["rejected"] == 0
        and blocking_issues == 0
    )
    return 0 if healthy else 2


def command_maker_reconcile_lifecycle(args: argparse.Namespace) -> int:
    from .maker_store import IncompleteMakerValuationError, MakerStore
    from .market_lifecycle import MarketLifecycleStore

    config = CoreConfig.from_env()
    db = _database(args.db)
    lifecycle = MarketLifecycleStore(db)
    store = MakerStore(db)
    invalidated_versions = (
        store.invalidate_legacy_shadow_fill_evidence()
        if config.mode is ExecutionMode.SHADOW else 0
    )
    totals = {"scanned": 0, "applied": 0, "duplicate": 0, "conflict": 0, "rejected": 0}
    while True:
        report = lifecycle.project_resolutions(limit=args.batch_size)
        for key in totals:
            totals[key] += int(getattr(report, key))
        if report.scanned < args.batch_size:
            break
    inventory_tokens = store.open_inventory_tokens(config.mode)
    payouts = lifecycle.terminal_payouts(inventory_tokens)
    settlements = (
        store.settle_shadow_inventory(payouts)
        if config.mode is ExecutionMode.SHADOW else []
    )
    remaining_tokens = store.open_inventory_tokens(config.mode)
    terminal_prices = {
        token: payout.payout_rate
        for token, payout in lifecycle.terminal_payouts(remaining_tokens).items()
    }
    try:
        lifetime_metrics = store.lifetime_metrics(
            config.mode,
            {},
            terminal_prices=terminal_prices,
        )
        valuation_error = ""
    except IncompleteMakerValuationError as exc:
        lifetime_metrics = {}
        valuation_error = str(exc)
    blocking_issues = lifecycle.blocking_issue_count(remaining_tokens)
    result = {
        "mode": config.mode.value,
        "resolution_projection": totals,
        "invalidated_legacy_evidence_versions": invalidated_versions,
        "settlements": settlements,
        "remaining_inventory_tokens": remaining_tokens,
        "blocking_resolution_issues": blocking_issues,
        "lifetime_metrics": lifetime_metrics,
        "valuation_error": valuation_error,
    }
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0 if not blocking_issues and not valuation_error else 2


def command_maker_user_stream(args: argparse.Namespace) -> int:
    from .maker_user_stream import MakerUserStream

    config = CoreConfig.from_env()
    if config.mode is not ExecutionMode.LIVE:
        raise SystemExit("maker-user-stream only runs in live mode")
    asyncio.run(MakerUserStream(_database(args.db), config.maker_market_catalog_path).run())
    return 0


def command_maintain_core(args: argparse.Namespace) -> int:
    from .maintenance import CoreMaintenance

    db = _database(args.db)
    report = CoreMaintenance(db).prune_transient_state(
        mid_retention_minutes=args.mid_retention_minutes,
        inactive_book_retention_hours=args.inactive_book_retention_hours,
    )
    print(json.dumps(report, indent=2))
    return 0


def command_backup_core(args: argparse.Namespace) -> int:
    from .maintenance import CoreMaintenance

    db = _database(args.db)
    report = CoreMaintenance(db).create_backup(args.directory)
    print(json.dumps(report, indent=2))
    return 0


def command_redeem_account_positions(args: argparse.Namespace) -> int:
    """Plan by default; execute only behind both an env gate and exact phrase."""

    from .redemption import ExternalRedemptionService

    service = ExternalRedemptionService(_database(args.db))
    result = (
        service.execute(max_conditions=args.max_conditions, confirmation=args.confirm or "")
        if args.execute
        else service.report()
    )
    print(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    return 0


def command_normalize_account_collateral(args: argparse.Namespace) -> int:
    """Plan or explicitly wrap legacy USDC.e into current pUSD collateral."""

    from .redemption import CollateralNormalizationService

    service = CollateralNormalizationService(_database(args.db))
    result = (
        service.execute(confirmation=args.confirm or "")
        if args.execute
        else service.report()
    )
    print(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    return 0


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description="Evidence-gated Polymarket trading core")
    result.add_argument("--db", help="override POLYMARKET_CORE_DB")
    subcommands = result.add_subparsers(dest="command", required=True)
    init = subcommands.add_parser("init")
    init.set_defaults(func=command_init)
    import_cache = subcommands.add_parser("import-cache")
    import_cache.add_argument("cache", type=Path)
    import_cache.set_defaults(func=command_import_cache)
    audit = subcommands.add_parser("audit")
    audit.add_argument("--freshness-seconds", type=int, default=300)
    audit.set_defaults(func=command_audit)
    admit = subcommands.add_parser("admit", help="run and persist the frozen shadow admission gate")
    admit.add_argument("--model-version", required=True)
    admit.add_argument("--feature-version", required=True)
    admit.add_argument("--initial-equity", required=True, type=float)
    admit.add_argument("--iterations", type=int, default=5000)
    admit.add_argument("--validity-days", type=int, default=7)
    admit.set_defaults(func=command_admit)
    stream = subcommands.add_parser("stream-clob", help="ingest the official public CLOB market channel")
    stream.add_argument("--token", action="append", default=[])
    stream.add_argument("--token-file")
    stream.add_argument("--stop-after-messages", type=int)
    stream.add_argument(
        "--shard-size",
        type=int,
        default=int(os.getenv("POLYMARKET_CORE_CLOB_SHARD_SIZE", "750")),
    )
    stream.add_argument(
        "--heartbeat-timeout",
        type=float,
        default=float(os.getenv("POLYMARKET_CORE_CLOB_HEARTBEAT_TIMEOUT_SECONDS", "60")),
    )
    stream.add_argument(
        "--data-staleness-timeout",
        type=float,
        default=float(os.getenv("POLYMARKET_CORE_CLOB_DATA_STALENESS_TIMEOUT_SECONDS", "300")),
    )
    stream.add_argument(
        "--watchdog-notify",
        type=float,
        default=float(os.getenv("POLYMARKET_CORE_CLOB_WATCHDOG_NOTIFY_SECONDS", "300")),
    )
    stream.set_defaults(func=command_stream)
    resolve_break = subcommands.add_parser("resolve-break", help="append newer evidence resolving an account break")
    resolve_break.add_argument("--break-id", required=True)
    resolve_break.add_argument("--snapshot-id", required=True)
    resolve_break.add_argument("--explanation", required=True)
    resolve_break.set_defaults(func=command_resolve_break)
    import_external = subcommands.add_parser(
        "import-external-positions",
        help="adopt external_unlinked positions and cash into the ledger to resolve reconciliation breaks",
    )
    import_external.set_defaults(func=command_import_external_positions)
    sync_account = subcommands.add_parser("sync-account", help="fully paginate official activity and account truth")
    sync_account.add_argument("--address")
    sync_account.set_defaults(func=command_sync_account)
    sync_onchain = subcommands.add_parser("sync-onchain-cache", help="bridge confirmed Polygon fills into canonical facts")
    sync_onchain.add_argument("--cache")
    sync_onchain.add_argument("--limit", type=int, default=10000)
    sync_onchain.add_argument(
        "--bootstrap-seconds",
        type=int,
        default=int(os.getenv("POLYMARKET_CORE_ONCHAIN_BOOTSTRAP_SECONDS", "900")),
    )
    sync_onchain.add_argument(
        "--minimum-notional-usdc",
        type=float,
        default=float(os.getenv("POLYMARKET_CORE_ONCHAIN_MIN_NOTIONAL_USDC", "100")),
    )
    sync_onchain.set_defaults(func=command_sync_onchain_cache)
    sync_collateral = subcommands.add_parser("sync-collateral", help="ingest Polygon pUSD transfers")
    sync_collateral.add_argument("--address")
    sync_collateral.add_argument("--rpc")
    sync_collateral.add_argument("--start-block", type=int)
    sync_collateral.add_argument("--end-block", type=int)
    sync_collateral.add_argument("--chunk-size", type=int, default=20000)
    sync_collateral.add_argument("--lifetime-start-confirmed", action="store_true")
    sync_collateral.set_defaults(func=command_sync_collateral)
    rebuild = subcommands.add_parser("rebuild-history", help="derive a deterministic lifetime economics report")
    rebuild.set_defaults(func=command_rebuild_history)
    shadow_once = subcommands.add_parser("shadow-once", help="consume confirmed wallet fills into evidence-gated decisions")
    shadow_once.add_argument("--limit", type=int, default=100)
    shadow_once.add_argument("--minimum-source-notional", type=float, default=500.0)
    shadow_once.add_argument("--lookback-seconds", type=int, default=300)
    shadow_once.set_defaults(func=command_shadow_once)
    universe = subcommands.add_parser("refresh-universe", help="fully paginate active Gamma events and token IDs")
    universe.add_argument("--output")
    universe.add_argument(
        "--event-liquidity-min",
        type=float,
        default=float(os.getenv("POLYMARKET_CORE_EVENT_LIQUIDITY_MIN", "100000")),
    )
    universe.add_argument(
        "--market-liquidity-min",
        type=float,
        default=float(os.getenv("POLYMARKET_CORE_MARKET_LIQUIDITY_MIN", "10000")),
    )
    universe.add_argument(
        "--horizon-days",
        type=int,
        default=int(os.getenv("POLYMARKET_CORE_UNIVERSE_HORIZON_DAYS", "7")),
    )
    universe.set_defaults(func=command_refresh_universe)
    geoblock = subcommands.add_parser(
        "geoblock-check", help="publish fail-closed Polymarket trading-egress eligibility",
    )
    geoblock.set_defaults(func=command_geoblock_check)
    arm = subcommands.add_parser("arm-live")
    arm.add_argument("--operator", required=True)
    arm.add_argument("--reason", required=True)
    arm.add_argument("--max-total", required=True, type=float)
    arm.add_argument("--max-order", required=True, type=float)
    arm.add_argument("--ttl-seconds", type=int, default=900)
    arm.add_argument("--confirm", required=True)
    arm.set_defaults(func=command_arm)
    revoke = subcommands.add_parser("revoke-live")
    revoke.set_defaults(func=command_revoke)
    market_make_once = subcommands.add_parser("market-make-once", help="execute one market-maker quote cycle")
    market_make_once.add_argument("--token-file")
    market_make_once.add_argument("--catalog-file")
    market_make_once.add_argument("--state-file")
    market_make_once.set_defaults(func=command_market_make_once)
    market_make = subcommands.add_parser("market-make", help="run the market-maker loop (blocking)")
    market_make.add_argument("--token-file")
    market_make.add_argument("--catalog-file")
    market_make.add_argument("--state-file")
    market_make.add_argument("--interval", type=int)
    market_make.set_defaults(func=command_market_make)
    maker_admission = subcommands.add_parser(
        "maker-admission", help="publish a fail-closed maker shadow admission report"
    )
    maker_admission.set_defaults(func=command_maker_admission)
    freeze_markout = subcommands.add_parser(
        "freeze-maker-markout-model",
        help="freeze an immutable Shadow markout sample artifact",
    )
    freeze_markout.add_argument("--trained-from")
    freeze_markout.add_argument("--trained-through")
    freeze_markout.set_defaults(func=command_freeze_maker_markout_model)
    maker_lifecycle = subcommands.add_parser(
        "maker-reconcile-lifecycle",
        help="project terminal payouts and idempotently settle Shadow Maker inventory",
    )
    maker_lifecycle.add_argument("--batch-size", type=int, default=1000)
    maker_lifecycle.set_defaults(func=command_maker_reconcile_lifecycle)
    resolution_reconcile = subcommands.add_parser(
        "reconcile-market-resolutions",
        help="recover missed official CLOB terminal facts and settle Shadow inventory",
    )
    resolution_reconcile.add_argument("--max-markets", type=int, default=100)
    resolution_reconcile.add_argument("--batch-size", type=int, default=1000)
    resolution_reconcile.set_defaults(func=command_reconcile_market_resolutions)
    maker_user = subcommands.add_parser(
        "maker-user-stream", help="ingest authenticated confirmed maker fills"
    )
    maker_user.set_defaults(func=command_maker_user_stream)
    maintain = subcommands.add_parser(
        "maintain-core", help="prune bounded transient CLOB projections"
    )
    maintain.add_argument("--mid-retention-minutes", type=int, default=120)
    maintain.add_argument("--inactive-book-retention-hours", type=int, default=24)
    maintain.set_defaults(func=command_maintain_core)
    backup = subcommands.add_parser(
        "backup-core", help="create and validate an online SQLite backup"
    )
    backup.add_argument("--directory", required=True)
    backup.set_defaults(func=command_backup_core)
    redemption = subcommands.add_parser(
        "redeem-account-positions",
        help="plan or explicitly redeem resolved external positions through the deposit-wallet relayer",
    )
    redemption.add_argument("--execute", action="store_true")
    redemption.add_argument("--max-conditions", type=int, default=1)
    redemption.add_argument("--confirm")
    redemption.set_defaults(func=command_redeem_account_positions)
    normalize = subcommands.add_parser(
        "normalize-account-collateral",
        help="plan or explicitly wrap legacy USDC.e into current pUSD collateral",
    )
    normalize.add_argument("--execute", action="store_true")
    normalize.add_argument("--confirm")
    normalize.set_defaults(func=command_normalize_account_collateral)
    return result


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
