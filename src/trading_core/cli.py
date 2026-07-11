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
from .contracts import ExecutionMode, iso_utc, stable_id, utc_now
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
    if token_file:
        tokens.extend(
            line.strip()
            for line in Path(token_file).read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.lstrip().startswith("#")
        )
    received = asyncio.run(
        CLOBMarketStream(
            EventStore(_database(args.db), migrate=False),
            shard_size=args.shard_size,
        ).run(
            tokens,
            stop_after_messages=args.stop_after_messages,
        )
    )
    print(json.dumps({"messages": received, "assets": len(set(tokens))}, indent=2))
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
    stream.set_defaults(func=command_stream)
    resolve_break = subcommands.add_parser("resolve-break", help="append newer evidence resolving an account break")
    resolve_break.add_argument("--break-id", required=True)
    resolve_break.add_argument("--snapshot-id", required=True)
    resolve_break.add_argument("--explanation", required=True)
    resolve_break.set_defaults(func=command_resolve_break)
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
    return result


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
