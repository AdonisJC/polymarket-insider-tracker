"""
Polymarket smart money pipeline entrypoints.
"""

import argparse
import glob
import json
import os
import sys
import time
import traceback
from datetime import datetime, timezone
from typing import Dict, List, Tuple

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

class _SmStub:
    def __init__(self, *a, **kw): pass
    def __call__(self, *a, **kw): return self
    def __getattr__(self, name): return _SmStub()
try:
    from fetcher import MockFetcher, PolymarketFetcher
except ImportError:
    MockFetcher = _SmStub
    PolymarketFetcher = _SmStub
try:
    from reporter import CandidatePoolReporter
except ImportError:
    CandidatePoolReporter = _SmStub
try:
    from scorer import AddressStats, SmartMoneyScorer
except ImportError:
    AddressStats = _SmStub
    SmartMoneyScorer = _SmStub
try:
    from tracker import SmartMoneyTracker
except ImportError:
    SmartMoneyTracker = _SmStub
from alert import AlertManager


class TeeStream:
    """Mirror stdout/stderr to both terminal and a persistent log file."""

    def __init__(self, *streams):
        self.streams = streams

    def write(self, data):
        for stream in self.streams:
            stream.write(data)
            stream.flush()
        return len(data)

    def flush(self):
        for stream in self.streams:
            stream.flush()

    def isatty(self):
        return any(getattr(stream, "isatty", lambda: False)() for stream in self.streams)


def setup_run_logging(project_root: str) -> str:
    """Persist every run's console output under data/logs."""
    logs_dir = os.path.join(project_root, "data", "logs")
    os.makedirs(logs_dir, exist_ok=True)

    log_name = f"run-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}.log"
    log_path = os.path.join(logs_dir, log_name)
    log_file = open(log_path, "w", encoding="utf-8")

    sys.stdout = TeeStream(sys.stdout, log_file)
    sys.stderr = TeeStream(sys.stderr, log_file)

    print(f"[log] persistent run log: {log_path}")
    return log_path


class CandidatePoolPipeline:
    """Smart money pipeline orchestration."""

    DEFAULT_CORE_WATCHLIST_SIZE = 24
    DEFAULT_RECENT_ACTION_LIMIT = 12
    TARGET_CANDIDATE_POOL_SIZE = int(os.getenv("POLYMARKET_TARGET_CANDIDATE_POOL_SIZE", "300"))
    LAYER2_ANALYSIS_LIMIT = int(os.getenv("POLYMARKET_LAYER2_ANALYSIS_LIMIT", "320"))

    def __init__(self, use_mock: bool = False, alert_mgr: AlertManager | None = None):
        self.use_mock = use_mock
        self.fetcher = MockFetcher() if use_mock else PolymarketFetcher()

        self.project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        self.data_dir = os.path.join(self.project_root, "data")

        self.reporter = CandidatePoolReporter(output_dir=self.data_dir)
        self.tracker = SmartMoneyTracker(output_dir=self.data_dir)
        self.previous_pool_file = os.path.join(self.data_dir, "previous-pool.json")
        self.alert_mgr = alert_mgr or AlertManager(data_dir=self.data_dir)

    def load_previous_pool(self) -> List[str]:
        try:
            with open(self.previous_pool_file, "r", encoding="utf-8") as handle:
                data = json.load(handle)
                return data.get("addresses", [])
        except FileNotFoundError:
            return []

    def save_current_pool(self, addresses: List[str]):
        with open(self.previous_pool_file, "w", encoding="utf-8") as handle:
            json.dump(
                {
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                    "addresses": addresses,
                },
                handle,
                indent=2,
            )

    def transform_to_address_stats(self, detailed_data: List[Dict]) -> List[AddressStats]:
        stats_list = []
        for data in detailed_data:
            stats_list.append(
                AddressStats(
                    address=data["address"],
                    total_trades=data["total_trades"],
                    winning_trades=data["winning_trades"],
                    settled_trades=data.get("settled_trades", 0),
                    min_trade_size=data.get("min_trade_size", 0.0),
                    total_invested=data["total_invested"],
                    total_returned=data["total_returned"],
                    monthly_pnl=data.get("monthly_pnl", {}),
                    closed_pnls=data.get("closed_pnls", []),
                    active_months=data.get("active_months", 0),
                    unique_markets=data.get("unique_markets", 0),
                    largest_market_share=data.get("largest_market_share", 1.0),
                    top_markets=data.get("top_markets", []),
                    recent_markets=data.get("recent_markets", []),
                    last_activity_ts=data.get("last_activity_ts", 0),
                    recent_trade_count_7d=data.get("recent_trade_count_7d", 0),
                    recent_trade_count_30d=data.get("recent_trade_count_30d", 0),
                    data_completeness=data.get("data_completeness", 0.0),
                    has_detail=data.get("has_detail", False),
                    data_source=data.get("data_source", "PNL"),
                    layer1_pre_score=data.get("layer1_pre_score", 0.0),
                    selection_reason=data.get("selection_reason", "unknown"),
                )
            )
        return stats_list

    def _run_discovery_and_scoring(self) -> Dict:
        print("\n[Layer 0] Market-wide recent trade discovery")
        global_trades = self.fetcher.fetch_recent_global_trades()
        global_trade_candidates = self.fetcher.aggregate_by_user_global_trades(global_trades)
        print(f"Aggregated global trades into {len(global_trade_candidates)} candidate addresses")

        print("\n[Layer 1] Candidate discovery")
        if os.getenv("POLYMARKET_SKIP_GOLDSKY_PNL", "0") == "1":
            positions = []
            print("Goldsky PNL discovery disabled; using global/on-chain candidates only")
        else:
            try:
                positions = self.fetcher.fetch_top_positions(limit=1000)
            except Exception as exc:
                positions = []
                print(
                    "Goldsky PNL discovery unavailable; continuing with "
                    f"global/on-chain candidates only: {exc}"
                )
        print(f"Fetched {len(positions)} raw positions")
        cached_positions = self.fetcher.fetch_cached_pnl_positions(limit=1000)
        if positions:
            print(f"Local PNL cache available as fallback: {len(cached_positions)} address records")
        else:
            positions = cached_positions
            print(f"Using local PNL cache as PNL discovery source: {len(positions)} address records")
        if not positions and not global_trade_candidates:
            raise RuntimeError("Layer 1 failed: no positions or global trades fetched")

        pnl_candidates = self.fetcher.aggregate_by_user_layer1(positions)
        print(f"Aggregated PNL positions into {len(pnl_candidates)} unique addresses")

        layer1_candidates = self.fetcher.merge_layer1_candidates(pnl_candidates, global_trade_candidates)
        print(f"Merged discovery lanes into {len(layer1_candidates)} unique addresses")
        if not layer1_candidates:
            raise RuntimeError("Layer 1 failed: no addresses after aggregation")

        selected_layer2 = self.fetcher.select_layer2_candidates(
            layer1_candidates,
            top_n=min(self.LAYER2_ANALYSIS_LIMIT, len(layer1_candidates)),
        )
        print(f"Selected {len(selected_layer2)} addresses for Layer 2")

        print("\n[Layer 2] 90-day deep analysis")
        layer2_detailed = self.fetcher.fetch_detailed_analysis(
            selected_layer2,
            top_n=len(selected_layer2),
        )
        print(f"Detailed analysis completed for {len(layer2_detailed)} addresses")
        if not layer2_detailed:
            raise RuntimeError("Layer 2 failed: no detailed data fetched")

        # Report API failures for alerting
        if not self.use_mock:
            api_failures = self.fetcher.get_api_health_report()
            for api_name, fail_count in api_failures.items():
                if fail_count >= 3:
                    self.alert_mgr.alert_api_failure(api_name, f"{fail_count} failures", fail_count)

        print("\n[Scoring] Quality and confidence ranking")
        address_stats = self.transform_to_address_stats(layer2_detailed)
        scorer = SmartMoneyScorer(address_stats)
        ranked = scorer.rank_all(top_n=self.TARGET_CANDIDATE_POOL_SIZE)
        print(f"Final candidate pool size: {len(ranked)}")
        if not ranked:
            raise RuntimeError("Scoring produced no candidates; preserving previous snapshots")

        return {
            "positions": positions,
            "global_trades": global_trades,
            "global_trade_candidates": global_trade_candidates,
            "pnl_candidates": pnl_candidates,
            "layer1_candidates": layer1_candidates,
            "selected_layer2": selected_layer2,
            "layer2_detailed": layer2_detailed,
            "ranked": ranked,
        }

    def _latest_file(self, pattern: str) -> str | None:
        matches = glob.glob(os.path.join(self.data_dir, pattern))
        if not matches:
            return None
        matches.sort(key=os.path.getmtime, reverse=True)
        return matches[0]

    def load_latest_core_watchlist(self) -> Tuple[List[Dict], str]:
        latest_path = self._latest_file("core-watchlist-*.json")
        if not latest_path:
            raise RuntimeError("Tracking refresh failed: no core watchlist snapshot found")

        with open(latest_path, "r", encoding="utf-8") as handle:
            data = json.load(handle)

        addresses = data.get("addresses", [])
        if not addresses:
            raise RuntimeError("Tracking refresh failed: latest core watchlist snapshot is empty")
        return addresses, latest_path

    def run_candidate_refresh(self) -> Tuple[Dict, bool]:
        print("=" * 72)
        print("Polymarket Candidate Refresh")
        print(f"Started at: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}")
        print("=" * 72)

        try:
            discovery = self._run_discovery_and_scoring()
            ranked = discovery["ranked"]

            if ranked:
                print(f"Tier 1 (>=85): {sum(1 for row in ranked if row['tier'] == 'Tier1')}")
                print(f"Tier 2 (70-84): {sum(1 for row in ranked if row['tier'] == 'Tier2')}")
                print(f"Tier 3 (<70): {sum(1 for row in ranked if row['tier'] == 'Tier3')}")
            else:
                self.alert_mgr.alert_candidate_shrink(0)

            if ranked:
                pool_count = len(ranked)
                if pool_count < 50:
                    self.alert_mgr.alert_candidate_shrink(pool_count, expected=50)

            print("\n[Tracking Base] Building core watchlist")
            core_watchlist = self.tracker.build_core_watchlist(
                ranked[:100],
                top_n=int(os.getenv("POLYMARKET_CORE_WATCHLIST_SIZE", str(self.DEFAULT_CORE_WATCHLIST_SIZE))),
            )
            run_time = datetime.now(timezone.utc)
            core_paths = self.tracker.save_core_watchlist(core_watchlist, run_time)

            previous_pool = self.load_previous_pool()
            current_addresses = [row["address"] for row in ranked]
            updated = set(current_addresses) != set(previous_pool)

            report_path = self.reporter.generate_pool_report(
                ranked,
                run_time,
                previous_pool if previous_pool else None,
            )
            json_path = self.reporter.save_json_data(ranked, run_time)
            self.save_current_pool(current_addresses)

            archive_paths = self.tracker.archive_run_outputs(
                run_time,
                {
                    "candidate_markdown": report_path,
                    "candidate_json": json_path,
                    "core_watchlist_markdown": core_paths["markdown"],
                    "core_watchlist_json": core_paths["json"],
                },
                metadata={
                    "mode": "candidate-refresh",
                    "candidate_count": len(ranked),
                    "core_watchlist_count": len(core_watchlist),
                    "layer1_addresses": len(discovery["layer1_candidates"]),
                    "layer2_selected": len(discovery["selected_layer2"]),
                    "layer2_analyzed": len(discovery["layer2_detailed"]),
                },
            )

            notification = self.reporter.generate_simple_summary(
                ranked,
                run_time,
                updated,
            )

            print(f"Candidate report: {report_path}")
            print(f"Core watchlist: {core_paths['markdown']}")
            print(f"History archive: {archive_paths['run_dir']}")

            result = {
                "success": True,
                "mode": "candidate-refresh",
                "updated": updated,
                "layer1_addresses": len(discovery["layer1_candidates"]),
                "layer2_selected": len(discovery["selected_layer2"]),
                "layer2_analyzed": len(discovery["layer2_detailed"]),
                "candidates": len(ranked),
                "core_watchlist": len(core_watchlist),
                "tier1_count": sum(1 for row in ranked if row["tier"] == "Tier1"),
                "report_path": report_path,
                "json_path": json_path,
                "core_watchlist_path": core_paths["markdown"],
                "history_run_dir": archive_paths["run_dir"],
                "history_manifest_path": archive_paths["manifest"],
                "notification": notification,
                "error": None,
            }
            return result, True
        except Exception as exc:
            error_msg = f"{str(exc)}\n{traceback.format_exc()}"
            print(f"\n[error] candidate refresh failed:\n{error_msg}")
            self.alert_mgr.alert_pipeline_error("candidate-refresh", str(exc))
            return {
                "success": False,
                "mode": "candidate-refresh",
                "notification": f"Candidate refresh failed: {str(exc)}",
                "error": error_msg,
            }, False

    def run_tracking_refresh(self) -> Tuple[Dict, bool]:
        print("=" * 72)
        print("Polymarket Tracking Refresh")
        print(f"Started at: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}")
        print("=" * 72)

        try:
            core_watchlist, core_source_path = self.load_latest_core_watchlist()
            core_age_hours = round(
                (time.time() - os.path.getmtime(core_source_path)) / 3600,
                2,
            )
            print(f"Loaded core watchlist from: {core_source_path}")
            print(f"Core watchlist age: {core_age_hours:.2f}h")

            recent_actions = self.tracker.build_recent_actions(
                core_watchlist,
                self.fetcher,
                hours=48,
                per_address_limit=int(os.getenv("POLYMARKET_ACTIONS_PER_ADDRESS", str(self.DEFAULT_RECENT_ACTION_LIMIT))),
            )
            run_time = datetime.now(timezone.utc)
            recent_action_paths = self.tracker.save_recent_actions(recent_actions, run_time)

            archive_paths = self.tracker.archive_run_outputs(
                run_time,
                {
                    "recent_actions_markdown": recent_action_paths["markdown"],
                    "recent_actions_json": recent_action_paths["json"],
                },
                metadata={
                    "mode": "tracking-refresh",
                    "core_source_path": core_source_path,
                    "core_watchlist_count": len(core_watchlist),
                    "core_watchlist_age_hours": core_age_hours,
                    "recent_action_addresses": sum(1 for row in recent_actions if row["action_count"] > 0),
                    "recent_action_count": sum(row["action_count"] for row in recent_actions),
                },
            )

            tracking_summary = self.tracker.generate_tracking_summary(
                core_watchlist,
                recent_actions,
            )
            print(tracking_summary)
            print(f"Recent actions: {recent_action_paths['markdown']}")
            print(f"History archive: {archive_paths['run_dir']}")

            notification = (
                "Address tracking refresh completed\n"
                f"Core watchlist age: {core_age_hours:.1f}h\n"
                f"Active core addresses: {sum(1 for row in recent_actions if row['action_count'] > 0)}\n"
                f"Tracked recent actions: {sum(row['action_count'] for row in recent_actions)}"
            )

            return {
                "success": True,
                "mode": "tracking-refresh",
                "recent_action_addresses": sum(1 for row in recent_actions if row["action_count"] > 0),
                "recent_action_count": sum(row["action_count"] for row in recent_actions),
                "recent_actions_path": recent_action_paths["markdown"],
                "history_run_dir": archive_paths["run_dir"],
                "history_manifest_path": archive_paths["manifest"],
                "notification": notification,
                "error": None,
            }, True
        except Exception as exc:
            error_msg = f"{str(exc)}\n{traceback.format_exc()}"
            print(f"\n[error] tracking refresh failed:\n{error_msg}")
            self.alert_mgr.alert_pipeline_error("tracking-refresh", str(exc))
            return {
                "success": False,
                "mode": "tracking-refresh",
                "notification": f"Tracking refresh failed: {str(exc)}",
                "error": error_msg,
            }, False

    def run_health_check(self) -> Tuple[Dict, bool]:
        print("=" * 72)
        print("Polymarket Health Check")
        print(f"Started at: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}")
        print("=" * 72)

        checks = [
            ("insider_signals_json", self._latest_file("insider-signals-*.json"), 1),
            ("latest_log", self._latest_file(os.path.join("logs", "run-*.log")), 1),
        ]

        failures = []
        summaries = []
        now_ts = time.time()

        for label, path, max_age_hours in checks:
            if not path:
                failures.append(f"{label}: missing")
                continue
            age_hours = round((now_ts - os.path.getmtime(path)) / 3600, 2)
            summaries.append(f"{label}: {age_hours:.2f}h old")
            if age_hours > max_age_hours:
                failures.append(f"{label}: stale ({age_hours:.2f}h > {max_age_hours}h)")

        try:
            cache_stats = self.fetcher.cache.stats()
            now_ts = int(time.time())
            global_stats = cache_stats.get("global_trades", {})
            event_ts = global_stats.get("max_event_ts")
            fetch_ts = global_stats.get("max_fetched_at")
            event_lag_min = round((now_ts - event_ts) / 60, 1) if event_ts else None
            fetch_lag_min = round((now_ts - fetch_ts) / 60, 1) if fetch_ts else None
            max_event_lag_min = int(os.getenv("POLYMARKET_GLOBAL_TRADES_MAX_EVENT_LAG_MINUTES", "30"))
            summaries.append(
                "global_trades_cache: "
                f"rows={global_stats.get('count', 0)}, "
                f"event_lag={event_lag_min if event_lag_min is not None else 'n/a'}m, "
                f"fetch_lag={fetch_lag_min if fetch_lag_min is not None else 'n/a'}m"
            )
            if event_lag_min is None:
                failures.append("global_trades_cache: missing events")
            elif event_lag_min > max_event_lag_min:
                failures.append(
                    f"global_trades_cache: stale event feed ({event_lag_min:.1f}m > {max_event_lag_min}m)"
                )

            onchain_stats = cache_stats.get("onchain_order_fills", {})
            onchain_event_ts = onchain_stats.get("max_event_ts")
            onchain_lag_min = round((now_ts - onchain_event_ts) / 60, 1) if onchain_event_ts else None
            onchain_max_lag_min = int(os.getenv("POLYMARKET_ONCHAIN_MAX_EVENT_LAG_MINUTES", "30"))
            summaries.append(
                "onchain_order_fills: "
                f"rows={onchain_stats.get('count', 0)}, "
                f"event_lag={onchain_lag_min if onchain_lag_min is not None else 'n/a'}m, "
                f"max_block={onchain_stats.get('max_block_number') or 'n/a'}"
            )
            if os.getenv("POLYMARKET_ONCHAIN_INDEXER_ENABLED", "1").lower() not in {"0", "false", "no"}:
                if onchain_lag_min is None:
                    failures.append("onchain_order_fills: missing events")
                elif onchain_lag_min > onchain_max_lag_min:
                    failures.append(
                        f"onchain_order_fills: stale event feed ({onchain_lag_min:.1f}m > {onchain_max_lag_min}m)"
                    )
        except Exception as exc:
            failures.append(f"global_trades_cache: stats failed ({exc})")

        status = "ok" if not failures else "error"
        print("\n".join(summaries))
        if failures:
            print("\n[health] failures detected:")
            for item in failures:
                print(f"- {item}")
            self.alert_mgr.alert_health_check(failures)

        notification = (
            f"Health check {status}\n" + "\n".join(summaries + failures[:5])
        )

        return {
            "success": not failures,
            "mode": "health-check",
            "failures": failures,
            "notification": notification,
            "error": "\n".join(failures) if failures else None,
        }, (not failures)

    def run_global_trades_refresh(self) -> Tuple[Dict, bool]:
        print("=" * 72)
        print("Polymarket Global Trades Refresh")
        print(f"Started at: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}")
        print("=" * 72)

        try:
            result = self.fetcher.refresh_global_trades_cache()
            event_lag = result.get("event_lag_seconds")
            event_lag_min = round(event_lag / 60, 1) if event_lag is not None else None
            notification = (
                "Global trades refresh completed\n"
                f"Fetched unique trades: {result.get('fetched_unique')}\n"
                f"Cache rows: {result.get('cache_after', {}).get('count')}\n"
                f"Event lag: {event_lag_min if event_lag_min is not None else 'n/a'}m\n"
                f"Stop reason: {result.get('stop_reason')}"
            )
            result.update(
                {
                    "success": True,
                    "mode": "global-trades-refresh",
                    "notification": notification,
                    "error": None,
                }
            )
            return result, True
        except Exception as exc:
            error_msg = f"{str(exc)}\n{traceback.format_exc()}"
            print(f"\n[error] global trades refresh failed:\n{error_msg}")
            self.alert_mgr.alert_pipeline_error("global-trades-refresh", str(exc))
            return {
                "success": False,
                "mode": "global-trades-refresh",
                "notification": f"Global trades refresh failed: {str(exc)}",
                "error": error_msg,
            }, False

    def run_onchain_indexer(self) -> Tuple[Dict, bool]:
        print("=" * 72)
        print("Polymarket On-chain OrderFilled Indexer")
        print(f"Started at: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}")
        print("=" * 72)

        try:
            from onchain_indexer import OnchainTradeIndexer

            result = OnchainTradeIndexer(cache=self.fetcher.cache).run()
            sentinel_result = {"enabled": False, "checked": 0, "exits": 0, "failed_exits": 0}
            try:
                from source_address_sentinel import run_source_address_sentinel

                sentinel_result = run_source_address_sentinel(data_dir=self.data_dir, cache=self.fetcher.cache)
                print(
                    "[source-sentinel] "
                    f"checked={sentinel_result.get('checked', 0)} "
                    f"exits={sentinel_result.get('exits', 0)} "
                    f"failed_exits={sentinel_result.get('failed_exits', 0)}"
                )
            except Exception as sentinel_exc:
                sentinel_result = {
                    "success": False,
                    "enabled": True,
                    "checked": 0,
                    "exits": 0,
                    "failed_exits": 0,
                    "error": str(sentinel_exc),
                }
                print(f"[source-sentinel] failed: {sentinel_exc}")
            event_lag = result.get("event_lag_seconds")
            event_lag_min = round(event_lag / 60, 1) if event_lag is not None else None
            notification = (
                "On-chain indexer completed\n"
                f"Scanned blocks: {result.get('scanned_blocks')}\n"
                f"Decoded fills: {result.get('decoded')}\n"
                f"Stored fills: {result.get('stored')}\n"
                f"Cache rows: {result.get('cache_after', {}).get('count')}\n"
                f"Event lag: {event_lag_min if event_lag_min is not None else 'n/a'}m\n"
                f"Source sentinel: checked={sentinel_result.get('checked', 0)}, "
                f"exits={sentinel_result.get('exits', 0)}, "
                f"failed={sentinel_result.get('failed_exits', 0)}"
            )
            result["source_sentinel"] = sentinel_result
            result.update(
                {
                    "success": (
                        not result.get("failed_chunks")
                        and sentinel_result.get("success", True) is not False
                    ),
                    "mode": "onchain-indexer",
                    "notification": notification,
                    "error": result.get("error") or sentinel_result.get("error"),
                }
            )
            return result, bool(result["success"])
        except Exception as exc:
            error_msg = f"{str(exc)}\n{traceback.format_exc()}"
            print(f"\n[error] on-chain indexer failed:\n{error_msg}")
            self.alert_mgr.alert_pipeline_error("onchain-indexer", str(exc))
            return {
                "success": False,
                "mode": "onchain-indexer",
                "notification": f"On-chain indexer failed: {str(exc)}",
                "error": error_msg,
            }, False

    def run_live_position_sentinel(self) -> Tuple[Dict, bool]:
        print("=" * 72)
        print("Polymarket Live Position Sentinel")
        print(f"Started at: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}")
        print("=" * 72)

        try:
            from live_position_sentinel import run_live_position_sentinel

            result = run_live_position_sentinel(data_dir=self.data_dir)
            notification = (
                "Live position sentinel completed\n"
                f"Enabled: {result.get('enabled')}\n"
                f"Checked: {result.get('checked', 0)}\n"
                f"Exits: {result.get('exits', 0)}\n"
                f"Failed exits: {result.get('failed_exits', 0)}\n"
                f"State updates: {result.get('updates', 0)}\n"
                f"Errors: {result.get('errors', 0)}"
            )
            result.update(
                {
                    "success": result.get("success", True) is not False,
                    "mode": "live-position-sentinel",
                    "notification": notification,
                    "error": result.get("error"),
                }
            )
            print(notification)
            return result, bool(result["success"])
        except Exception as exc:
            error_msg = f"{str(exc)}\n{traceback.format_exc()}"
            print(f"\n[error] live position sentinel failed:\n{error_msg}")
            self.alert_mgr.alert_pipeline_error("live-position-sentinel", str(exc))
            return {
                "success": False,
                "mode": "live-position-sentinel",
                "notification": f"Live position sentinel failed: {str(exc)}",
                "error": error_msg,
            }, False

    def run_full(self) -> Tuple[Dict, bool]:
        # Smart-money full mode is retired. Default/manual full runs now use
        # the insider-money path so accidental invocations cannot restart the
        # old candidate/tracking pipeline.
        return run_insider_scan()



def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--mode",
        choices=[
            "full",
            "candidate-refresh",
            "tracking-refresh",
            "global-trades-refresh",
            "onchain-indexer",
            "live-position-sentinel",
            "health-check",
            "rule-review",
            "trend-analysis",
            "insider-scan",
        ],
        default="insider-scan",
    )
    parser.add_argument("--mock", "-m", action="store_true")
    parser.add_argument("--retry-attempts", type=int, default=None)
    parser.add_argument("--retry-delay-minutes", type=int, default=None)
    return parser.parse_args()


def mode_retry_defaults(mode: str) -> Tuple[int, int]:
    if mode == "global-trades-refresh":
        return 2, 2
    if mode == "onchain-indexer":
        return 2, 1
    return 1, 0


def retired_smart_mode(mode: str) -> Tuple[Dict, bool]:
    message = f"{mode} is retired; insider-money scan is the only active signal pipeline"
    print(f"[retired] {message}")
    return {
        "success": True,
        "mode": mode,
        "retired": True,
        "notification": message,
        "error": None,
    }, True



def execute_mode(pipeline: CandidatePoolPipeline, mode: str) -> Tuple[Dict, bool]:
    if mode in {"candidate-refresh", "tracking-refresh", "rule-review", "trend-analysis"}:
        return retired_smart_mode(mode)
    if mode == "global-trades-refresh":
        return pipeline.run_global_trades_refresh()
    if mode == "onchain-indexer":
        return pipeline.run_onchain_indexer()
    if mode == "live-position-sentinel":
        return pipeline.run_live_position_sentinel()
    if mode == "health-check":
        return pipeline.run_health_check()
    if mode == "insider-scan":
        return run_insider_scan()
    return pipeline.run_full()



def run_rule_review() -> Tuple[Dict, bool]:
    return retired_smart_mode("rule-review")


def run_trend_analysis() -> Tuple[Dict, bool]:
    return retired_smart_mode("trend-analysis")



def run_insider_scan(raise_errors: bool = True) -> Tuple[Dict, bool]:
    """Run insider-money suspicious-flow detection."""
    from insider_analyzer import InsiderMoneyAnalyzer

    print("\n" + "=" * 72)
    print("[Insider Money Scan]")
    print("=" * 72)

    try:
        result = InsiderMoneyAnalyzer().run()
        return result, bool(result.get("success"))
    except Exception as exc:
        if raise_errors:
            raise
        return {
            "success": False,
            "mode": "insider-scan",
            "notification": f"Insider scan failed: {str(exc)}",
            "error": str(exc),
        }, False


def run_with_retry(mode: str, use_mock: bool, max_attempts: int, retry_delay_minutes: int) -> Dict:
    if use_mock:
        print(f"[mode] running mock pipeline ({mode})")
        pipeline = CandidatePoolPipeline(use_mock=True)
        result, _ = execute_mode(pipeline, mode)
        return result

    print(f"[mode] running live pipeline ({mode})")
    print(
        f"[retry] up to {max_attempts} attempts with {retry_delay_minutes} minute delays between failures"
    )

    last_result = None
    for attempt in range(1, max_attempts + 1):
        print(f"\n{'=' * 72}")
        print(f"[attempt {attempt}/{max_attempts}]")
        print(f"{'=' * 72}")

        pipeline = CandidatePoolPipeline(use_mock=False)
        result, success = execute_mode(pipeline, mode)
        last_result = result

        if success:
            print(f"\nAttempt {attempt} succeeded")
            result["attempts"] = attempt
            result["retry_delays"] = (attempt - 1) * retry_delay_minutes
            return result

        print(f"\nAttempt {attempt} failed")
        if attempt < max_attempts and retry_delay_minutes > 0:
            print(f"Sleeping {retry_delay_minutes} minutes before retry...")
            time.sleep(retry_delay_minutes * 60)

    last_result["attempts"] = max_attempts
    last_result["retry_delays"] = (max_attempts - 1) * retry_delay_minutes
    last_result["final_failure"] = True
    return last_result


def main():
    args = parse_args()
    project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    log_path = setup_run_logging(project_root)

    default_attempts, default_delay = mode_retry_defaults(args.mode)
    result = run_with_retry(
        mode=args.mode,
        use_mock=args.mock,
        max_attempts=args.retry_attempts or default_attempts,
        retry_delay_minutes=args.retry_delay_minutes if args.retry_delay_minutes is not None else default_delay,
    )

    print("\n" + "=" * 72)
    print("Notification summary:")
    print("=" * 72)
    print(result.get("notification", "No notification"))

    if result.get("attempts", 1) > 1:
        print(f"\nAttempts: {result['attempts']}")
        print(f"Retry wait minutes: {result.get('retry_delays', 0)}")

    if result.get("final_failure"):
        print("\nFinal status: failed after all retries")

    print(f"\nRun log: {log_path}")
    return result


if __name__ == "__main__":
    outcome = main()
    sys.exit(0 if outcome["success"] else 1)
