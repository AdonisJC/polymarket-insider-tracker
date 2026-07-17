"""Read-only Maker observability projection for the current evidence generation.

The dashboard is deliberately downstream of the trading state machine.  It
never runs admission, mutates evidence, or attempts to repair data.  A short
in-process cache keeps repeated browser refreshes from turning operational
visibility into database load.
"""

from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any


ACTIVE_ORDER_STATUSES = (
    "PENDING", "RESTING", "PARTIAL", "CANCEL_PENDING", "ACK_UNKNOWN",
)


def connect_read_only(db_path: str) -> sqlite3.Connection:
    """Open SQLite in enforced read-only/query-only mode."""

    path = Path(db_path).resolve()
    conn = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


def _read_json(path: str) -> dict[str, Any] | None:
    try:
        value = json.loads(Path(path).read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return None
    return value if isinstance(value, dict) else None


def _float(value: Any, default: float = 0.0) -> float:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return default
    return result if math.isfinite(result) else default


def _env_float(name: str, default: float) -> float:
    return _float(os.getenv(name), default)


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def _json_object(value: Any) -> dict[str, Any]:
    try:
        decoded = json.loads(str(value or "{}"))
    except json.JSONDecodeError:
        return {}
    return decoded if isinstance(decoded, dict) else {}


class MakerDashboardService:
    """Build a bounded, evidence-partitioned Maker dashboard snapshot.

    The class name remains as a compatibility boundary for existing imports;
    the identity comes exclusively from the worker state and currently serves
    maker-condition-v5.
    """

    def __init__(self, db_path: str, maker_state: str, *, cache_seconds: float = 5.0):
        self.db_path = db_path
        self.maker_state = maker_state
        self.cache_seconds = max(0.0, float(cache_seconds))
        self._lock = threading.Lock()
        self._cached_at = 0.0
        self._cached: dict[str, Any] | None = None

    def snapshot(self, *, force: bool = False) -> dict[str, Any]:
        now = time.monotonic()
        with self._lock:
            if (
                not force and self._cached is not None
                and now - self._cached_at < self.cache_seconds
            ):
                return self._cached
            result = self._build()
            self._cached = result
            self._cached_at = time.monotonic()
            return result

    def _build(self) -> dict[str, Any]:
        started = time.perf_counter()
        state = _read_json(self.maker_state) or {}
        strategy = str(state.get("strategy_version") or "maker-condition-v5")
        evidence = str(state.get("evidence_version") or "")
        mode = str(state.get("mode") or "shadow")
        identity = (mode, strategy, evidence)
        if not evidence:
            return self._unavailable(state, "maker evidence identity is unavailable", started)

        try:
            conn = connect_read_only(self.db_path)
        except sqlite3.Error as exc:
            return self._unavailable(state, f"database read failed: {exc}", started)
        try:
            tables = {
                str(row[0])
                for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
            required = {
                "maker_order", "maker_fill", "maker_metric_snapshot",
                "maker_fill_markout", "maker_inventory_versioned", "admission_run",
                "maker_quote_intent", "maker_order_decision", "maker_execution_command",
                "maker_live_arm_reservation",
                "maker_markout_model_artifact",
            }
            missing = sorted(required - tables)
            if missing:
                return self._unavailable(
                    state, f"dashboard schema is incomplete: {', '.join(missing)}", started,
                )

            metrics = self._latest_metrics(conn, identity)
            orders = self._orders(conn, identity, state)
            markouts = self._markouts(conn, identity)
            episodes = self._episodes(conn, identity)
            admission = self._admission(
                conn, identity, metrics, markouts, episodes,
            )
            risk = self._risk(state, metrics)
            health = self._health(state)
            fills = self._fills(conn, identity)
            control = self._control(conn, identity)
            funnel = {
                "evaluated_tokens": int(state.get("tokens_evaluated") or 0),
                "planned_tokens": health["planned_token_count"],
                "active_tokens": orders["active_token_count"],
                "fills": fills["fill_count"],
                "closed_events": episodes["closed_count"],
            }
            return {
                "available": True,
                "generated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                "query_ms": round((time.perf_counter() - started) * 1000.0, 2),
                "identity": {
                    "mode": mode,
                    "strategy_version": strategy,
                    "evidence_version": evidence,
                    "evidence_generation": state.get("evidence_generation"),
                    "research_enabled": state.get("research_enabled"),
                    "markout_model_evidence_version": state.get(
                        "markout_model_evidence_version"
                    ),
                    "markout_model_artifact_id": state.get(
                        "markout_model_artifact_id"
                    ),
                },
                "worker": {
                    "running": bool(state.get("running")),
                    "last_cycle": state.get("last_cycle"),
                    "gate_status": state.get("gate_status") or "unknown",
                    "errors": int(state.get("errors") or 0),
                    "resting_count": int(state.get("resting_count") or 0),
                    "fills_recorded_cycle": int(state.get("fills_recorded") or 0),
                },
                "metrics": metrics,
                "orders": orders,
                "fills": fills,
                "risk": risk,
                "health": health,
                "funnel": funnel,
                "markouts": markouts,
                "episodes": episodes,
                "admission": admission,
                "control": control,
            }
        except sqlite3.Error as exc:
            return self._unavailable(state, f"dashboard query failed: {exc}", started)
        finally:
            conn.close()

    @staticmethod
    def _unavailable(
        state: dict[str, Any], reason: str, started: float,
    ) -> dict[str, Any]:
        return {
            "available": False,
            "reason": reason,
            "query_ms": round((time.perf_counter() - started) * 1000.0, 2),
            "worker": {
                "running": bool(state.get("running")),
                "gate_status": state.get("gate_status") or "unknown",
                "errors": int(state.get("errors") or 0),
            },
        }

    @staticmethod
    def _latest_metrics(
        conn: sqlite3.Connection, identity: tuple[str, str, str],
    ) -> dict[str, Any]:
        row = conn.execute(
            """SELECT observed_at,cash_reserved_usdc,inventory_value_usdc,
                      realized_pnl_usdc,unrealized_pnl_usdc,fee_usdc,rebate_usdc,
                      fill_count
                 FROM maker_metric_snapshot
                WHERE mode=? AND strategy_version=? AND data_quality_version=?
                ORDER BY observed_at DESC LIMIT 1""",
            identity,
        ).fetchone()
        if row is None:
            return {
                "observed_at": None, "cash_reserved_usdc": 0.0,
                "inventory_value_usdc": 0.0, "realized_pnl_usdc": 0.0,
                "unrealized_pnl_usdc": 0.0, "total_pnl_usdc": 0.0,
                "fee_usdc": 0.0, "rebate_usdc": 0.0, "fill_count": 0,
            }
        result = dict(row)
        result["total_pnl_usdc"] = (
            _float(result.get("realized_pnl_usdc"))
            + _float(result.get("unrealized_pnl_usdc"))
        )
        return result

    @staticmethod
    def _orders(
        conn: sqlite3.Connection,
        identity: tuple[str, str, str],
        state: dict[str, Any],
    ) -> dict[str, Any]:
        placeholders = ",".join("?" for _ in ACTIVE_ORDER_STATUSES)
        rows = conn.execute(
            f"""SELECT o.order_id,o.market_id,o.token_id,o.side,o.price,o.size,
                       o.filled_size,o.queue_ahead,o.status,o.created_at,o.updated_at,
                       COALESCE(m.question,'') question,
                       COALESCE(t.outcome_label,'') outcome_label
                  FROM maker_order o
             LEFT JOIN market_registry m ON m.market_id=o.market_id
             LEFT JOIN market_registry_token t
                    ON t.market_id=o.market_id AND t.token_id=o.token_id
                 WHERE o.mode=? AND o.strategy_version=? AND o.data_quality_version=?
                   AND o.status IN ({placeholders})
              ORDER BY o.updated_at DESC,o.order_id
                 LIMIT 100""",
            (*identity, *ACTIVE_ORDER_STATUSES),
        ).fetchall()
        details = {
            str(row.get("token_id")): row
            for row in state.get("details", [])
            if isinstance(row, dict) and row.get("token_id")
        }
        active = []
        status_counts: Counter[str] = Counter()
        side_counts: Counter[str] = Counter()
        for row in rows:
            item = dict(row)
            detail = details.get(str(item["token_id"]), {})
            item.update({
                "market_phase": detail.get("market_phase"),
                "condition_risk_after": detail.get("condition_risk_after"),
                "order_purposes": detail.get("order_purposes") or [],
                "economics_score": detail.get("economics_score"),
                "expected_net_ev_lcb_usdc": detail.get("expected_net_ev_lcb_usdc"),
            })
            active.append(item)
            status_counts[str(item["status"])] += 1
            side_counts[str(item["side"])] += 1
        return {
            "active_count": len(active),
            "active_token_count": len({str(row["token_id"]) for row in active}),
            "status_counts": dict(sorted(status_counts.items())),
            "side_counts": dict(sorted(side_counts.items())),
            "active": active,
        }

    @staticmethod
    def _fills(
        conn: sqlite3.Connection, identity: tuple[str, str, str],
    ) -> dict[str, Any]:
        counts = conn.execute(
            """SELECT COUNT(*) fill_count,
                      COALESCE(SUM(CASE WHEN side='BUY' THEN 1 ELSE 0 END),0) buy_count,
                      COALESCE(SUM(CASE WHEN side='SELL' THEN 1 ELSE 0 END),0) sell_count,
                      COALESCE(SUM(fee_usdc),0) fee_usdc,
                      COALESCE(SUM(rebate_usdc),0) rebate_usdc
                 FROM maker_fill
                WHERE mode=? AND strategy_version=? AND data_quality_version=?""",
            identity,
        ).fetchone()
        rows = conn.execute(
            """SELECT f.fill_id,f.market_id,f.token_id,f.side,f.price,f.size,
                      f.fee_usdc,f.rebate_usdc,f.occurred_at,
                      COALESCE(m.question,'') question,
                      COALESCE(t.outcome_label,'') outcome_label
                 FROM maker_fill f
            LEFT JOIN market_registry m ON m.market_id=f.market_id
            LEFT JOIN market_registry_token t
                   ON t.market_id=f.market_id AND t.token_id=f.token_id
                WHERE f.mode=? AND f.strategy_version=? AND f.data_quality_version=?
             ORDER BY f.occurred_at DESC LIMIT 20""",
            identity,
        ).fetchall()
        result = dict(counts) if counts else {}
        result["recent"] = [dict(row) for row in rows]
        return result

    @staticmethod
    def _control(
        conn: sqlite3.Connection, identity: tuple[str, str, str],
    ) -> dict[str, Any]:
        counts = conn.execute(
            """SELECT action,COUNT(*) count
                 FROM maker_order_decision
                WHERE mode=? AND strategy_version=? AND evidence_version=?
             GROUP BY action ORDER BY action""",
            identity,
        ).fetchall()
        commands = conn.execute(
            """SELECT status,COUNT(*) count
                 FROM maker_execution_command c
                 JOIN maker_order_decision d ON d.decision_id=c.decision_id
                WHERE d.mode=? AND d.strategy_version=? AND d.evidence_version=?
             GROUP BY status ORDER BY status""",
            identity,
        ).fetchall()
        recent = conn.execute(
            """SELECT d.decision_id,d.order_id,d.action,d.reason,d.observed_at,
                      d.keep_value_lcb,d.replacement_value_lcb,
                      d.replacement_advantage_lcb,c.command_type,c.status command_status
                 FROM maker_order_decision d
            LEFT JOIN maker_execution_command c ON c.decision_id=d.decision_id
                WHERE d.mode=? AND d.strategy_version=? AND d.evidence_version=?
             ORDER BY d.observed_at DESC,d.decision_id DESC LIMIT 30""",
            identity,
        ).fetchall()
        command_counts = {str(row["status"]): int(row["count"]) for row in commands}
        unresolved = sum(
            command_counts.get(status, 0)
            for status in ("PENDING", "DISPATCHING", "UNKNOWN")
        )
        return {
            "decision_counts": {
                str(row["action"]): int(row["count"]) for row in counts
            },
            "command_counts": command_counts,
            "unresolved_command_count": unresolved,
            "recent": [dict(row) for row in recent],
        }

    @staticmethod
    def _markouts(
        conn: sqlite3.Connection, identity: tuple[str, str, str],
    ) -> dict[str, Any]:
        rows = conn.execute(
            """SELECT horizon_seconds,COUNT(*) projected_count,
                      SUM(CASE WHEN feed_complete=1 THEN 1 ELSE 0 END) complete_count,
                      SUM(CASE WHEN feed_complete=0 THEN 1 ELSE 0 END) censored_count,
                      AVG(CASE WHEN feed_complete=1 THEN signed_markout END) mean_signed_markout,
                      AVG(CASE WHEN feed_complete=1 AND side='BUY' THEN signed_markout END) buy_mean,
                      AVG(CASE WHEN feed_complete=1 AND side='SELL' THEN signed_markout END) sell_mean
                 FROM maker_fill_markout
                WHERE mode=? AND strategy_version=? AND data_quality_version=?
             GROUP BY horizon_seconds ORDER BY horizon_seconds""",
            identity,
        ).fetchall()
        horizons = []
        by_horizon = {}
        for row in rows:
            item = dict(row)
            item["complete_ratio"] = int(item["complete_count"] or 0) / max(
                1, int(item["projected_count"] or 0),
            )
            horizons.append(item)
            by_horizon[int(item["horizon_seconds"])] = item

        cutoff = (
            datetime.now(timezone.utc) - timedelta(seconds=75)
        ).isoformat().replace("+00:00", "Z")
        mature = int(conn.execute(
            """SELECT COUNT(*) FROM maker_fill
                WHERE mode=? AND strategy_version=? AND data_quality_version=?
                  AND occurred_at<=?""",
            (*identity, cutoff),
        ).fetchone()[0])
        sixty = by_horizon.get(60, {})
        projected = int(sixty.get("projected_count") or 0)
        complete = int(sixty.get("complete_count") or 0)
        censored = int(sixty.get("censored_count") or 0)
        return {
            "mature_fill_count": mature,
            "coverage_60s": projected / max(1, mature),
            "complete_60s": complete / max(1, mature),
            "censored_60s": censored / max(1, mature),
            "horizons": horizons,
        }

    @staticmethod
    def _episodes(
        conn: sqlite3.Connection, identity: tuple[str, str, str],
    ) -> dict[str, Any]:
        fill_rows = conn.execute(
            """SELECT market_id,token_id,MIN(occurred_at) first_at,
                      COUNT(*) fill_count,SUM(size) filled_shares
                 FROM maker_fill
                WHERE mode=? AND strategy_version=? AND data_quality_version=?
             GROUP BY market_id,token_id""",
            identity,
        ).fetchall()
        inventory_rows = conn.execute(
            """SELECT token_id,shares,realized_pnl_usdc
                 FROM maker_inventory_versioned
                WHERE mode=? AND strategy_version=? AND data_quality_version=?""",
            identity,
        ).fetchall()
        registry_rows = conn.execute(
            """SELECT t.token_id,t.market_id,m.event_id,m.question
                 FROM market_registry_token t
                 JOIN market_registry m ON m.market_id=t.market_id""",
        ).fetchall()
        placeholders = ",".join("?" for _ in ACTIVE_ORDER_STATUSES)
        active_markets = {
            str(row[0])
            for row in conn.execute(
                f"""SELECT DISTINCT market_id FROM maker_order
                      WHERE mode=? AND strategy_version=? AND data_quality_version=?
                        AND status IN ({placeholders})""",
                (*identity, *ACTIVE_ORDER_STATUSES),
            ).fetchall()
        }
        registry = {
            str(row["token_id"]): {
                "market_id": str(row["market_id"]),
                "event_id": str(row["event_id"] or row["market_id"]),
                "question": str(row["question"] or ""),
            }
            for row in registry_rows
        }
        inventory = {
            str(row["token_id"]): (
                _float(row["shares"]), _float(row["realized_pnl_usdc"]),
            )
            for row in inventory_rows
        }
        grouped: dict[str, dict[str, Any]] = {}
        for row in fill_rows:
            token = str(row["token_id"])
            market = str(row["market_id"])
            registered = registry.get(token, {
                "market_id": market, "event_id": market, "question": "",
            })
            shares, realized = inventory.get(token, (0.0, 0.0))
            event_id = str(registered["event_id"])
            episode = grouped.setdefault(event_id, {
                "event_id": event_id,
                "first_at": str(row["first_at"]),
                "fill_count": 0,
                "realized_pnl_usdc": 0.0,
                "open_shares": 0.0,
                "markets": set(),
                "questions": set(),
            })
            episode["first_at"] = min(episode["first_at"], str(row["first_at"]))
            episode["fill_count"] += int(row["fill_count"])
            episode["realized_pnl_usdc"] += realized
            episode["open_shares"] += abs(shares)
            episode["markets"].add(str(registered["market_id"]))
            if registered["question"]:
                episode["questions"].add(str(registered["question"]))
        episodes = []
        for episode in grouped.values():
            markets = sorted(episode.pop("markets"))
            questions = sorted(episode.pop("questions"))
            episode["market_count"] = len(markets)
            episode["question"] = questions[0] if questions else ""
            episode["closed"] = (
                episode["open_shares"] <= 1e-9
                and not set(markets).intersection(active_markets)
            )
            episodes.append(episode)
        episodes.sort(key=lambda row: (str(row["first_at"]), str(row["event_id"])))
        closed = [row for row in episodes if row["closed"]]
        return {
            "total_count": len(episodes),
            "closed_count": len(closed),
            "open_count": len(episodes) - len(closed),
            "closed_realized_pnl_usdc": sum(
                _float(row["realized_pnl_usdc"]) for row in closed
            ),
            "recent": list(reversed(episodes[-20:])),
        }

    @staticmethod
    def _risk(state: dict[str, Any], metrics: dict[str, Any]) -> dict[str, Any]:
        conditions: dict[str, dict[str, Any]] = {}
        for detail in state.get("details", []):
            if not isinstance(detail, dict) or not detail.get("market_id"):
                continue
            if "condition_risk_after" not in detail:
                continue
            market_id = str(detail["market_id"])
            current = conditions.setdefault(market_id, {
                "market_id": market_id,
                "phase": detail.get("market_phase") or "unknown",
                "safe_cutoff": detail.get("safe_cutoff"),
                "risk_before_usdc": _float(detail.get("condition_risk_before")),
                "risk_after_usdc": _float(detail.get("condition_risk_after")),
                "limit_usdc": _float(detail.get("condition_loss_limit_usdc"), 10.0),
                "complete_set_edge": detail.get("complete_set_bid_edge"),
                "tokens": [],
                "purposes": set(),
            })
            current["risk_before_usdc"] = max(
                current["risk_before_usdc"], _float(detail.get("condition_risk_before")),
            )
            current["risk_after_usdc"] = max(
                current["risk_after_usdc"], _float(detail.get("condition_risk_after")),
            )
            if detail.get("token_id"):
                current["tokens"].append(str(detail["token_id"]))
            current["purposes"].update(
                str(value) for value in detail.get("order_purposes", []) if value
            )
        rows = []
        for condition in conditions.values():
            condition["tokens"] = sorted(set(condition["tokens"]))
            condition["purposes"] = sorted(condition["purposes"])
            rows.append(condition)
        rows.sort(key=lambda row: (-row["risk_after_usdc"], row["market_id"]))
        portfolio = sum(_float(row["risk_after_usdc"]) for row in rows)
        portfolio_limit = _env_float(
            "POLYMARKET_CORE_MAKER_MAX_PORTFOLIO_WORST_LOSS_USDC", 40.0,
        )
        gross_limit = _env_float("POLYMARKET_CORE_MAKER_MAX_TOTAL_EXPOSURE_USDC", 100.0)
        return {
            "portfolio_worst_case_loss_usdc": portfolio,
            "portfolio_limit_usdc": portfolio_limit,
            "portfolio_utilization": portfolio / max(portfolio_limit, 1e-9),
            "cash_reserved_usdc": _float(metrics.get("cash_reserved_usdc")),
            "inventory_value_usdc": _float(metrics.get("inventory_value_usdc")),
            "gross_limit_usdc": gross_limit,
            "gross_utilization": (
                _float(metrics.get("cash_reserved_usdc"))
                + _float(metrics.get("inventory_value_usdc"))
            ) / max(gross_limit, 1e-9),
            "conditions": rows,
        }

    @staticmethod
    def _health(state: dict[str, Any]) -> dict[str, Any]:
        reasons: Counter[str] = Counter()
        phases: Counter[str] = Counter()
        planned_tokens: set[str] = set()
        for detail in state.get("details", []):
            if not isinstance(detail, dict):
                continue
            reason = str(detail.get("reason") or "quote_ready")
            reasons[reason] += 1
            if detail.get("token_id"):
                planned_tokens.add(str(detail["token_id"]))
            if detail.get("market_phase"):
                phases[str(detail["market_phase"])] += 1
        return {
            "reason_counts": dict(reasons.most_common()),
            "phase_counts": dict(sorted(phases.items())),
            "planned_token_count": len(planned_tokens),
        }

    @staticmethod
    def _admission(
        conn: sqlite3.Connection,
        identity: tuple[str, str, str],
        metrics: dict[str, Any],
        markouts: dict[str, Any],
        episodes: dict[str, Any],
    ) -> dict[str, Any]:
        mode, strategy, evidence = identity
        feature = f"maker-forward-event-v5:{evidence}"
        row = conn.execute(
            """SELECT passed,period_start,period_end,report_json,created_at,expires_at
                 FROM admission_run
                WHERE mode=? AND model_version=? AND feature_version=?
                ORDER BY created_at DESC LIMIT 1""",
            (mode, strategy, feature),
        ).fetchone()
        report = _json_object(row["report_json"]) if row else {}
        thresholds = {
            "days": _env_float("POLYMARKET_CORE_MAKER_MIN_ADMISSION_DAYS", 28.0),
            "fills": _env_int("POLYMARKET_CORE_MAKER_MIN_ADMISSION_FILLS", 500),
            "closed_events": _env_int("POLYMARKET_CORE_MAKER_MIN_CLOSED_EVENTS", 50),
            "markout_coverage": 0.99,
            "markout_complete": 0.90,
            "max_censored": _env_float("POLYMARKET_CORE_MAX_CENSORED_RATIO", 0.01),
            "max_drawdown_usdc": _env_float(
                "POLYMARKET_CORE_MAKER_MAX_DRAWDOWN_USDC", 25.0,
            ),
        }
        current = {
            "days": _float(report.get("days")),
            "complete_evidence_exposure_days": _float(
                report.get("complete_evidence_exposure_days"),
            ),
            "fills": int(metrics.get("fill_count") or 0),
            "closed_events": int(episodes.get("closed_count") or 0),
            "markout_coverage": _float(markouts.get("coverage_60s")),
            "markout_complete": _float(markouts.get("complete_60s")),
            "markout_censored": _float(markouts.get("censored_60s")),
            "total_pnl_usdc": _float(metrics.get("total_pnl_usdc")),
            "daily_pnl_lcb95_usdc": report.get("daily_pnl_lcb95_usdc"),
            "event_mean_lcb95_usdc": report.get("formal_event_mean_lcb95_usdc"),
            "leave_best_out_pnl_usdc": _float(
                report.get("formal_event_leave_best_out_pnl_usdc"),
            ),
            "max_drawdown_usdc": _float(report.get("max_drawdown_usdc")),
            "gap_censored_order_ratio": _float(report.get("gap_censored_order_ratio")),
        }
        gates = [
            MakerDashboardService._gate("evidence_days", "完整证据暴露", current["complete_evidence_exposure_days"], thresholds["days"], ">="),
            MakerDashboardService._gate("fills", "有效成交", current["fills"], thresholds["fills"], ">="),
            MakerDashboardService._gate("closed_events", "独立关闭事件", current["closed_events"], thresholds["closed_events"], ">="),
            MakerDashboardService._gate("markout_coverage", "60秒 Markout 覆盖", current["markout_coverage"], thresholds["markout_coverage"], ">="),
            MakerDashboardService._gate("markout_complete", "60秒健康 Markout", current["markout_complete"], thresholds["markout_complete"], ">="),
            MakerDashboardService._gate("markout_censored", "60秒删失率", current["markout_censored"], thresholds["max_censored"], "<="),
            MakerDashboardService._gate("gap_censored", "订单数据缺口率", current["gap_censored_order_ratio"], thresholds["max_censored"], "<="),
            MakerDashboardService._gate("pnl", "净 MTM PnL", current["total_pnl_usdc"], 0.0, ">"),
            MakerDashboardService._gate("daily_lcb", "日收益 95% 下界", current["daily_pnl_lcb95_usdc"], 0.0, ">"),
            MakerDashboardService._gate("event_lcb", "事件收益 95% 下界", current["event_mean_lcb95_usdc"], 0.0, ">"),
            MakerDashboardService._gate("leave_best_out", "删除最大赢家后 PnL", current["leave_best_out_pnl_usdc"], 0.0, ">"),
            MakerDashboardService._gate("drawdown", "最大回撤", current["max_drawdown_usdc"], thresholds["max_drawdown_usdc"], "<="),
        ]
        return {
            "passed": bool(row["passed"]) if row else False,
            "official_created_at": row["created_at"] if row else None,
            "official_expires_at": row["expires_at"] if row else None,
            "period_start": row["period_start"] if row else None,
            "period_end": row["period_end"] if row else None,
            "thresholds": thresholds,
            "current": current,
            "gates": gates,
            "reasons": list(report.get("reasons") or ["尚无正式 v5 Admission 快照"]),
            "formal_event_endpoint": report.get("formal_event_endpoint", thresholds["closed_events"]),
        }

    @staticmethod
    def _gate(
        key: str, label: str, value: Any, target: float | int, operator: str,
    ) -> dict[str, Any]:
        numeric = None if value is None else _float(value)
        if numeric is None:
            passed = False
            progress = 0.0
        elif operator == ">=":
            passed = numeric >= float(target)
            progress = numeric / max(float(target), 1e-9)
        elif operator == ">":
            passed = numeric > float(target)
            progress = 1.0 if passed else 0.0
        else:
            passed = numeric <= float(target)
            progress = 1.0 if passed else max(0.0, float(target) / max(numeric, 1e-9))
        return {
            "key": key, "label": label, "value": value, "target": target,
            "operator": operator, "passed": passed,
            "progress": min(1.0, max(0.0, progress)),
        }


# Backward-compatible import name for external scripts deployed with the v4
# dashboard.  It is an alias, not a second implementation.
MakerV4DashboardService = MakerDashboardService
