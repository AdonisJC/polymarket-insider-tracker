"""Statistical forward-admission gate for the maker strategy."""

from __future__ import annotations

from datetime import datetime, timedelta
import math
import random
import statistics
from typing import Any

from .config import CoreConfig
from .contracts import iso_utc, stable_id, stable_json, utc_now
from .database import TradingCoreDB


class MakerAdmissionService:
    def __init__(self, db: TradingCoreDB, config: CoreConfig):
        self.db = db
        self.config = config

    def run(self) -> dict[str, Any]:
        now = utc_now()
        conn = self.db.connect()
        try:
            rows = conn.execute(
                """SELECT observed_at,realized_pnl_usdc+unrealized_pnl_usdc AS pnl,fill_count
                     FROM maker_metric_snapshot
                    WHERE mode='shadow' AND strategy_version=? AND data_quality_version=?
                    ORDER BY observed_at""",
                (
                    self.config.maker_strategy_version, self.config.maker_evidence_version,
                ),
            ).fetchall()
            observations = conn.execute(
                """SELECT observed_at,state,complete FROM maker_evidence_observation
                     WHERE mode='shadow' AND strategy_version=? AND data_quality_version=?
                     ORDER BY observed_at""",
                (self.config.maker_strategy_version, self.config.maker_evidence_version),
            ).fetchall()
            gap_count = int(conn.execute(
                """SELECT COUNT(DISTINCT e.order_id)
                     FROM maker_order_event e
                     JOIN maker_order o ON o.order_id=e.order_id
                    WHERE o.mode='shadow' AND o.strategy_version=?
                      AND o.data_quality_version=? AND e.reason='token market feed gap'""",
                (self.config.maker_strategy_version, self.config.maker_evidence_version),
            ).fetchone()[0])
            total_order_count = int(conn.execute(
                """SELECT COUNT(*) FROM maker_order
                    WHERE mode='shadow' AND strategy_version=? AND data_quality_version=?""",
                (self.config.maker_strategy_version, self.config.maker_evidence_version),
            ).fetchone()[0])
            fill_rows = conn.execute(
                """SELECT market_id,token_id,MIN(occurred_at) AS first_at,
                          COUNT(*) AS fill_count
                     FROM maker_fill
                    WHERE mode='shadow' AND strategy_version=? AND data_quality_version=?
                    GROUP BY market_id,token_id""",
                (self.config.maker_strategy_version, self.config.maker_evidence_version),
            ).fetchall()
            mature_fill_ids = {
                str(row[0])
                for row in conn.execute(
                    """SELECT fill_id FROM maker_fill
                        WHERE mode='shadow' AND strategy_version=? AND data_quality_version=?
                          AND occurred_at<=?""",
                    (
                        self.config.maker_strategy_version,
                        self.config.maker_evidence_version,
                        iso_utc(now - timedelta(seconds=75)),
                    ),
                ).fetchall()
            }
            markout_rows = conn.execute(
                """SELECT fill_id,feed_complete FROM maker_fill_markout
                    WHERE mode='shadow' AND strategy_version=? AND data_quality_version=?
                      AND horizon_seconds=60 AND projector_version='actual-fill-markout-v1'""",
                (self.config.maker_strategy_version, self.config.maker_evidence_version),
            ).fetchall()
            registry_rows = conn.execute(
                """SELECT t.token_id,t.market_id,m.event_id
                     FROM market_registry_token t
                     JOIN market_registry m ON m.market_id=t.market_id""",
            ).fetchall()
            inventory_rows = conn.execute(
                """SELECT token_id,shares,realized_pnl_usdc
                     FROM maker_inventory_versioned
                    WHERE mode='shadow' AND strategy_version=? AND data_quality_version=?""",
                (self.config.maker_strategy_version, self.config.maker_evidence_version),
            ).fetchall()
            active_markets = {
                str(row[0])
                for row in conn.execute(
                    """SELECT DISTINCT market_id FROM maker_order
                        WHERE mode='shadow' AND strategy_version=? AND data_quality_version=?
                          AND status IN ('PENDING','RESTING','PARTIAL','CANCEL_PENDING','ACK_UNKNOWN')""",
                    (self.config.maker_strategy_version, self.config.maker_evidence_version),
                ).fetchall()
            }
            research_order_count = int(conn.execute(
                """SELECT COUNT(*)
                     FROM maker_order o
                     JOIN maker_quote_intent i
                       ON i.revision_id=json_extract(o.metadata_json,'$.quote_intent_revision_id')
                    WHERE o.mode='shadow' AND o.strategy_version=?
                      AND o.data_quality_version=? AND i.purpose='RESEARCH_ENTRY'""",
                (self.config.maker_strategy_version, self.config.maker_evidence_version),
            ).fetchone()[0])
        finally:
            conn.close()
        registry = {
            str(row["token_id"]): (
                str(row["market_id"]), str(row["event_id"] or row["market_id"]),
            )
            for row in registry_rows
        }
        inventory = {
            str(row["token_id"]): (
                float(row["shares"]), float(row["realized_pnl_usdc"]),
            )
            for row in inventory_rows
        }
        episodes: dict[str, dict[str, Any]] = {}
        for row in fill_rows:
            token_id = str(row["token_id"])
            market_id = str(row["market_id"])
            registered_market, event_id = registry.get(
                token_id, (market_id, market_id),
            )
            shares, realized = inventory.get(token_id, (0.0, 0.0))
            episode = episodes.setdefault(event_id, {
                "event_id": event_id,
                "first_at": str(row["first_at"]),
                "realized_pnl_usdc": 0.0,
                "open_shares": 0.0,
                "fill_count": 0,
                "markets": set(),
            })
            episode["first_at"] = min(episode["first_at"], str(row["first_at"]))
            episode["realized_pnl_usdc"] += realized
            episode["open_shares"] += abs(shares)
            episode["fill_count"] += int(row["fill_count"])
            episode["markets"].add(registered_market)
        closed_episodes = sorted(
            (
                episode for episode in episodes.values()
                if episode["open_shares"] <= 1e-9
                and not episode["markets"].intersection(active_markets)
            ),
            key=lambda episode: (episode["first_at"], episode["event_id"]),
        )
        projected_markouts = {
            str(row["fill_id"]): bool(row["feed_complete"])
            for row in markout_rows
            if str(row["fill_id"]) in mature_fill_ids
        }
        mature_markout_count = len(mature_fill_ids)
        complete_markout_count = sum(projected_markouts.values())
        censored_markout_count = sum(not complete for complete in projected_markouts.values())
        markout_coverage_ratio = len(projected_markouts) / max(1, mature_markout_count)
        markout_complete_ratio = complete_markout_count / max(1, mature_markout_count)
        markout_censored_ratio = censored_markout_count / max(1, mature_markout_count)
        if not rows:
            return self._publish(False, now, now, 0, {
                "strategy_version": self.config.maker_strategy_version,
                "data_quality_version": self.config.maker_data_quality_version,
                "evidence_version": self.config.maker_evidence_version,
                "evidence_profile": self.config.maker_evidence_profile,
                "gap_censored_order_count": gap_count,
                "gap_censored_order_ratio": gap_count / max(1, total_order_count),
                "research_order_count": research_order_count,
                "mature_fill_markout_count": mature_markout_count,
                "markout_60s_complete_ratio": markout_complete_ratio,
                "reasons": ["no shadow maker metrics"],
            })
        first = rows[0]
        last = rows[-1]
        start = datetime.fromisoformat(str(first["observed_at"]).replace("Z", "+00:00"))
        end = datetime.fromisoformat(str(last["observed_at"]).replace("Z", "+00:00"))
        days = max(0.0, (end - start).total_seconds() / 86400.0)
        # Metric rows are already partitioned by the exact evidence profile;
        # the first cycle must not disappear into a synthetic baseline.
        baseline_pnl = 0.0
        fill_count = max(0, int(last["fill_count"]))
        daily_last: dict[str, float] = {}
        equity_curve: list[float] = [0.0]
        for row in rows:
            day = str(row["observed_at"])[:10]
            daily_last[day] = float(row["pnl"]) - baseline_pnl
            equity_curve.append(float(row["pnl"]) - baseline_pnl)
        # Missing calendar days are zero-PnL days, not removable observations.
        # Carry the last cumulative value forward so sparse operation cannot
        # inflate the daily mean or its confidence bound.
        daily_values: list[float] = []
        day = start.date()
        final_day = end.date()
        carried = 0.0
        while day <= final_day:
            key = day.isoformat()
            if key in daily_last:
                carried = daily_last[key]
            daily_values.append(carried)
            day += timedelta(days=1)
        daily_changes = [
            daily_values[0],
            *(daily_values[i] - daily_values[i - 1] for i in range(1, len(daily_values))),
        ]
        mean = statistics.fmean(daily_changes) if daily_changes else 0.0
        stderr = (
            statistics.stdev(daily_changes) / math.sqrt(len(daily_changes))
            if len(daily_changes) >= 2 else math.inf
        )
        mean_lcb = mean - 1.6448536269514722 * stderr
        peak = -math.inf
        max_drawdown = 0.0
        for value in equity_curve:
            peak = max(peak, value)
            max_drawdown = max(max_drawdown, peak - value)
        total_pnl = float(last["pnl"]) - baseline_pnl
        # The formal event test is frozen at the first predeclared batch.  It
        # cannot be retried after every new winner until it happens to pass.
        # A failed batch requires a new strategy/evidence generation.
        formal_episodes = closed_episodes[: self.config.maker_min_closed_events]
        event_pnls = [float(row["realized_pnl_usdc"]) for row in formal_episodes]
        event_mean = statistics.fmean(event_pnls) if event_pnls else 0.0
        event_mean_lcb = self._block_bootstrap_mean_lcb(event_pnls)
        leave_best_out_pnl = (
            sum(event_pnls) - max(event_pnls) if event_pnls else 0.0
        )
        complete_days = {
            str(row["observed_at"])[:10]
            for row in observations
            if int(row["complete"])
            and str(row["observed_at"]) >= str(first["observed_at"])
            and str(row["observed_at"]) <= str(last["observed_at"])
        }
        complete_exposure_seconds = 0.0
        previous_at = None
        previous_complete = False
        maximum_observation_gap = max(
            15.0,
            float(self.config.maker_requote_interval_seconds) * 3.0,
        )
        for row in observations:
            observed_at = datetime.fromisoformat(
                str(row["observed_at"]).replace("Z", "+00:00")
            )
            if observed_at < start or observed_at > end:
                continue
            complete = bool(row["complete"])
            if previous_at is not None and previous_complete and complete:
                elapsed = (observed_at - previous_at).total_seconds()
                if 0 <= elapsed <= maximum_observation_gap:
                    complete_exposure_seconds += elapsed
            previous_at = observed_at
            previous_complete = complete
        complete_exposure_days = complete_exposure_seconds / 86400.0
        gap_censored_ratio = gap_count / max(1, total_order_count)
        reasons = []
        if research_order_count:
            reasons.append(
                "research cohort is not production-admissible; freeze the model and start a clean evidence generation"
            )
        if days < self.config.maker_min_admission_days:
            reasons.append(f"shadow days {days:.1f} < {self.config.maker_min_admission_days}")
        if fill_count < self.config.maker_min_admission_fills:
            reasons.append(f"fills {fill_count} < {self.config.maker_min_admission_fills}")
        if markout_coverage_ratio < 0.99:
            reasons.append(
                f"actual-fill 60s markout coverage {markout_coverage_ratio:.4f} < 0.9900"
            )
        if markout_complete_ratio < 0.90:
            reasons.append(
                f"healthy actual-fill 60s markout ratio {markout_complete_ratio:.4f} < 0.9000"
            )
        if markout_censored_ratio > self.config.max_censored_ratio:
            reasons.append(
                f"actual-fill 60s censored ratio {markout_censored_ratio:.4f} exceeds "
                f"{self.config.max_censored_ratio:.4f}"
            )
        if len(closed_episodes) < self.config.maker_min_closed_events:
            reasons.append(
                f"closed independent events {len(closed_episodes)} < "
                f"{self.config.maker_min_closed_events}"
            )
        if not math.isfinite(event_mean_lcb) or event_mean_lcb <= 0:
            reasons.append("event-level block-bootstrap 95% mean PnL lower bound is not positive")
        if leave_best_out_pnl <= 0:
            reasons.append("formal event PnL is not positive after removing the largest winner")
        if complete_exposure_days < self.config.maker_min_admission_days:
            reasons.append(
                f"complete evidence exposure days {complete_exposure_days:.1f} < "
                f"{self.config.maker_min_admission_days}"
            )
        if gap_censored_ratio > self.config.max_censored_ratio:
            reasons.append(
                f"gap-censored order ratio {gap_censored_ratio:.4f} exceeds "
                f"{self.config.max_censored_ratio:.4f}"
            )
        if total_pnl <= 0:
            reasons.append("net mark-to-market PnL is not positive")
        if not math.isfinite(mean_lcb) or mean_lcb <= 0:
            reasons.append("one-sided 95% lower bound of daily PnL is not positive")
        if max_drawdown > self.config.maker_max_drawdown_usdc:
            reasons.append("drawdown exceeds configured maker limit")
        report = {
            "days": days, "fill_count": fill_count, "total_pnl_usdc": total_pnl,
            "strategy_version": self.config.maker_strategy_version,
            "data_quality_version": self.config.maker_data_quality_version,
            "evidence_version": self.config.maker_evidence_version,
            "evidence_profile": self.config.maker_evidence_profile,
            "complete_evidence_days": len(complete_days),
            "complete_evidence_exposure_days": complete_exposure_days,
            "gap_censored_order_count": gap_count,
            "research_order_count": research_order_count,
            "gap_censored_order_ratio": gap_censored_ratio,
            "mature_fill_markout_count": mature_markout_count,
            "markout_60s_projected_count": len(projected_markouts),
            "markout_60s_complete_count": complete_markout_count,
            "markout_60s_censored_count": censored_markout_count,
            "markout_60s_coverage_ratio": markout_coverage_ratio,
            "markout_60s_complete_ratio": markout_complete_ratio,
            "markout_60s_censored_ratio": markout_censored_ratio,
            "daily_pnl_mean_usdc": mean,
            "daily_pnl_lcb95_usdc": mean_lcb if math.isfinite(mean_lcb) else None,
            "closed_independent_event_count": len(closed_episodes),
            "formal_event_sample_size": len(formal_episodes),
            "formal_event_endpoint": self.config.maker_min_closed_events,
            "formal_event_pnl_usdc": sum(event_pnls),
            "formal_event_mean_pnl_usdc": event_mean,
            "formal_event_mean_lcb95_usdc": (
                event_mean_lcb if math.isfinite(event_mean_lcb) else None
            ),
            "formal_event_leave_best_out_pnl_usdc": leave_best_out_pnl,
            "max_drawdown_usdc": max_drawdown, "reasons": reasons,
        }
        return self._publish(not reasons, start, end, fill_count, report)

    @staticmethod
    def _block_bootstrap_mean_lcb(values: list[float]) -> float:
        """Deterministic 5th percentile circular-block bootstrap mean."""
        if len(values) < 2:
            return -math.inf
        sample_count = len(values)
        block_size = max(1, int(math.sqrt(sample_count)))
        rng = random.Random(0x504F4C59 + sample_count)
        means: list[float] = []
        for _ in range(4000):
            sample: list[float] = []
            while len(sample) < sample_count:
                start = rng.randrange(sample_count)
                sample.extend(
                    values[(start + offset) % sample_count]
                    for offset in range(block_size)
                )
            means.append(statistics.fmean(sample[:sample_count]))
        means.sort()
        return means[max(0, int(0.05 * len(means)) - 1)]

    def _publish(self, passed, start, end, count, report):
        now = utc_now()
        admission_id = stable_id(
            "maker_admission", {"strategy": self.config.maker_strategy_version, "at": iso_utc(now), "report": report}
        )
        with self.db.transaction() as conn:
            conn.execute(
                """INSERT INTO admission_run(
                       admission_id,model_version,feature_version,mode,period_start,period_end,
                       root_position_count,passed,report_json,created_at,expires_at
                   ) VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    admission_id, self.config.maker_strategy_version,
                    f"maker-forward-event-v5:{self.config.maker_evidence_version}", "shadow",
                    iso_utc(start), iso_utc(end), int(count), int(bool(passed)), stable_json(report),
                    iso_utc(now), iso_utc(now + timedelta(hours=24)),
                ),
            )
        return {"admission_id": admission_id, "passed": bool(passed), **report}
