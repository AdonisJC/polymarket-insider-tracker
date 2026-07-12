"""Statistical forward-admission gate for the maker strategy."""

from __future__ import annotations

from datetime import datetime, timedelta
import math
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
        finally:
            conn.close()
        now = utc_now()
        if not rows:
            return self._publish(False, now, now, 0, {
                "strategy_version": self.config.maker_strategy_version,
                "data_quality_version": self.config.maker_data_quality_version,
                "evidence_version": self.config.maker_evidence_version,
                "evidence_profile": self.config.maker_evidence_profile,
                "gap_censored_order_count": gap_count,
                "gap_censored_order_ratio": gap_count / max(1, total_order_count),
                "reasons": ["no shadow maker metrics"],
            })
        first = rows[0]
        last = rows[-1]
        start = datetime.fromisoformat(str(first["observed_at"]).replace("Z", "+00:00"))
        end = datetime.fromisoformat(str(last["observed_at"]).replace("Z", "+00:00"))
        days = max(0.0, (end - start).total_seconds() / 86400.0)
        baseline_pnl = float(first["pnl"])
        baseline_fills = int(first["fill_count"])
        fill_count = max(0, int(last["fill_count"]) - baseline_fills)
        daily_last: dict[str, float] = {}
        equity_curve: list[float] = []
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
        daily_changes = [daily_values[i] - daily_values[i - 1] for i in range(1, len(daily_values))]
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
        if days < self.config.maker_min_admission_days:
            reasons.append(f"shadow days {days:.1f} < {self.config.maker_min_admission_days}")
        if fill_count < self.config.maker_min_admission_fills:
            reasons.append(f"fills {fill_count} < {self.config.maker_min_admission_fills}")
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
            "gap_censored_order_ratio": gap_censored_ratio,
            "daily_pnl_mean_usdc": mean,
            "daily_pnl_lcb95_usdc": mean_lcb if math.isfinite(mean_lcb) else None,
            "max_drawdown_usdc": max_drawdown, "reasons": reasons,
        }
        return self._publish(not reasons, start, end, fill_count, report)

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
                    f"maker-forward-fill-v2:{self.config.maker_evidence_version}", "shadow",
                    iso_utc(start), iso_utc(end), int(count), int(bool(passed)), stable_json(report),
                    iso_utc(now), iso_utc(now + timedelta(hours=24)),
                ),
            )
        return {"admission_id": admission_id, "passed": bool(passed), **report}
