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
                     FROM maker_metric_snapshot WHERE mode='shadow' ORDER BY observed_at"""
            ).fetchall()
        finally:
            conn.close()
        now = utc_now()
        if not rows:
            return self._publish(False, now, now, 0, {"reasons": ["no shadow maker metrics"]})
        first = rows[0]
        last = rows[-1]
        start = datetime.fromisoformat(str(first["observed_at"]).replace("Z", "+00:00"))
        end = datetime.fromisoformat(str(last["observed_at"]).replace("Z", "+00:00"))
        days = max(0.0, (end - start).total_seconds() / 86400.0)
        fill_count = int(last["fill_count"])
        daily_last: dict[str, float] = {}
        equity_curve: list[float] = []
        for row in rows:
            day = str(row["observed_at"])[:10]
            daily_last[day] = float(row["pnl"])
            equity_curve.append(float(row["pnl"]))
        daily_values = [daily_last[key] for key in sorted(daily_last)]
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
        total_pnl = float(last["pnl"])
        reasons = []
        if days < self.config.maker_min_admission_days:
            reasons.append(f"shadow days {days:.1f} < {self.config.maker_min_admission_days}")
        if fill_count < self.config.maker_min_admission_fills:
            reasons.append(f"fills {fill_count} < {self.config.maker_min_admission_fills}")
        if total_pnl <= 0:
            reasons.append("net mark-to-market PnL is not positive")
        if not math.isfinite(mean_lcb) or mean_lcb <= 0:
            reasons.append("one-sided 95% lower bound of daily PnL is not positive")
        if max_drawdown > self.config.maker_max_drawdown_usdc:
            reasons.append("drawdown exceeds configured maker limit")
        report = {
            "days": days, "fill_count": fill_count, "total_pnl_usdc": total_pnl,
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
                    admission_id, self.config.maker_strategy_version, "maker-forward-fill-v1", "shadow",
                    iso_utc(start), iso_utc(end), int(count), int(bool(passed)), stable_json(report),
                    iso_utc(now), iso_utc(now + timedelta(hours=24)),
                ),
            )
        return {"admission_id": admission_id, "passed": bool(passed), **report}
