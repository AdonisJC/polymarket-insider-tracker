"""Single policy for current source projections and their freshness."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
import sqlite3

from .contracts import iso_utc


@dataclass(frozen=True, slots=True)
class RequiredProjection:
    source: str
    stream: str
    max_age_seconds: int


REQUIRED_PROJECTIONS = (
    RequiredProjection("clob_market_ws", "market", 90),
    RequiredProjection("polygon_order_filled", "confirmed_fills", 180),
    RequiredProjection("gamma", "active_events", 1_200),
    RequiredProjection("polymarket_data_api", "account_activity", 600),
    RequiredProjection("polymarket_data_api", "account_position", 600),
    RequiredProjection("polymarket_data_api", "account_closed_position", 600),
)


@dataclass(frozen=True, slots=True)
class ProjectionStatus:
    source: str
    stream: str
    present: bool
    complete: bool
    fresh: bool

    @property
    def healthy(self) -> bool:
        return self.present and self.complete and self.fresh


def required_projection_status(
    conn: sqlite3.Connection,
    now: datetime,
) -> tuple[ProjectionStatus, ...]:
    statuses = []
    for requirement in REQUIRED_PROJECTIONS:
        row = conn.execute(
            "SELECT complete,checked_at FROM source_watermark WHERE source=? AND stream=?",
            (requirement.source, requirement.stream),
        ).fetchone()
        statuses.append(
            ProjectionStatus(
                source=requirement.source,
                stream=requirement.stream,
                present=row is not None,
                complete=bool(row["complete"]) if row is not None else False,
                fresh=(
                    str(row["checked_at"])
                    >= iso_utc(now - timedelta(seconds=requirement.max_age_seconds))
                    if row is not None
                    else False
                ),
            )
        )
    return tuple(statuses)
