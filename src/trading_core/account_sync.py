"""Complete official account ingestion and fail-closed reconciliation."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from .accounting import AccountingLedger
from .contracts import CanonicalEvent, ContractError, iso_utc, stable_id, stable_json, utc_now
from .event_store import EventStore
from .lifecycle import PositionLifecycleService
from .polymarket_api import PolymarketDataAPI
from .process_lock import exclusive_process_lock


def _time(value: Any, fallback: datetime) -> datetime:
    try:
        raw = float(value)
    except (TypeError, ValueError):
        return fallback
    if raw > 10_000_000_000:
        raw /= 1000
    try:
        return datetime.fromtimestamp(raw, tz=timezone.utc)
    except (OSError, OverflowError, ValueError):
        return fallback


def _number(row: Mapping[str, Any], names: Sequence[str]) -> float | None:
    lowered = {str(key).strip().lower().replace(" ", "_"): value for key, value in row.items()}
    for name in names:
        value = lowered.get(name.lower())
        if value not in {None, ""}:
            try:
                return float(value)
            except (TypeError, ValueError):
                continue
    return None


class OfficialAccountSync:
    def __init__(self, api: PolymarketDataAPI, events: EventStore, ledger: AccountingLedger):
        self.api = api
        self.events = events
        self.ledger = ledger
        self.lifecycle = PositionLifecycleService(events.db)

    def run(self, address: str, *, observed_at: datetime | None = None) -> Mapping[str, Any]:
        lock_path = Path(str(self.events.db.path) + ".account-sync.lock")
        with exclusive_process_lock(lock_path):
            return self._run_locked(address, observed_at=observed_at)

    def _run_locked(self, address: str, *, observed_at: datetime | None = None) -> Mapping[str, Any]:
        observed_at = observed_at or utc_now()
        activity = self.api.activity(address)
        positions = self.api.positions(address)
        closed = self.api.closed_positions(address)
        snapshot = self.api.accounting_snapshot(address)
        all_events = []
        all_events.extend(self._records("account_activity", activity.rows, observed_at))
        all_events.extend(self._records("account_position", positions.rows, observed_at))
        all_events.extend(self._records("account_closed_position", closed.rows, observed_at))
        append_results = self.events.append_many(all_events)

        for source, coverage in (
            ("account_activity", activity),
            ("account_position", positions),
            ("account_closed_position", closed),
        ):
            event_times = [event.event_time for event in all_events if event.source == source]
            covered_from = min(event_times, default=observed_at)
            # These endpoints are complete account snapshots as observed now,
            # not event-time streams ending at the newest mutable row.  Using
            # a position endDate as the upper watermark makes a later complete
            # page appear to regress whenever the returned history changes.
            covered_until = observed_at
            self.events.record_watermark(
                source="polymarket_data_api",
                stream=source,
                covered_from=covered_from,
                covered_until=covered_until,
                observed_count=len(coverage.rows),
                cursor=str(len(coverage.rows)),
                complete=coverage.terminal_empty_page,
                checked_at=observed_at,
                details={"page_count": coverage.page_count, "fingerprints": coverage.fingerprints},
            )

        positions_value = sum(float(row.get("currentValue") or 0) for row in positions.rows)
        equity_rows = snapshot["equity.csv"]
        cash = next(
            (
                value
                for row in equity_rows
                if (value := _number(row, ("cash", "cash_usdc", "balance", "usdc_balance", "collateral"))) is not None
            ),
            None,
        )
        equity = next(
            (
                value
                for row in equity_rows
                if (value := _number(row, ("equity", "total_equity", "total_value", "account_value"))) is not None
            ),
            None,
        )
        if cash is None and equity is not None:
            cash = equity - positions_value
        if equity is None and cash is not None:
            equity = cash + positions_value
        if cash is None or equity is None:
            raise ContractError("equity.csv does not expose a recognized cash/equity field")

        prices = {
            str(row.get("asset") or ""): float(row.get("curPrice") or 0)
            for row in positions.rows
            if row.get("asset")
        }
        internal_positions_value = self._internal_position_value(prices)
        snapshot_id = stable_id(
            "account_snapshot",
            {"address": address.lower(), "positions": list(positions.rows), "equity": snapshot["equity.csv"]},
        )
        reconciliation = self.ledger.reconcile_snapshot(
            snapshot_id=snapshot_id,
            source="polymarket_accounting_snapshot",
            observed_at=observed_at,
            cash_usdc=cash,
            positions_value_usdc=positions_value,
            equity_usdc=equity,
            internal_positions_value_usdc=internal_positions_value,
            payload={
                "address": address.lower(),
                "positions_csv": snapshot["positions.csv"],
                "equity_csv": snapshot["equity.csv"],
            },
        )
        orphan_count = self._quarantine_unlinked_positions(positions.rows, snapshot_id, observed_at)
        return {
            "events_inserted": sum(result.inserted for result in append_results),
            "activity_count": len(activity.rows),
            "position_count": len(positions.rows),
            "closed_position_count": len(closed.rows),
            "cash_usdc": cash,
            "positions_value_usdc": positions_value,
            "equity_usdc": equity,
            "reconciliation_status": reconciliation.status,
            "reconciliation_break_id": reconciliation.break_id,
            "external_unlinked_count": orphan_count,
        }

    @staticmethod
    def _records(source: str, rows: Iterable[Mapping[str, Any]], observed_at: datetime) -> list[CanonicalEvent]:
        events = []
        for row in rows:
            payload = dict(row)
            event_time = _time(row.get("timestamp") or row.get("createdAt") or row.get("endDate"), observed_at)
            identity = stable_id(source, payload)
            side = str(row.get("side") or "").upper()
            size = float(row.get("size") or 0)
            price_value = row.get("price") if row.get("price") is not None else row.get("avgPrice")
            try:
                price = float(price_value) if price_value is not None else None
            except (TypeError, ValueError):
                price = None
            events.append(
                CanonicalEvent(
                    event_id=stable_id("event", {"source": source, "source_id": identity}),
                    source=source,
                    source_id=identity,
                    event_time=event_time,
                    available_at=observed_at,
                    ingested_at=observed_at,
                    event_type=str(row.get("type") or source).upper(),
                    market_id=str(row.get("conditionId") or row.get("slug") or ""),
                    token_id=str(row.get("asset") or ""),
                    actor=str(row.get("proxyWallet") or row.get("user") or "").lower(),
                    economic_side=side if side in {"BUY", "SELL"} else "",
                    shares=max(0.0, size),
                    notional_usdc=max(0.0, size * price) if price is not None else 0.0,
                    price=price if price is not None and 0 <= price <= 1 else None,
                    normalizer_version="official-account-v1",
                    quality="official_backfill_non_point_in_time",
                    payload=payload,
                )
            )
        return events

    def _internal_position_value(self, prices: Mapping[str, float]) -> float:
        conn = self.events.db.connect()
        try:
            rows = conn.execute(
                """
                SELECT token_id,COALESCE(SUM(shares),0) AS shares
                  FROM root_position
                 WHERE status NOT IN ('CLOSED','SETTLED','CENSORED')
                 GROUP BY token_id
                """
            ).fetchall()
        finally:
            conn.close()
        return sum(float(row["shares"]) * float(prices.get(str(row["token_id"]), 0.0)) for row in rows)

    def _quarantine_unlinked_positions(
        self,
        rows: Iterable[Mapping[str, Any]],
        snapshot_id: str,
        observed_at: datetime,
    ) -> int:
        count = 0
        for row in rows:
            token_id = str(row.get("asset") or "")
            shares = float(row.get("size") or 0)
            if not token_id or shares <= 1e-9:
                continue
            conn = self.events.db.connect()
            try:
                existing = conn.execute(
                    """
                    SELECT 1 FROM root_position
                     WHERE token_id=? AND status NOT IN ('CLOSED','SETTLED','CENSORED') LIMIT 1
                    """,
                    (token_id,),
                ).fetchone()
            finally:
                conn.close()
            if existing:
                continue
            position = self.lifecycle.import_external_position(
                external_ref=f"{snapshot_id}:{token_id}",
                market_id=str(row.get("conditionId") or row.get("slug") or ""),
                token_id=token_id,
                shares=shares,
                cost_basis_usdc=float(row.get("initialValue") or 0),
                event_cluster_id=str(row.get("eventSlug") or row.get("conditionId") or token_id),
                observed_at=observed_at,
            )
            count += 1
            if bool(row.get("redeemable")):
                self.lifecycle.mark_redeemable(position.root_position_id, f"{snapshot_id}:redeemable")
            else:
                self.lifecycle.quarantine_external(position.root_position_id, "official position has no core fill lineage")
        return count
