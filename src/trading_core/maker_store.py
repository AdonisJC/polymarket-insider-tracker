"""Durable maker order, fill, inventory, and PnL projections."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import json
import math
from typing import Any, Mapping

from .contracts import ExecutionMode, iso_utc, stable_id, stable_json, utc_now
from .database import TradingCoreDB
from .market_lifecycle import TerminalPayout


ACTIVE_ORDER_STATUSES = ("PENDING", "RESTING", "PARTIAL", "CANCEL_PENDING", "ACK_UNKNOWN")
TERMINAL_ORDER_STATUSES = ("FILLED", "CANCELED", "REJECTED", "EXPIRED")


@dataclass(frozen=True, slots=True)
class MakerInventory:
    token_id: str
    shares: float
    cost_basis_usdc: float
    realized_pnl_usdc: float
    fee_usdc: float
    rebate_usdc: float


class IncompleteMakerValuationError(RuntimeError):
    """Raised when a non-zero strategy inventory lacks a trustworthy price."""

    def __init__(self, token_ids: list[str]):
        self.token_ids = tuple(sorted(set(token_ids)))
        super().__init__(f"maker inventory valuation is incomplete for: {', '.join(self.token_ids)}")


class MakerStore:
    """SQLite-backed maker state. Every mutable order update has an audit event."""

    def __init__(self, db: TradingCoreDB):
        self.db = db

    def create_order(
        self,
        *,
        client_order_id: str,
        mode: ExecutionMode,
        strategy_version: str,
        data_quality_version: str = "legacy-unversioned",
        market_id: str,
        token_id: str,
        complement_token_id: str,
        side: str,
        price: float,
        size: float,
        queue_ahead: float,
        metadata: Mapping[str, Any] | None = None,
        now: datetime | None = None,
    ) -> str:
        if mode not in {ExecutionMode.SHADOW, ExecutionMode.LIVE}:
            raise ValueError("maker orders require shadow or live mode")
        side = side.upper()
        if side not in {"BUY", "SELL"} or not 0 < price < 1 or size <= 0:
            raise ValueError("invalid maker order economics")
        now = now or utc_now()
        order_id = stable_id("maker_order", {"client_order_id": client_order_id})
        with self.db.transaction() as conn:
            existing = conn.execute(
                "SELECT order_id FROM maker_order WHERE client_order_id=?", (client_order_id,)
            ).fetchone()
            if existing:
                return str(existing["order_id"])
            conn.execute(
                """INSERT INTO maker_order(
                       order_id,client_order_id,mode,strategy_version,data_quality_version,market_id,token_id,
                       complement_token_id,side,price,size,queue_ahead,status,created_at,
                       updated_at,metadata_json
                   ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    order_id, client_order_id, mode.value, strategy_version, data_quality_version, market_id,
                    token_id, complement_token_id, side, price, size, max(0.0, queue_ahead),
                    "PENDING", iso_utc(now), iso_utc(now), stable_json(dict(metadata or {})),
                ),
            )
            self._event(conn, order_id, None, "PENDING", now, "order created", {})
        return order_id

    def transition(
        self,
        order_id: str,
        status: str,
        reason: str,
        *,
        exchange_order_id: str | None = None,
        error: str = "",
        details: Mapping[str, Any] | None = None,
        now: datetime | None = None,
    ) -> None:
        now = now or utc_now()
        with self.db.transaction() as conn:
            row = conn.execute("SELECT status FROM maker_order WHERE order_id=?", (order_id,)).fetchone()
            if row is None:
                raise KeyError(order_id)
            current = str(row["status"])
            if current == status:
                return
            if current in TERMINAL_ORDER_STATUSES:
                raise ValueError(f"terminal maker order cannot transition {current} -> {status}")
            conn.execute(
                """UPDATE maker_order SET status=?,updated_at=?,
                       exchange_order_id=COALESCE(?,exchange_order_id),last_error=?
                     WHERE order_id=?""",
                (status, iso_utc(now), exchange_order_id, error[:1000], order_id),
            )
            self._event(conn, order_id, current, status, now, reason, details or {})

    def active_orders(self, token_id: str | None = None) -> list[dict[str, Any]]:
        marks = ",".join("?" for _ in ACTIVE_ORDER_STATUSES)
        sql = f"SELECT * FROM maker_order WHERE status IN ({marks})"
        params: list[Any] = list(ACTIVE_ORDER_STATUSES)
        if token_id:
            sql += " AND token_id=?"
            params.append(token_id)
        sql += " ORDER BY created_at"
        conn = self.db.connect()
        try:
            return [dict(row) for row in conn.execute(sql, params)]
        finally:
            conn.close()

    def record_fill(
        self,
        order_id: str,
        *,
        fill_size: float,
        fill_price: float,
        occurred_at: datetime,
        source_event_id: str = "",
        exchange_trade_id: str = "",
        fee_usdc: float = 0.0,
        rebate_usdc: float = 0.0,
        metadata: Mapping[str, Any] | None = None,
    ) -> str | None:
        if fill_size <= 0 or not 0 <= fill_price <= 1:
            raise ValueError("invalid maker fill")
        with self.db.transaction() as conn:
            order = conn.execute("SELECT * FROM maker_order WHERE order_id=?", (order_id,)).fetchone()
            if order is None:
                raise KeyError(order_id)
            dedupe = source_event_id or exchange_trade_id or stable_id(
                "maker_fill_source", {"order": order_id, "time": iso_utc(occurred_at), "size": fill_size}
            )
            fill_id = stable_id("maker_fill", {"order": order_id, "source": dedupe})
            if conn.execute("SELECT 1 FROM maker_fill WHERE fill_id=?", (fill_id,)).fetchone():
                return None
            remaining = max(0.0, float(order["size"]) - float(order["filled_size"]))
            actual = min(float(fill_size), remaining)
            if actual <= 1e-12:
                return None
            conn.execute(
                """INSERT INTO maker_fill(
                       fill_id,order_id,exchange_trade_id,source_event_id,mode,market_id,
                       token_id,side,price,size,fee_usdc,rebate_usdc,occurred_at,metadata_json,
                       strategy_version,data_quality_version
                   ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    fill_id, order_id, exchange_trade_id, dedupe, order["mode"],
                    order["market_id"], order["token_id"], order["side"], fill_price,
                    actual, max(0.0, fee_usdc), max(0.0, rebate_usdc),
                    iso_utc(occurred_at), stable_json(dict(metadata or {})),
                    order["strategy_version"], order["data_quality_version"],
                ),
            )
            total_filled = float(order["filled_size"]) + actual
            target = "FILLED" if total_filled >= float(order["size"]) - 1e-9 else "PARTIAL"
            conn.execute(
                "UPDATE maker_order SET filled_size=?,status=?,updated_at=? WHERE order_id=?",
                (total_filled, target, iso_utc(occurred_at), order_id),
            )
            self._event(
                conn, order_id, str(order["status"]), target, occurred_at, "fill recorded",
                {"fill_id": fill_id, "size": actual, "price": fill_price},
            )
            self._apply_inventory(
                conn, str(order["mode"]), str(order["token_id"]), str(order["side"]),
                actual, fill_price, fee_usdc, rebate_usdc, occurred_at,
                str(order["strategy_version"]), str(order["data_quality_version"]),
            )
            return fill_id

    def inventory(
        self,
        mode: ExecutionMode,
        token_id: str,
        *,
        strategy_version: str | None = None,
        data_quality_version: str | None = None,
    ) -> MakerInventory:
        conn = self.db.connect()
        try:
            if strategy_version is not None and data_quality_version is not None:
                row = conn.execute(
                    """SELECT * FROM maker_inventory_versioned
                         WHERE mode=? AND strategy_version=? AND data_quality_version=? AND token_id=?""",
                    (mode.value, strategy_version, data_quality_version, token_id),
                ).fetchone()
            else:
                row = conn.execute(
                    "SELECT * FROM maker_inventory WHERE mode=? AND token_id=?",
                    (mode.value, token_id),
                ).fetchone()
        finally:
            conn.close()
        if row is None:
            return MakerInventory(token_id, 0.0, 0.0, 0.0, 0.0, 0.0)
        return MakerInventory(
            token_id, float(row["shares"]), float(row["cost_basis_usdc"]),
            float(row["realized_pnl_usdc"]), float(row["fee_usdc"]),
            float(row["rebate_usdc"]),
        )

    def inventories(
        self,
        mode: ExecutionMode,
        *,
        strategy_version: str,
        data_quality_version: str,
    ) -> list[MakerInventory]:
        conn = self.db.connect()
        try:
            rows = conn.execute(
                """SELECT * FROM maker_inventory_versioned
                     WHERE mode=? AND strategy_version=? AND data_quality_version=?
                       AND ABS(shares)>1e-9
                     ORDER BY token_id""",
                (mode.value, strategy_version, data_quality_version),
            ).fetchall()
        finally:
            conn.close()
        return [
            MakerInventory(
                str(row["token_id"]), float(row["shares"]), float(row["cost_basis_usdc"]),
                float(row["realized_pnl_usdc"]), float(row["fee_usdc"]),
                float(row["rebate_usdc"]),
            )
            for row in rows
        ]

    def open_inventory_tokens(self, mode: ExecutionMode) -> list[str]:
        conn = self.db.connect_read_only()
        try:
            rows = conn.execute(
                """SELECT token_id FROM maker_inventory
                     WHERE mode=? AND ABS(shares)>1e-9
                     UNION
                   SELECT token_id FROM maker_inventory_versioned
                     WHERE mode=? AND ABS(shares)>1e-9
                     ORDER BY token_id""",
                (mode.value, mode.value),
            ).fetchall()
            return [str(row["token_id"]) for row in rows]
        finally:
            conn.close()

    def settle_shadow_inventory(
        self,
        payouts: Mapping[str, TerminalPayout],
        *,
        now: datetime | None = None,
    ) -> list[dict[str, Any]]:
        """Settle every Shadow inventory version from confirmed terminal payouts.

        Resolution is an economic fact, not a synthetic trade.  Each versioned
        inventory is settled exactly once and the legacy aggregate projection is
        closed in the same transaction.  Live balances are intentionally not
        mutated here; they require confirmed redemption/account truth.
        """
        if not payouts:
            return []
        now = now or utc_now()
        created_at = iso_utc(now)
        settled: list[dict[str, Any]] = []
        with self.db.transaction() as conn:
            for token_id, payout in sorted(payouts.items()):
                versioned = conn.execute(
                    """SELECT * FROM maker_inventory_versioned
                         WHERE mode='shadow' AND token_id=? AND ABS(shares)>1e-9
                         ORDER BY strategy_version,data_quality_version""",
                    (token_id,),
                ).fetchall()
                versioned_shares = sum(float(row["shares"]) for row in versioned)
                versioned_basis = sum(float(row["cost_basis_usdc"]) for row in versioned)
                if any(float(row["shares"]) < -1e-9 for row in versioned):
                    raise ValueError(f"cannot terminal-settle naked maker inventory {token_id}")
                for row in versioned:
                    result = self._settle_projection_row(
                        conn,
                        table="maker_inventory_versioned",
                        row=row,
                        payout=payout,
                        strategy_version=str(row["strategy_version"]),
                        data_quality_version=str(row["data_quality_version"]),
                        created_at=created_at,
                    )
                    if result is not None:
                        settled.append(result)

                legacy = conn.execute(
                    "SELECT * FROM maker_inventory WHERE mode='shadow' AND token_id=?",
                    (token_id,),
                ).fetchone()
                if legacy is None or abs(float(legacy["shares"])) <= 1e-9:
                    continue
                legacy_shares = float(legacy["shares"])
                legacy_basis = float(legacy["cost_basis_usdc"])
                if legacy_shares < -1e-9:
                    raise ValueError(f"cannot terminal-settle naked legacy maker inventory {token_id}")
                unversioned_shares = legacy_shares - versioned_shares
                unversioned_basis = legacy_basis - versioned_basis
                if unversioned_shares < -1e-7 or unversioned_basis < -1e-7:
                    raise RuntimeError(f"maker inventory projections diverged for {token_id}")
                if unversioned_shares > 1e-9:
                    synthetic = {
                        "mode": "shadow",
                        "token_id": token_id,
                        "shares": unversioned_shares,
                        "cost_basis_usdc": max(0.0, unversioned_basis),
                        "realized_pnl_usdc": 0.0,
                    }
                    result = self._settle_projection_row(
                        conn,
                        table="legacy-only",
                        row=synthetic,
                        payout=payout,
                        strategy_version="legacy-unversioned",
                        data_quality_version="legacy-unversioned",
                        created_at=created_at,
                    )
                    if result is not None:
                        settled.append(result)
                realized_delta = legacy_shares * payout.payout_rate - legacy_basis
                conn.execute(
                    """UPDATE maker_inventory SET shares=0,cost_basis_usdc=0,
                           realized_pnl_usdc=realized_pnl_usdc+?,updated_at=?
                         WHERE mode='shadow' AND token_id=?""",
                    (realized_delta, created_at, token_id),
                )
        return settled

    @staticmethod
    def _settle_projection_row(
        conn,
        *,
        table: str,
        row,
        payout: TerminalPayout,
        strategy_version: str,
        data_quality_version: str,
        created_at: str,
    ) -> dict[str, Any] | None:
        shares = float(row["shares"])
        basis = float(row["cost_basis_usdc"])
        if shares <= 1e-9:
            return None
        proceeds = shares * payout.payout_rate
        realized_delta = proceeds - basis
        settlement_id = stable_id(
            "maker_settlement",
            {
                "resolution_id": payout.resolution_id,
                "mode": "shadow",
                "token_id": payout.token_id,
                "strategy_version": strategy_version,
                "data_quality_version": data_quality_version,
            },
        )
        inserted = conn.execute(
            """INSERT OR IGNORE INTO maker_settlement(
                   settlement_id,resolution_id,mode,market_id,token_id,
                   strategy_version,data_quality_version,shares,payout_rate,
                   proceeds_usdc,cost_basis_released_usdc,realized_pnl_delta_usdc,
                   occurred_at,created_at
               ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                settlement_id,
                payout.resolution_id,
                "shadow",
                payout.market_id,
                payout.token_id,
                strategy_version,
                data_quality_version,
                shares,
                payout.payout_rate,
                proceeds,
                basis,
                realized_delta,
                payout.resolved_at,
                created_at,
            ),
        ).rowcount
        if not inserted:
            return None
        if table == "maker_inventory_versioned":
            conn.execute(
                """UPDATE maker_inventory_versioned
                      SET shares=0,cost_basis_usdc=0,
                          realized_pnl_usdc=realized_pnl_usdc+?,updated_at=?
                    WHERE mode='shadow' AND token_id=? AND strategy_version=?
                      AND data_quality_version=?""",
                (
                    realized_delta,
                    created_at,
                    payout.token_id,
                    strategy_version,
                    data_quality_version,
                ),
            )
        return {
            "settlement_id": settlement_id,
            "resolution_id": payout.resolution_id,
            "market_id": payout.market_id,
            "token_id": payout.token_id,
            "strategy_version": strategy_version,
            "data_quality_version": data_quality_version,
            "shares": shares,
            "payout_rate": payout.payout_rate,
            "proceeds_usdc": proceeds,
            "cost_basis_released_usdc": basis,
            "realized_pnl_delta_usdc": realized_delta,
        }

    def cursor(self, worker_name: str) -> int:
        conn = self.db.connect()
        try:
            row = conn.execute(
                "SELECT event_rowid FROM maker_worker_cursor WHERE worker_name=?", (worker_name,)
            ).fetchone()
            return int(row[0]) if row else -1
        finally:
            conn.close()

    def set_cursor(self, worker_name: str, event_rowid: int) -> None:
        with self.db.transaction() as conn:
            conn.execute(
                """INSERT INTO maker_worker_cursor(worker_name,event_rowid,updated_at)
                   VALUES(?,?,?) ON CONFLICT(worker_name) DO UPDATE SET
                   event_rowid=excluded.event_rowid,updated_at=excluded.updated_at""",
                (worker_name, max(0, int(event_rowid)), iso_utc(utc_now())),
            )

    def snapshot_metrics(
        self,
        mode: ExecutionMode,
        mid_prices: Mapping[str, float],
        *,
        terminal_prices: Mapping[str, float] | None = None,
        strategy_version: str = "legacy-unversioned",
        data_quality_version: str = "legacy-unversioned",
    ) -> dict[str, Any]:
        terminal_prices = terminal_prices or {}
        conn = self.db.connect()
        try:
            inventories = conn.execute(
                """SELECT * FROM maker_inventory_versioned
                     WHERE mode=? AND strategy_version=? AND data_quality_version=?""",
                (mode.value, strategy_version, data_quality_version),
            ).fetchall()
            active = conn.execute(
                """SELECT COALESCE(SUM(
                       CASE WHEN side='BUY' THEN price*(size-filled_size) ELSE 0 END
                   ),0) FROM maker_order
                     WHERE mode=? AND strategy_version=? AND data_quality_version=?
                       AND status IN ('PENDING','RESTING','PARTIAL','CANCEL_PENDING','ACK_UNKNOWN')""",
                (mode.value, strategy_version, data_quality_version),
            ).fetchone()[0]
            fill_count = conn.execute(
                """SELECT COUNT(*) FROM maker_fill
                     WHERE mode=? AND strategy_version=? AND data_quality_version=?""",
                (mode.value, strategy_version, data_quality_version),
            ).fetchone()[0]
        finally:
            conn.close()
        payload = self._calculate_metrics(
            inventories,
            active=float(active or 0),
            fill_count=int(fill_count),
            mid_prices=mid_prices,
            terminal_prices=terminal_prices,
        )
        now = utc_now()
        snapshot_id = stable_id("maker_metric", {
            "mode": mode.value,
            "strategy": strategy_version,
            "data_quality": data_quality_version,
            "at": iso_utc(now),
            **payload,
        })
        with self.db.transaction() as conn:
            conn.execute(
                """INSERT INTO maker_metric_snapshot(
                       snapshot_id,mode,observed_at,cash_reserved_usdc,inventory_value_usdc,
                       realized_pnl_usdc,unrealized_pnl_usdc,fee_usdc,rebate_usdc,fill_count,payload_json,
                       strategy_version,data_quality_version
                   ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    snapshot_id, mode.value, iso_utc(now), payload["cash_reserved_usdc"],
                    payload["inventory_value_usdc"], payload["realized_pnl_usdc"],
                    payload["unrealized_pnl_usdc"], payload["fee_usdc"],
                    payload["rebate_usdc"], payload["fill_count"],
                    stable_json(payload), strategy_version, data_quality_version,
                ),
            )
            self._insert_evidence_observation(
                conn,
                mode=mode,
                strategy_version=strategy_version,
                data_quality_version=data_quality_version,
                state="metric_snapshot",
                complete=True,
                payload={"snapshot_id": snapshot_id},
                now=now,
            )
        return {"snapshot_id": snapshot_id, "observed_at": iso_utc(now), **payload}

    def lifetime_metrics(
        self,
        mode: ExecutionMode,
        mid_prices: Mapping[str, float],
        *,
        terminal_prices: Mapping[str, float] | None = None,
    ) -> dict[str, Any]:
        terminal_prices = terminal_prices or {}
        conn = self.db.connect_read_only()
        try:
            inventories = conn.execute(
                "SELECT * FROM maker_inventory WHERE mode=?",
                (mode.value,),
            ).fetchall()
            active = conn.execute(
                """SELECT COALESCE(SUM(
                       CASE WHEN side='BUY' THEN price*(size-filled_size) ELSE 0 END
                   ),0) FROM maker_order
                     WHERE mode=? AND status IN
                     ('PENDING','RESTING','PARTIAL','CANCEL_PENDING','ACK_UNKNOWN')""",
                (mode.value,),
            ).fetchone()[0]
            fill_count = conn.execute(
                "SELECT COUNT(*) FROM maker_fill WHERE mode=?",
                (mode.value,),
            ).fetchone()[0]
        finally:
            conn.close()
        return self._calculate_metrics(
            inventories,
            active=float(active or 0),
            fill_count=int(fill_count),
            mid_prices=mid_prices,
            terminal_prices=terminal_prices,
        )

    @staticmethod
    def _calculate_metrics(
        inventories,
        *,
        active: float,
        fill_count: int,
        mid_prices: Mapping[str, float],
        terminal_prices: Mapping[str, float],
    ) -> dict[str, Any]:
        inventory_value = unrealized = realized = fees = rebates = 0.0

        def valid_price(token_id: str) -> bool:
            try:
                value = float(
                    terminal_prices[token_id]
                    if token_id in terminal_prices
                    else mid_prices[token_id]
                )
            except (KeyError, TypeError, ValueError):
                return False
            if not math.isfinite(value):
                return False
            return 0 <= value <= 1 if token_id in terminal_prices else 0 < value < 1

        missing_prices = [
            str(row["token_id"])
            for row in inventories
            if abs(float(row["shares"])) > 1e-9 and not valid_price(str(row["token_id"]))
        ]
        if missing_prices:
            raise IncompleteMakerValuationError(missing_prices)
        for row in inventories:
            token = str(row["token_id"])
            q = float(row["shares"])
            mid = (
                float(terminal_prices[token] if token in terminal_prices else mid_prices[token])
                if abs(q) > 1e-9 else 0.0
            )
            basis = float(row["cost_basis_usdc"])
            inventory_value += abs(q * mid)
            if q > 0:
                unrealized += q * mid - basis
            elif q < 0:
                unrealized += (-basis) - (-q * mid)
            realized += float(row["realized_pnl_usdc"])
            fees += float(row["fee_usdc"])
            rebates += float(row["rebate_usdc"])
        return {
            "cash_reserved_usdc": active,
            "inventory_value_usdc": inventory_value,
            "realized_pnl_usdc": realized,
            "unrealized_pnl_usdc": unrealized,
            "fee_usdc": fees,
            "rebate_usdc": rebates,
            "fill_count": fill_count,
        }

    def record_evidence_observation(
        self,
        mode: ExecutionMode,
        *,
        strategy_version: str,
        data_quality_version: str,
        state: str,
        complete: bool,
        payload: Mapping[str, Any] | None = None,
        now: datetime | None = None,
    ) -> str:
        now = now or utc_now()
        with self.db.transaction() as conn:
            return self._insert_evidence_observation(
                conn,
                mode=mode,
                strategy_version=strategy_version,
                data_quality_version=data_quality_version,
                state=state,
                complete=complete,
                payload=payload or {},
                now=now,
            )

    @staticmethod
    def _insert_evidence_observation(
        conn,
        *,
        mode: ExecutionMode,
        strategy_version: str,
        data_quality_version: str,
        state: str,
        complete: bool,
        payload: Mapping[str, Any],
        now: datetime,
    ) -> str:
        observation_id = stable_id("maker_evidence_observation", {
            "mode": mode.value,
            "strategy": strategy_version,
            "data_quality": data_quality_version,
            "state": state,
            "at": iso_utc(now),
            "payload": dict(payload),
        })
        conn.execute(
            """INSERT OR IGNORE INTO maker_evidence_observation(
                   observation_id,mode,strategy_version,data_quality_version,
                   observed_at,state,complete,payload_json
               ) VALUES(?,?,?,?,?,?,?,?)""",
            (
                observation_id, mode.value, strategy_version, data_quality_version,
                iso_utc(now), state, int(bool(complete)), stable_json(dict(payload)),
            ),
        )
        return observation_id

    @staticmethod
    def _event(conn, order_id, previous, target, occurred_at, reason, details) -> None:
        event_id = stable_id(
            "maker_order_event",
            {"order": order_id, "from": previous, "to": target, "at": iso_utc(occurred_at), "details": details},
        )
        conn.execute(
            "INSERT OR IGNORE INTO maker_order_event VALUES(?,?,?,?,?,?,?)",
            (event_id, order_id, previous, target, iso_utc(occurred_at), reason, stable_json(dict(details))),
        )

    @staticmethod
    def _apply_inventory(
        conn, mode, token_id, side, size, price, fee, rebate, now,
        strategy_version, data_quality_version,
    ) -> None:
        versioned = conn.execute(
            """SELECT * FROM maker_inventory_versioned
                 WHERE mode=? AND strategy_version=? AND data_quality_version=? AND token_id=?""",
            (mode, strategy_version, data_quality_version, token_id),
        ).fetchone()
        if side == "SELL" and float(size) > float(versioned["shares"] if versioned else 0.0) + 1e-9:
            raise ValueError("maker SELL fill would create naked versioned inventory")
        MakerStore._apply_inventory_projection(
            conn, "maker_inventory_versioned", versioned, mode, token_id, side,
            size, price, fee, rebate, now, strategy_version, data_quality_version,
        )
        legacy = conn.execute(
            "SELECT * FROM maker_inventory WHERE mode=? AND token_id=?", (mode, token_id)
        ).fetchone()
        MakerStore._apply_inventory_projection(
            conn, "maker_inventory", legacy, mode, token_id, side,
            size, price, fee, rebate, now, None, None,
        )

    @staticmethod
    def _apply_inventory_projection(
        conn, table, row, mode, token_id, side, size, price, fee, rebate, now,
        strategy_version, data_quality_version,
    ) -> None:
        q = float(row["shares"]) if row else 0.0
        basis = float(row["cost_basis_usdc"]) if row else 0.0
        realized = float(row["realized_pnl_usdc"]) if row else 0.0
        fees = float(row["fee_usdc"]) if row else 0.0
        rebates = float(row["rebate_usdc"]) if row else 0.0
        if side == "BUY":
            if q < 0:
                covered = min(size, -q)
                avg = (-basis / -q) if q else 0.0
                realized += covered * (avg - price)
                q += covered
                basis += avg * covered
                size -= covered
            q += size
            basis += size * price
        else:
            if q > 0:
                closed = min(size, q)
                avg = basis / q if q else 0.0
                realized += closed * (price - avg)
                q -= closed
                basis -= avg * closed
                size -= closed
            q -= size
            basis -= size * price
        realized += rebate - fee
        fees += fee
        rebates += rebate
        if abs(q) < 1e-9:
            q, basis = 0.0, 0.0
        if table == "maker_inventory_versioned":
            conn.execute(
                """INSERT INTO maker_inventory_versioned(
                       mode,strategy_version,data_quality_version,token_id,shares,cost_basis_usdc,
                       realized_pnl_usdc,fee_usdc,rebate_usdc,updated_at
                   ) VALUES(?,?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(mode,strategy_version,data_quality_version,token_id) DO UPDATE SET
                       shares=excluded.shares,cost_basis_usdc=excluded.cost_basis_usdc,
                       realized_pnl_usdc=excluded.realized_pnl_usdc,fee_usdc=excluded.fee_usdc,
                       rebate_usdc=excluded.rebate_usdc,updated_at=excluded.updated_at""",
                (
                    mode, strategy_version, data_quality_version, token_id, q, basis,
                    realized, fees, rebates, iso_utc(now),
                ),
            )
        else:
            conn.execute(
                """INSERT INTO maker_inventory(
                       mode,token_id,shares,cost_basis_usdc,realized_pnl_usdc,fee_usdc,rebate_usdc,updated_at
                   ) VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(mode,token_id) DO UPDATE SET
                   shares=excluded.shares,cost_basis_usdc=excluded.cost_basis_usdc,
                   realized_pnl_usdc=excluded.realized_pnl_usdc,fee_usdc=excluded.fee_usdc,
                   rebate_usdc=excluded.rebate_usdc,updated_at=excluded.updated_at""",
                (mode, token_id, q, basis, realized, fees, rebates, iso_utc(now)),
            )
