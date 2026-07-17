"""Durable maker order, fill, inventory, and PnL projections."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import hashlib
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
        with self.db.transaction() as conn:
            return self._create_order_in_transaction(
                conn,
                client_order_id=client_order_id,
                mode=mode,
                strategy_version=strategy_version,
                data_quality_version=data_quality_version,
                market_id=market_id,
                token_id=token_id,
                complement_token_id=complement_token_id,
                side=side,
                price=price,
                size=size,
                queue_ahead=queue_ahead,
                metadata=metadata,
                now=now,
            )

    @staticmethod
    def _create_order_in_transaction(
        conn,
        *,
        client_order_id: str,
        mode: ExecutionMode,
        strategy_version: str,
        data_quality_version: str,
        market_id: str,
        token_id: str,
        complement_token_id: str,
        side: str,
        price: float,
        size: float,
        queue_ahead: float,
        metadata: Mapping[str, Any] | None,
        now: datetime,
    ) -> str:
        """Prepare one idempotent order inside the caller's transaction."""

        side = side.upper()
        if (
            mode not in {ExecutionMode.SHADOW, ExecutionMode.LIVE}
            or side not in {"BUY", "SELL"}
            or not 0 < price < 1
            or size <= 0
        ):
            raise ValueError("invalid maker order economics")
        order_id = stable_id("maker_order", {"client_order_id": client_order_id})
        metadata_json = stable_json(dict(metadata or {}))
        existing = conn.execute(
            "SELECT * FROM maker_order WHERE client_order_id=?", (client_order_id,),
        ).fetchone()
        immutable = (
            order_id, client_order_id, mode.value, strategy_version,
            data_quality_version, market_id, token_id, complement_token_id,
            side, price, size, max(0.0, queue_ahead), metadata_json,
        )
        if existing is not None:
            current = tuple(existing[field] for field in (
                "order_id", "client_order_id", "mode", "strategy_version",
                "data_quality_version", "market_id", "token_id",
                "complement_token_id", "side", "price", "size", "queue_ahead",
                "metadata_json",
            ))
            if current != immutable:
                raise ValueError("maker client order id was reused with different content")
            return str(existing["order_id"])
        conn.execute(
            """INSERT INTO maker_order(
                   order_id,client_order_id,mode,strategy_version,data_quality_version,
                   market_id,token_id,complement_token_id,side,price,size,queue_ahead,
                   status,created_at,updated_at,metadata_json
               ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                order_id, client_order_id, mode.value, strategy_version,
                data_quality_version, market_id, token_id, complement_token_id,
                side, price, size, max(0.0, queue_ahead), "PENDING",
                iso_utc(now), iso_utc(now), metadata_json,
            ),
        )
        MakerStore._event(conn, order_id, None, "PENDING", now, "order created", {})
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

    def active_orders(
        self,
        token_id: str | None = None,
        *,
        mode: ExecutionMode | None = None,
        strategy_version: str | None = None,
        data_quality_version: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return working orders, optionally confined to one execution partition.

        A worker must always supply all three partition fields.  The optional
        form remains available to read-only reporting code that intentionally
        spans generations; execution code never uses it.
        """

        supplied = (
            mode is not None,
            strategy_version is not None,
            data_quality_version is not None,
        )
        if any(supplied) and not all(supplied):
            raise ValueError("active-order execution partition must be complete")
        marks = ",".join("?" for _ in ACTIVE_ORDER_STATUSES)
        sql = f"SELECT * FROM maker_order WHERE status IN ({marks})"
        params: list[Any] = list(ACTIVE_ORDER_STATUSES)
        if all(supplied):
            assert mode is not None and strategy_version is not None and data_quality_version is not None
            sql += " AND mode=? AND strategy_version=? AND data_quality_version=?"
            params.extend((mode.value, str(strategy_version), str(data_quality_version)))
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
        if (
            not math.isfinite(fill_size)
            or fill_size <= 0
            or not math.isfinite(fill_price)
            or not 0 <= fill_price <= 1
        ):
            raise ValueError("invalid maker fill")
        with self.db.transaction() as conn:
            order = conn.execute("SELECT * FROM maker_order WHERE order_id=?", (order_id,)).fetchone()
            if order is None:
                raise KeyError(order_id)
            return self._record_fill_in_transaction(
                conn,
                order,
                fill_size=fill_size,
                fill_price=fill_price,
                occurred_at=occurred_at,
                source_event_id=source_event_id,
                exchange_trade_id=exchange_trade_id,
                fee_usdc=fee_usdc,
                rebate_usdc=rebate_usdc,
                metadata=metadata,
            )

    def apply_shadow_trade(
        self,
        order_id: str,
        *,
        source_event_id: str,
        event_price: float,
        event_size: float,
        fill_price: float,
        strictly_through: bool,
        occurred_at: datetime,
        metadata: Mapping[str, Any] | None = None,
    ) -> str | None:
        """Apply one public trade to one Shadow order exactly once.

        Queue depletion, a possible zero-fill observation, the fill, and the
        inventory projection share one transaction.  Replaying a source event
        therefore cannot consume queue twice or manufacture a fill.
        """

        if (
            not source_event_id
            or not math.isfinite(event_price)
            or not 0 <= event_price <= 1
            or not math.isfinite(event_size)
            or event_size <= 0
            or not math.isfinite(fill_price)
            or not 0 < fill_price < 1
        ):
            raise ValueError("invalid shadow trade application")
        application_id = stable_id(
            "maker_shadow_trade_application",
            {"order_id": order_id, "source_event_id": source_event_id},
        )
        with self.db.transaction() as conn:
            if conn.execute(
                "SELECT 1 FROM maker_shadow_trade_application WHERE application_id=?",
                (application_id,),
            ).fetchone() is not None:
                return None
            order = conn.execute(
                "SELECT * FROM maker_order WHERE order_id=?",
                (order_id,),
            ).fetchone()
            if order is None:
                raise KeyError(order_id)
            if str(order["mode"]) != ExecutionMode.SHADOW.value:
                raise ValueError("shadow trade application requires a Shadow order")
            queue_before = max(0.0, float(order["queue_ahead"]))
            remaining = max(0.0, float(order["size"]) - float(order["filled_size"]))
            if strictly_through:
                queue_after = queue_before
                requested_fill = remaining
            else:
                consumed = min(queue_before, event_size)
                queue_after = max(0.0, queue_before - consumed)
                requested_fill = max(0.0, event_size - consumed)
            actual_fill = min(requested_fill, remaining)
            if not math.isclose(queue_before, queue_after, abs_tol=1e-12):
                conn.execute(
                    "UPDATE maker_order SET queue_ahead=?,updated_at=? WHERE order_id=?",
                    (queue_after, iso_utc(occurred_at), order_id),
                )
            fill_id = None
            if actual_fill > 1e-12:
                fill_id = self._record_fill_in_transaction(
                    conn,
                    order,
                    fill_size=actual_fill,
                    fill_price=fill_price,
                    occurred_at=occurred_at,
                    source_event_id=source_event_id,
                    metadata=metadata,
                )
            conn.execute(
                """INSERT INTO maker_shadow_trade_application(
                       application_id,order_id,source_event_id,event_price,event_size,
                       quote_price,strictly_through,queue_before,queue_after,fill_size,
                       fill_id,applied_at,metadata_json
                   ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    application_id, order_id, source_event_id, event_price, event_size,
                    fill_price, int(strictly_through), queue_before, queue_after,
                    actual_fill, fill_id or "", iso_utc(occurred_at),
                    stable_json(dict(metadata or {})),
                ),
            )
            return fill_id

    def recent_fills(
        self,
        mode: ExecutionMode,
        *,
        strategy_version: str,
        data_quality_version: str,
        since: datetime,
    ) -> list[dict[str, Any]]:
        conn = self.db.connect_read_only()
        try:
            return [dict(row) for row in conn.execute(
                """SELECT * FROM maker_fill
                     WHERE mode=? AND strategy_version=? AND data_quality_version=?
                       AND occurred_at>=?
                     ORDER BY occurred_at,fill_id""",
                (
                    mode.value,
                    strategy_version,
                    data_quality_version,
                    iso_utc(since),
                ),
            ).fetchall()]
        finally:
            conn.close()

    def record_fill_markout(
        self,
        fill_id: str,
        *,
        horizon_seconds: int,
        observed_at: datetime,
        reference_mid: float | None,
        feed_complete: bool,
        censored_reason: str = "",
        projector_version: str = "actual-fill-markout-v1",
        metadata: Mapping[str, Any] | None = None,
    ) -> str:
        if horizon_seconds not in {1, 10, 60, 300}:
            raise ValueError("unsupported maker markout horizon")
        if reference_mid is not None and (
            not math.isfinite(float(reference_mid)) or not 0 <= float(reference_mid) <= 1
        ):
            raise ValueError("maker markout reference mid is invalid")
        if feed_complete and reference_mid is None:
            raise ValueError("complete maker markout requires a reference mid")
        with self.db.transaction() as conn:
            fill = conn.execute(
                "SELECT * FROM maker_fill WHERE fill_id=?",
                (fill_id,),
            ).fetchone()
            if fill is None:
                raise KeyError(fill_id)
            signed = None
            if feed_complete:
                sign = 1.0 if str(fill["side"]) == "BUY" else -1.0
                signed = sign * (float(reference_mid) - float(fill["price"]))
            markout_id = stable_id("maker_fill_markout", {
                "fill_id": fill_id,
                "horizon_seconds": horizon_seconds,
                "projector_version": projector_version,
            })
            conn.execute(
                """INSERT OR IGNORE INTO maker_fill_markout(
                       markout_id,fill_id,token_id,side,horizon_seconds,fill_price,
                       reference_mid,signed_markout,observed_at,feed_complete,censored_reason,
                       mode,strategy_version,data_quality_version,projector_version,metadata_json
                   ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    markout_id,
                    fill_id,
                    str(fill["token_id"]),
                    str(fill["side"]),
                    horizon_seconds,
                    float(fill["price"]),
                    reference_mid,
                    signed,
                    iso_utc(observed_at),
                    int(bool(feed_complete)),
                    str(censored_reason or ""),
                    str(fill["mode"]),
                    str(fill["strategy_version"]),
                    str(fill["data_quality_version"]),
                    projector_version,
                    stable_json(dict(metadata or {})),
                ),
            )
            return markout_id

    def recent_fill_markouts(
        self,
        mode: ExecutionMode,
        *,
        strategy_version: str,
        data_quality_version: str,
        since: datetime,
    ) -> list[dict[str, Any]]:
        conn = self.db.connect_read_only()
        try:
            return [dict(row) for row in conn.execute(
                """SELECT * FROM maker_fill_markout
                     WHERE mode=? AND strategy_version=? AND data_quality_version=?
                       AND observed_at>=?
                     ORDER BY observed_at,markout_id""",
                (
                    mode.value,
                    strategy_version,
                    data_quality_version,
                    iso_utc(since),
                ),
            ).fetchall()]
        finally:
            conn.close()

    @staticmethod
    def _markout_artifact_content(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [
            {
                "markout_id": str(row["markout_id"]),
                "fill_id": str(row["fill_id"]),
                "token_id": str(row["token_id"]),
                "side": str(row["side"]),
                "horizon_seconds": int(row["horizon_seconds"]),
                "fill_price": float(row["fill_price"]),
                "reference_mid": float(row["reference_mid"]),
                "signed_markout": float(row["signed_markout"]),
                "observed_at": str(row["observed_at"]),
                "projector_version": str(row["projector_version"]),
                "category": str(row.get("category") or "unknown"),
                "market_phase": str(row.get("market_phase") or "unknown"),
                "spread_cents": float(row.get("spread_cents") or 0.0),
                "queue_ahead_shares": float(row.get("queue_ahead_shares") or 0.0),
                "book_depth_usdc": float(row.get("book_depth_usdc") or 0.0),
            }
            for row in sorted(rows, key=lambda item: str(item["markout_id"]))
        ]

    @classmethod
    def _markout_artifact_hash(cls, rows: list[dict[str, Any]]) -> str:
        payload = stable_json(cls._markout_artifact_content(rows)).encode("utf-8")
        return hashlib.sha256(payload).hexdigest()

    def freeze_markout_model_artifact(
        self,
        *,
        strategy_version: str,
        data_quality_version: str,
        trained_from: datetime,
        trained_through: datetime,
        created_at: datetime | None = None,
    ) -> dict[str, Any]:
        """Pin an immutable Shadow markout sample set for later evaluation.

        The manifest stores exact markout IDs as well as a hash of every
        economically relevant value.  Rows inserted later inside the same
        wall-clock interval therefore cannot change an existing artifact.
        """
        if trained_through < trained_from:
            raise ValueError("markout model trained_through precedes trained_from")
        conn = self.db.connect_read_only()
        try:
            rows = [dict(row) for row in conn.execute(
                """SELECT m.*,o.queue_ahead,o.metadata_json AS order_metadata_json
                     FROM maker_fill_markout m
                     JOIN maker_fill f ON f.fill_id=m.fill_id
                     JOIN maker_order o ON o.order_id=f.order_id
                    WHERE m.mode='shadow' AND m.strategy_version=?
                      AND m.data_quality_version=? AND m.feed_complete=1
                      AND m.signed_markout IS NOT NULL
                      AND m.observed_at>=? AND m.observed_at<=?
                    ORDER BY m.markout_id""",
                (
                    str(strategy_version), str(data_quality_version),
                    iso_utc(trained_from), iso_utc(trained_through),
                ),
            ).fetchall()]
        finally:
            conn.close()
        if not rows:
            raise ValueError("markout model artifact has no complete samples")
        for row in rows:
            try:
                metadata = json.loads(str(row.pop("order_metadata_json") or "{}"))
                diagnostics = metadata.get("quote_diagnostics") or {}
            except (TypeError, json.JSONDecodeError):
                diagnostics = {}
            best_bid = diagnostics.get("best_bid")
            best_ask = diagnostics.get("best_ask")
            spread = (
                max(0.0, float(best_ask) - float(best_bid)) * 100.0
                if best_bid is not None and best_ask is not None else 0.0
            )
            row["category"] = str(diagnostics.get("category") or "unknown")
            row["market_phase"] = str(diagnostics.get("market_phase") or "unknown")
            row["spread_cents"] = spread
            row["queue_ahead_shares"] = max(
                0.0, float(diagnostics.get("queue_ahead_shares") or row.get("queue_ahead") or 0.0),
            )
            row["book_depth_usdc"] = max(
                0.0, float(diagnostics.get("book_depth_usdc") or 0.0),
            )
        sample_ids = [str(row["markout_id"]) for row in rows]
        sample_payload = self._markout_artifact_content(rows)
        content_hash = hashlib.sha256(stable_json(sample_payload).encode("utf-8")).hexdigest()
        artifact_id = stable_id("maker_markout_model_artifact", {
            "source_mode": "shadow",
            "strategy_version": str(strategy_version),
            "data_quality_version": str(data_quality_version),
            "trained_from": iso_utc(trained_from),
            "trained_through": iso_utc(trained_through),
            "sample_ids": sample_ids,
            "content_sha256": content_hash,
            "model_schema": "side-price-decile-hierarchical-v1",
        })
        created = created_at or utc_now()
        with self.db.transaction() as conn:
            conn.execute(
                """INSERT OR IGNORE INTO maker_markout_model_artifact(
                       artifact_id,source_mode,strategy_version,data_quality_version,
                       trained_from,trained_through,sample_count,sample_ids_json,
                       sample_payload_json,content_sha256,model_schema,created_at,metadata_json
                   ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    artifact_id, "shadow", str(strategy_version),
                    str(data_quality_version), iso_utc(trained_from),
                    iso_utc(trained_through), len(sample_ids), stable_json(sample_ids),
                    stable_json(sample_payload), content_hash,
                    "side-price-decile-hierarchical-v1",
                    iso_utc(created), stable_json({"horizons": [1, 10, 60, 300]}),
                ),
            )
        return self.load_markout_model_artifact(artifact_id)[0]

    def load_markout_model_artifact(
        self,
        artifact_id: str,
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        conn = self.db.connect_read_only()
        try:
            manifest_row = conn.execute(
                "SELECT * FROM maker_markout_model_artifact WHERE artifact_id=?",
                (str(artifact_id),),
            ).fetchone()
            if manifest_row is None:
                raise KeyError(f"unknown markout model artifact: {artifact_id}")
            manifest = dict(manifest_row)
            try:
                sample_ids = json.loads(str(manifest["sample_ids_json"]))
                sample_payload = json.loads(str(manifest["sample_payload_json"]))
            except json.JSONDecodeError as exc:
                raise RuntimeError("markout model artifact sample manifest is invalid") from exc
            if not isinstance(sample_ids, list) or any(
                not isinstance(value, str) or not value for value in sample_ids
            ):
                raise RuntimeError("markout model artifact sample IDs are invalid")
            if not isinstance(sample_payload, list) or len(sample_payload) != len(sample_ids):
                raise RuntimeError("markout model artifact sample payload is invalid")
            rows = [dict(row) for row in conn.execute(
                """SELECT m.* FROM maker_fill_markout m
                     JOIN json_each(?) sample ON sample.value=m.markout_id
                     ORDER BY m.markout_id""",
                (stable_json(sample_ids),),
            ).fetchall()]
        finally:
            conn.close()
        if len(rows) != int(manifest["sample_count"]) or len(rows) != len(sample_ids):
            raise RuntimeError("markout model artifact sample set is incomplete")
        if any(
            str(row["mode"]) != str(manifest["source_mode"])
            or str(row["strategy_version"]) != str(manifest["strategy_version"])
            or str(row["data_quality_version"]) != str(manifest["data_quality_version"])
            for row in rows
        ):
            raise RuntimeError("markout model artifact source identity mismatch")
        payload_by_id = {
            str(item.get("markout_id")): item
            for item in sample_payload if isinstance(item, dict)
        }
        if set(payload_by_id) != set(sample_ids):
            raise RuntimeError("markout model artifact payload identity mismatch")
        enriched_rows = []
        for row in rows:
            payload = payload_by_id[str(row["markout_id"])]
            enriched = dict(row)
            for field in (
                "category", "market_phase", "spread_cents",
                "queue_ahead_shares", "book_depth_usdc",
            ):
                enriched[field] = payload[field]
            enriched_rows.append(enriched)
        if self._markout_artifact_hash(enriched_rows) != str(manifest["content_sha256"]):
            raise RuntimeError("markout model artifact content hash mismatch")
        return manifest, enriched_rows

    def record_reward_receipt(
        self,
        *,
        external_reward_id: str,
        market_id: str,
        event_id: str,
        reward_period: str,
        amount_usdc: float,
        received_at: datetime,
        source: str,
        strategy_version: str,
        data_quality_version: str,
        account_snapshot_id: str = "",
        tx_hash: str = "",
        metadata: Mapping[str, Any] | None = None,
    ) -> str:
        if not external_reward_id or not market_id or not reward_period or not source:
            raise ValueError("maker reward receipt identity is incomplete")
        if not math.isfinite(float(amount_usdc)) or amount_usdc <= 0:
            raise ValueError("maker reward amount must be positive")
        receipt_id = stable_id("maker_reward_receipt", {
            "external_reward_id": external_reward_id,
            "market_id": market_id,
            "reward_period": reward_period,
        })
        with self.db.transaction() as conn:
            conn.execute(
                """INSERT OR IGNORE INTO maker_reward_receipt(
                       receipt_id,external_reward_id,mode,market_id,event_id,reward_period,
                       amount_usdc,received_at,source,account_snapshot_id,tx_hash,
                       strategy_version,data_quality_version,metadata_json
                   ) VALUES(?,?,'live',?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    receipt_id,
                    external_reward_id,
                    market_id,
                    event_id,
                    reward_period,
                    float(amount_usdc),
                    iso_utc(received_at),
                    source,
                    account_snapshot_id,
                    tx_hash,
                    strategy_version,
                    data_quality_version,
                    stable_json(dict(metadata or {})),
                ),
            )
        return receipt_id

    def _record_fill_in_transaction(
        self,
        conn,
        order,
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
        order_id = str(order["order_id"])
        dedupe = source_event_id or exchange_trade_id or stable_id(
            "maker_fill_source",
            {"order": order_id, "time": iso_utc(occurred_at), "size": fill_size},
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

    def open_inventory_tokens(
        self,
        mode: ExecutionMode,
        *,
        strategy_version: str | None = None,
        data_quality_version: str | None = None,
    ) -> list[str]:
        conn = self.db.connect_read_only()
        try:
            if strategy_version is not None and data_quality_version is not None:
                rows = conn.execute(
                    """SELECT token_id FROM maker_inventory_versioned
                         WHERE mode=? AND strategy_version=? AND data_quality_version=?
                           AND ABS(shares)>1e-9
                         ORDER BY token_id""",
                    (mode.value, strategy_version, data_quality_version),
                ).fetchall()
                return [str(row["token_id"]) for row in rows]
            rows = conn.execute(
                """SELECT legacy.token_id FROM maker_inventory legacy
                     WHERE legacy.mode=? AND ABS(legacy.shares)>1e-9
                       AND NOT EXISTS (
                           SELECT 1 FROM maker_inventory_versioned versioned
                            WHERE versioned.mode=legacy.mode
                              AND versioned.token_id=legacy.token_id
                       )
                     UNION
                   SELECT versioned.token_id FROM maker_inventory_versioned versioned
                     WHERE versioned.mode=? AND ABS(versioned.shares)>1e-9
                       AND NOT EXISTS (
                           SELECT 1 FROM maker_evidence_invalidation invalidation
                            WHERE invalidation.mode=versioned.mode
                              AND invalidation.strategy_version=versioned.strategy_version
                              AND invalidation.data_quality_version=versioned.data_quality_version
                       )
                     ORDER BY token_id""",
                (mode.value, mode.value),
            ).fetchall()
            return [str(row["token_id"]) for row in rows]
        finally:
            conn.close()

    def invalidate_legacy_shadow_fill_evidence(
        self,
        *,
        now: datetime | None = None,
    ) -> int:
        """Quarantine every evidence lineage produced by the non-atomic v1 model."""

        now = now or utc_now()
        reason = "trade-through-queue-v1 queue replay was non-atomic"
        invalidated_at = iso_utc(now)
        inserted = 0
        with self.db.transaction() as conn:
            versions = conn.execute(
                """SELECT DISTINCT strategy_version,data_quality_version
                     FROM maker_fill
                    WHERE mode='shadow' AND metadata_json LIKE
                    '%\"model\":\"trade-through-queue-v1\"%'"""
            ).fetchall()
            for row in versions:
                strategy_version = str(row["strategy_version"])
                data_quality_version = str(row["data_quality_version"])
                invalidation_id = stable_id("maker_evidence_invalidation", {
                    "mode": "shadow",
                    "strategy_version": strategy_version,
                    "data_quality_version": data_quality_version,
                    "reason": reason,
                })
                inserted += conn.execute(
                    """INSERT OR IGNORE INTO maker_evidence_invalidation(
                           invalidation_id,mode,strategy_version,data_quality_version,
                           reason,invalidated_at,metadata_json
                       ) VALUES(?,?,?,?,?,?,?)""",
                    (
                        invalidation_id,
                        "shadow",
                        strategy_version,
                        data_quality_version,
                        reason,
                        invalidated_at,
                        stable_json({"invalidated_fill_model": "trade-through-queue-v1"}),
                    ),
                ).rowcount
        return inserted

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
                """SELECT legacy.token_id,legacy.shares,legacy.cost_basis_usdc,
                          legacy.realized_pnl_usdc,legacy.fee_usdc,legacy.rebate_usdc
                     FROM maker_inventory legacy
                    WHERE legacy.mode=? AND NOT EXISTS (
                        SELECT 1 FROM maker_inventory_versioned versioned
                         WHERE versioned.mode=legacy.mode
                           AND versioned.token_id=legacy.token_id
                    )
                    UNION ALL
                   SELECT versioned.token_id,versioned.shares,versioned.cost_basis_usdc,
                          versioned.realized_pnl_usdc,versioned.fee_usdc,versioned.rebate_usdc
                     FROM maker_inventory_versioned versioned
                    WHERE versioned.mode=? AND NOT EXISTS (
                        SELECT 1 FROM maker_evidence_invalidation invalidation
                         WHERE invalidation.mode=versioned.mode
                           AND invalidation.strategy_version=versioned.strategy_version
                           AND invalidation.data_quality_version=versioned.data_quality_version
                    )""",
                (mode.value, mode.value),
            ).fetchall()
            active = conn.execute(
                """SELECT COALESCE(SUM(
                       CASE WHEN side='BUY' THEN price*(size-filled_size) ELSE 0 END
                   ),0) FROM maker_order
                     WHERE mode=? AND status IN
                     ('PENDING','RESTING','PARTIAL','CANCEL_PENDING','ACK_UNKNOWN')
                       AND NOT EXISTS (
                           SELECT 1 FROM maker_evidence_invalidation invalidation
                            WHERE invalidation.mode=maker_order.mode
                              AND invalidation.strategy_version=maker_order.strategy_version
                              AND invalidation.data_quality_version=maker_order.data_quality_version
                       )""",
                (mode.value,),
            ).fetchone()[0]
            fill_count = conn.execute(
                """SELECT COUNT(*) FROM maker_fill
                    WHERE mode=? AND NOT EXISTS (
                        SELECT 1 FROM maker_evidence_invalidation invalidation
                         WHERE invalidation.mode=maker_fill.mode
                           AND invalidation.strategy_version=maker_fill.strategy_version
                           AND invalidation.data_quality_version=maker_fill.data_quality_version
                    )""",
                (mode.value,),
            ).fetchone()[0]
            untrusted_fill_count = conn.execute(
                """SELECT COUNT(*) FROM maker_fill
                    WHERE mode=? AND metadata_json LIKE
                    '%\"model\":\"trade-through-queue-v1\"%'""",
                (mode.value,),
            ).fetchone()[0]
        finally:
            conn.close()
        metrics = self._calculate_metrics(
            inventories,
            active=float(active or 0),
            fill_count=int(fill_count),
            mid_prices=mid_prices,
            terminal_prices=terminal_prices,
        )
        metrics.update({
            "trusted_for_admission": int(untrusted_fill_count) == 0,
            "untrusted_fill_count": int(untrusted_fill_count),
            "quality_note": (
                "invalidated trade-through-queue-v1 Shadow evidence excluded from metrics"
                if untrusted_fill_count else ""
            ),
        })
        return metrics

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
