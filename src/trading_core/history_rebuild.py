"""Rebuild account economics from complete official activity without inventing transfers."""

from __future__ import annotations

import json
from typing import Any, Mapping

from .contracts import ContractError, iso_utc, stable_id, stable_json, utc_now
from .database import TradingCoreDB


def _float(row: Mapping[str, Any], *names: str) -> float:
    for name in names:
        value = row.get(name)
        if value not in {None, ""}:
            try:
                return float(value)
            except (TypeError, ValueError):
                pass
    return 0.0


class AccountHistoryRebuilder:
    """Produce a deterministic reconstruction report, not guessed journal entries."""

    def __init__(self, db: TradingCoreDB):
        self.db = db

    def run(self) -> Mapping[str, Any]:
        conn = self.db.connect()
        try:
            watermark = conn.execute(
                """
                SELECT h.* FROM source_watermark_history h
                 WHERE h.source='polymarket_data_api' AND h.stream='account_activity'
                 ORDER BY h.checked_at DESC LIMIT 1
                """
            ).fetchone()
            if watermark is None or not bool(watermark["complete"]):
                raise ContractError("complete official account activity watermark is required")
            rows = conn.execute(
                """
                SELECT event_id,event_time,payload_json FROM canonical_event
                 WHERE source='account_activity'
                 ORDER BY event_time,event_id
                """
            ).fetchall()
            transfer_watermark = conn.execute(
                """
                SELECT h.* FROM source_watermark_history h
                 WHERE h.source='polygon' AND h.stream='pusd_account_transfers'
                 ORDER BY h.checked_at DESC LIMIT 1
                """
            ).fetchone()
            transfer_rows = conn.execute(
                """
                SELECT tx_hash,economic_side,notional_usdc,payload_json
                  FROM canonical_event WHERE source='polygon_pusd_transfer'
                """
            ).fetchall()
            latest_equity = conn.execute(
                "SELECT equity_usdc FROM account_snapshot ORDER BY observed_at DESC LIMIT 1"
            ).fetchone()
        finally:
            conn.close()

        inventory: dict[str, float] = {}
        cash_curve = 0.0
        minimum_cash = 0.0
        buy_cash = sell_cash = redeem_cash = 0.0
        trades = redeems = unknown = 0
        negative_inventory_events = []
        assets = set()
        trading_tx_hashes = set()
        for row in rows:
            payload = json.loads(str(row["payload_json"]))
            if payload.get("transactionHash"):
                trading_tx_hashes.add(str(payload["transactionHash"]).lower())
            kind = str(payload.get("type") or "").upper()
            token = str(payload.get("asset") or "")
            size = _float(payload, "size", "shares")
            price = _float(payload, "price")
            usdc = _float(payload, "usdcSize", "usdc_size", "amount", "value")
            if not usdc and size and price:
                usdc = size * price
            if token:
                assets.add(token)
            if kind == "TRADE":
                trades += 1
                side = str(payload.get("side") or "").upper()
                if side == "BUY":
                    buy_cash += usdc
                    cash_curve -= usdc
                    inventory[token] = inventory.get(token, 0.0) + size
                elif side == "SELL":
                    sell_cash += usdc
                    cash_curve += usdc
                    inventory[token] = inventory.get(token, 0.0) - size
                    if inventory[token] < -1e-6:
                        negative_inventory_events.append(str(row["event_id"]))
                else:
                    unknown += 1
            elif kind == "REDEEM":
                redeems += 1
                redeem_cash += usdc
                cash_curve += usdc
                if token and size:
                    inventory[token] = inventory.get(token, 0.0) - size
            else:
                unknown += 1
            minimum_cash = min(minimum_cash, cash_curve)

        residual_inventory = {key: value for key, value in inventory.items() if abs(value) > 1e-6}
        external_in = external_out = 0.0
        for transfer in transfer_rows:
            if str(transfer["tx_hash"]).lower() in trading_tx_hashes:
                continue
            if str(transfer["economic_side"]) == "IN":
                external_in += float(transfer["notional_usdc"])
            elif str(transfer["economic_side"]) == "OUT":
                external_out += float(transfer["notional_usdc"])
        lifetime_confirmed = False
        transfer_watermark_id = ""
        if transfer_watermark is not None and bool(transfer_watermark["complete"]):
            details = json.loads(str(transfer_watermark["details_json"] or "{}"))
            lifetime_confirmed = bool(details.get("lifetime_start_confirmed"))
            transfer_watermark_id = str(transfer_watermark["watermark_id"])
        external_net_capital = external_in - external_out
        equity_value = float(latest_equity["equity_usdc"]) if latest_equity is not None else None
        report = {
            "event_count": len(rows),
            "trade_count": trades,
            "redeem_count": redeems,
            "unknown_event_count": unknown,
            "unique_assets": len(assets),
            "buy_cash_out_usdc": buy_cash,
            "sell_cash_in_usdc": sell_cash,
            "redeem_cash_in_usdc": redeem_cash,
            "net_activity_cash_usdc": sell_cash + redeem_cash - buy_cash,
            "minimum_external_capital_required_usdc": -minimum_cash,
            "negative_inventory_event_count": len(negative_inventory_events),
            "negative_inventory_event_ids": negative_inventory_events[:100],
            "residual_inventory": residual_inventory,
            "external_capital_in_usdc": external_in,
            "external_capital_out_usdc": external_out,
            "external_net_capital_usdc": external_net_capital,
            "latest_equity_usdc": equity_value,
            "cashflow_complete": lifetime_confirmed,
            "cashflow_blocker": "" if lifetime_confirmed else "pUSD transfer scan does not have a confirmed lifetime start",
            "lifetime_pnl_usdc": (
                equity_value - external_net_capital
                if lifetime_confirmed and equity_value is not None
                else None
            ),
        }
        rebuild_id = stable_id(
            "history_rebuild",
            {
                "watermark_id": str(watermark["watermark_id"]),
                "transfer_watermark_id": transfer_watermark_id,
                "report": report,
            },
        )
        with self.db.transaction() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO history_rebuild_run(
                    rebuild_id,source_watermark_id,event_count,complete,report_json,created_at
                ) VALUES(?,?,?,?,?,?)
                """,
                (
                    rebuild_id,
                    str(watermark["watermark_id"]),
                    len(rows),
                    int(lifetime_confirmed),
                    stable_json(report),
                    iso_utc(utc_now()),
                ),
            )
        return {"rebuild_id": rebuild_id, **report}
