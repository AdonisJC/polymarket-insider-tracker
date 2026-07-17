"""Execution venue adapters; authentication is injected, never read here."""

from __future__ import annotations

import logging
from typing import Any, Mapping

from .contracts import TradeIntent, stable_id
from .execution import PreflightResult

LOGGER = logging.getLogger(__name__)


class ShadowVenue:
    """Deterministic simulated FOK venue using the already-walked real book."""

    def submit_fok(self, intent: TradeIntent, preflight: PreflightResult, attempt_id: str) -> Mapping[str, Any]:
        return {
            "status": "FILLED",
            "order_id": stable_id("shadow_order", {"attempt_id": attempt_id}),
            "shares": preflight.executable_shares,
            "price": preflight.vwap,
            "notional_usdc": preflight.executable_notional_usdc,
        }

    def submit_limit(
        self,
        token_id: str,
        side: str,
        price: float,
        size: float,
        *,
        post_only: bool = True,
        attempt_id: str = "",
    ) -> Mapping[str, Any]:
        return {
            "status": "RESTING",
            "order_id": stable_id("shadow_limit", {"attempt_id": attempt_id, "token_id": token_id, "side": side, "price": price}),
            "token_id": token_id,
            "side": side,
            "price": price,
            "size": size,
            "post_only": post_only,
        }

    def cancel_order(self, order_id: str) -> Mapping[str, Any]:
        return {"status": "CANCELED", "order_id": order_id}

    def cancel_all(self, token_id: str | None = None) -> Mapping[str, Any]:
        return {"status": "CANCELED", "token_id": token_id or "", "all": True}

    def get_open_orders(self, token_id: str | None = None) -> list[Mapping[str, Any]]:
        return []


class PyClobVenue:
    """Live adapter around an authenticated py-clob-client.

    Supports both FOK market orders (taker) and GTC/POST_ONLY limit orders (maker).
    Client construction, private keys, and geographic eligibility remain an
    operator/deployment responsibility.  This object receives a ready client
    and never logs credentials.
    """

    def __init__(self, client: Any):
        self.client = client

    def submit_fok(self, intent: TradeIntent, preflight: PreflightResult, attempt_id: str) -> Mapping[str, Any]:
        try:
            from py_clob_client.clob_types import MarketOrderArgs, OrderType
            from py_clob_client.constants import BUY, SELL
        except ImportError as exc:  # pragma: no cover - deployment dependency
            raise RuntimeError("py-clob-client is required for live execution") from exc
        side = BUY if intent.side == "BUY" else SELL
        amount = intent.amount_usdc if intent.side == "BUY" else float(intent.metadata["requested_shares"])
        order = self.client.create_market_order(
            MarketOrderArgs(
                token_id=intent.token_id,
                side=side,
                amount=amount,
                price=intent.max_price if intent.side == "BUY" else float(intent.metadata["min_price"]),
            )
        )
        response = self.client.post_order(order, OrderType.FOK)
        if not isinstance(response, Mapping):
            raise RuntimeError("CLOB returned a malformed order response")
        result = dict(response)
        result["attempt_id"] = attempt_id
        return result

    def submit_limit(
        self,
        token_id: str,
        side: str,
        price: float,
        size: float,
        *,
        post_only: bool = True,
        attempt_id: str = "",
    ) -> Mapping[str, Any]:
        try:
            from py_clob_client.clob_types import OrderArgs, OrderType
            from py_clob_client.constants import BUY, SELL
        except ImportError as exc:  # pragma: no cover - deployment dependency
            raise RuntimeError("py-clob-client is required for live execution") from exc
        normalized_side = side.upper()
        if normalized_side not in {"BUY", "SELL"}:
            raise ValueError("side must be BUY or SELL")
        clob_side = BUY if normalized_side == "BUY" else SELL
        order_args = OrderArgs(
            token_id=token_id,
            price=price,
            size=size,
            side=clob_side,
        )
        signed_order = self.client.create_order(order_args)
        response = self.client.post_order(signed_order, OrderType.GTC, post_only=post_only)
        if not isinstance(response, Mapping):
            raise RuntimeError("CLOB returned a malformed limit order response")
        result = dict(response)
        result["attempt_id"] = attempt_id
        result["post_only"] = post_only
        return result

    def cancel_order(self, order_id: str) -> Mapping[str, Any]:
        response = self.client.cancel(order_id)
        if not isinstance(response, Mapping):
            raise RuntimeError("CLOB returned a malformed cancel response")
        return dict(response)

    def cancel_all(self, token_id: str | None = None) -> Mapping[str, Any]:
        if token_id:
            return self.client.cancel_market_orders(token_id)
        return self.client.cancel_all()

    def get_open_orders(self, token_id: str | None = None) -> list[Mapping[str, Any]]:
        try:
            from py_clob_client.clob_types import OpenOrderParams
        except ImportError as exc:  # pragma: no cover - deployment dependency
            raise RuntimeError("py-clob-client is required for open-order reconciliation") from exc
        params = OpenOrderParams(asset_id=token_id) if token_id else OpenOrderParams()
        response = self.client.get_orders(params)
        if isinstance(response, list):
            return response
        if isinstance(response, Mapping):
            return response.get("orders", [])
        raise RuntimeError("CLOB returned a malformed open-orders response")
