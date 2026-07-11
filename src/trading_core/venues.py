"""Execution venue adapters; authentication is injected, never read here."""

from __future__ import annotations

from typing import Any, Mapping

from .contracts import TradeIntent, stable_id
from .execution import PreflightResult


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


class PyClobVenue:
    """Minimal live FOK adapter around an authenticated py-clob-client.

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
