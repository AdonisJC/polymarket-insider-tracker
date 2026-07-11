"""Build an authenticated py-clob-client for live order submission.

This module isolates credential handling and client construction from the
strategy layer.  It reads the same environment variables that the legacy
trade_executor used, so deployment does not need new env configuration.

Environment variables:
  POLYMARKET_PRIVATE_KEY   — EVM private key for signing
  POLYMARKET_FUNDER_ADDRESS — Wallet address that funds the CLOB account
  POLYMARKET_API_KEY       — CLOB API key (optional, derived if absent)
  POLYMARKET_API_SECRET    — CLOB API secret (optional, derived if absent)
  POLYMARKET_API_PASSPHRASE — CLOB API passphrase (optional, derived if absent)
  POLYMARKET_CHAIN_ID      — Polygon chain id (default 137)
  POLYMARKET_SIGNATURE_TYPE — 0=EOA, 1=Proxy, 2=Gnosis Safe (default 0)
"""

from __future__ import annotations

import logging
import os
from typing import Any

LOGGER = logging.getLogger(__name__)

CLOB_HOST = "https://clob.polymarket.com"
CHAIN_ID_POLYGON = 137


def build_clob_client() -> Any:
    """Construct and return an authenticated ClobClient.

    Raises RuntimeError if required environment variables are missing.
    """
    try:
        from py_clob_client.client import ClobClient
    except ImportError as exc:  # pragma: no cover - deployment dependency
        raise RuntimeError("py-clob-client is not installed") from exc

    private_key = os.getenv("POLYMARKET_PRIVATE_KEY", "")
    funder = os.getenv("POLYMARKET_FUNDER_ADDRESS") or os.getenv("POLYMARKET_WALLET_ADDRESS", "")
    chain_id = int(os.getenv("POLYMARKET_CHAIN_ID", str(CHAIN_ID_POLYGON)))
    signature_type = int(os.getenv("POLYMARKET_SIGNATURE_TYPE", "0"))

    if not private_key:
        raise RuntimeError("POLYMARKET_PRIVATE_KEY is required for live market making")
    if not funder:
        raise RuntimeError("POLYMARKET_FUNDER_ADDRESS or POLYMARKET_WALLET_ADDRESS is required")

    api_key = os.getenv("POLYMARKET_API_KEY", "")
    api_secret = os.getenv("POLYMARKET_API_SECRET", "")
    api_passphrase = os.getenv("POLYMARKET_API_PASSPHRASE", "")

    if api_key and api_secret and api_passphrase:
        creds_args: Any = None
        try:
            from py_clob_client.clob_types import ApiCreds
            creds_args = ApiCreds(
                api_key=api_key,
                api_secret=api_secret,
                api_passphrase=api_passphrase,
            )
        except ImportError:
            creds_args = {
                "api_key": api_key,
                "api_secret": api_secret,
                "api_passphrase": api_passphrase,
            }
        client = ClobClient(
            host=CLOB_HOST,
            key=private_key,
            chain_id=chain_id,
            creds=creds_args,
            signature_type=signature_type,
            funder=funder,
        )
    else:
        client = ClobClient(
            host=CLOB_HOST,
            key=private_key,
            chain_id=chain_id,
            signature_type=signature_type,
            funder=funder,
        )
        try:
            creds = client.create_or_derive_api_creds()
            client = ClobClient(
                host=CLOB_HOST,
                key=private_key,
                chain_id=chain_id,
                creds=creds,
                signature_type=signature_type,
                funder=funder,
            )
        except Exception as exc:
            LOGGER.warning("could not derive API creds: %s; using unauthenticated client", exc)

    LOGGER.info("CLOB client built for funder=%s chain=%d sig_type=%d", funder[:10] + "...", chain_id, signature_type)
    return client