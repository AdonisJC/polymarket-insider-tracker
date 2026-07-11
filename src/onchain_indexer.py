"""
Polygon on-chain indexer for Polymarket exchange fills.

This layer is intentionally independent from the Data API cache.  The Data API
is fast and rich, but it cannot be treated as a complete source.  Exchange
OrderFilled logs are the authoritative trade receipt, so this indexer keeps a
confirmed block cursor and stores every decoded fill it sees.
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional

import requests

from data_cache import PolymarketDataCache


ORDER_FILLED_V1_TOPIC = "0xd0a08e8c493f9c94f29311604c9de1b4e8c8d4c06bd0c789af57f2d65bfec0f6"
ORDER_FILLED_V2_TOPIC = "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee"

DEFAULT_EXCHANGE_ADDRESSES = ",".join(
    [
        # Current CTF Exchange V2 contracts from the Polymarket contracts docs.
        "0xE111180000d2663C0091e4f400237545B87B996B",
        "0xe2222d279d744050d28e00520010520000310F59",
        # Legacy CTF exchange contracts are still active in the historical feed.
        "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E",
        "0xC5d563A36AE78145C45a50134d48A1215220f80a",
    ]
)

DEFAULT_RPC_URLS = [
    "https://polygon-bor-rpc.publicnode.com",
    "https://polygon.api.onfinality.io/public",
    "https://polygon.publicnode.com",
]


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def _split_env(name: str, default: str) -> List[str]:
    return [item.strip() for item in os.getenv(name, default).split(",") if item.strip()]


def _clean_hex(value: str | None) -> str:
    if not value:
        return ""
    value = str(value)
    return value[2:] if value.startswith("0x") else value


def _hex_to_int(value: str | None) -> int:
    if value is None:
        return 0
    try:
        return int(value, 16) if str(value).startswith("0x") else int(value)
    except (TypeError, ValueError):
        return 0


def _topic_address(topic: str | None) -> str:
    raw = _clean_hex(topic)
    if len(raw) < 40:
        return ""
    return "0x" + raw[-40:].lower()


def _chunks(data_hex: str) -> List[str]:
    raw = _clean_hex(data_hex)
    return [raw[idx : idx + 64] for idx in range(0, len(raw), 64) if len(raw[idx : idx + 64]) == 64]


def _word_int(word: str) -> int:
    try:
        return int(word, 16)
    except (TypeError, ValueError):
        return 0


def _amount(value: int) -> float:
    return value / 1_000_000


@dataclass
class RpcResult:
    url: str
    data: object


class PolygonRpc:
    def __init__(self, urls: Iterable[str]):
        self.urls = [url for url in urls if url]
        if not self.urls:
            raise RuntimeError("No Polygon RPC URL configured")
        self._url_index = 0
        self.session = requests.Session()

    @property
    def url(self) -> str:
        return self.urls[self._url_index % len(self.urls)]

    def call(self, method: str, params: List, timeout: int = 30):
        last_error: Optional[Exception] = None
        for attempt in range(len(self.urls)):
            url = self.urls[(self._url_index + attempt) % len(self.urls)]
            try:
                response = self.session.post(
                    url,
                    json={"jsonrpc": "2.0", "id": int(time.time() * 1000) % 1_000_000, "method": method, "params": params},
                    timeout=timeout,
                )
                response.raise_for_status()
                payload = response.json()
                if payload.get("error"):
                    raise RuntimeError(payload["error"])
                self._url_index = (self._url_index + attempt) % len(self.urls)
                return payload.get("result")
            except Exception as exc:
                last_error = exc
                continue
        raise RuntimeError(f"RPC {method} failed against all endpoints: {last_error}")

    def batch(self, requests_payload: List[Dict], timeout: int = 60) -> List:
        if not requests_payload:
            return []
        last_error: Optional[Exception] = None
        for attempt in range(len(self.urls)):
            url = self.urls[(self._url_index + attempt) % len(self.urls)]
            try:
                response = self.session.post(url, json=requests_payload, timeout=timeout)
                response.raise_for_status()
                payload = response.json()
                if not isinstance(payload, list):
                    raise RuntimeError(f"unexpected batch response: {payload}")
                errors = [item.get("error") for item in payload if isinstance(item, dict) and item.get("error")]
                if errors:
                    raise RuntimeError(errors[0])
                self._url_index = (self._url_index + attempt) % len(self.urls)
                return payload
            except Exception as exc:
                last_error = exc
                continue
        raise RuntimeError(f"RPC batch failed against all endpoints: {last_error}")


class OnchainTradeIndexer:
    STATE_KEY = "onchain:last_scanned_block"

    def __init__(self, cache: PolymarketDataCache | None = None):
        rpc_urls = _split_env("POLYMARKET_ONCHAIN_RPC_URLS", "")
        single_rpc = os.getenv("POLYMARKET_ONCHAIN_RPC_URL") or os.getenv("POLYGON_RPC_URL")
        if single_rpc:
            rpc_urls.insert(0, single_rpc)
        if not rpc_urls:
            rpc_urls = DEFAULT_RPC_URLS

        self.cache = cache or PolymarketDataCache.default()
        self.rpc = PolygonRpc(rpc_urls)
        self.exchange_addresses = _split_env("POLYMARKET_ONCHAIN_EXCHANGE_ADDRESSES", DEFAULT_EXCHANGE_ADDRESSES)
        self.confirmations = _env_int("POLYMARKET_ONCHAIN_CONFIRMATIONS", 20)
        self.chunk_blocks = max(1, _env_int("POLYMARKET_ONCHAIN_CHUNK_BLOCKS", 200))
        self.max_blocks_per_run = max(1, _env_int("POLYMARKET_ONCHAIN_MAX_BLOCKS_PER_RUN", 6000))
        self.initial_lookback_blocks = max(1, _env_int("POLYMARKET_ONCHAIN_INITIAL_LOOKBACK_BLOCKS", 6000))
        self.enabled = os.getenv("POLYMARKET_ONCHAIN_INDEXER_ENABLED", "1").lower() not in {"0", "false", "no"}
        self._block_ts_cache: Dict[int, int] = {}

    def run(self) -> Dict:
        lock_handle = None
        try:
            try:
                import fcntl

                lock_path = os.path.join(os.path.dirname(self.cache.db_path), "onchain_indexer.lock")
                os.makedirs(os.path.dirname(lock_path), exist_ok=True)
                lock_handle = open(lock_path, "w", encoding="utf-8")
                fcntl.flock(lock_handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                lock_handle.write(f"{os.getpid()} {int(time.time())}\n")
                lock_handle.flush()
            except ImportError:
                lock_handle = None
            except BlockingIOError:
                return {
                    "enabled": self.enabled,
                    "locked": True,
                    "stored": 0,
                    "decoded": 0,
                    "scanned_blocks": 0,
                    "notification": "On-chain indexer already running",
                }
            return self._run_unlocked()
        finally:
            if lock_handle:
                try:
                    import fcntl

                    fcntl.flock(lock_handle, fcntl.LOCK_UN)
                finally:
                    lock_handle.close()

    def _run_unlocked(self) -> Dict:
        if not self.enabled:
            return {"enabled": False, "stored": 0, "notification": "On-chain indexer disabled"}

        self._refresh_token_map_from_global_cache()

        latest = _hex_to_int(self.rpc.call("eth_blockNumber", []))
        safe_latest = max(0, latest - self.confirmations)
        last_state = self.cache.get_state(self.STATE_KEY)
        if last_state:
            from_block = int(last_state) + 1
        else:
            from_block = max(0, safe_latest - self.initial_lookback_blocks)

        if from_block > safe_latest:
            stats = self.cache.stats().get("onchain_order_fills", {})
            return {
                "enabled": True,
                "rpc_url": self.rpc.url,
                "latest_block": latest,
                "safe_latest_block": safe_latest,
                "from_block": from_block,
                "to_block": safe_latest,
                "scanned_blocks": 0,
                "decoded": 0,
                "stored": 0,
                "cache_after": stats,
                "notification": "On-chain indexer already current",
            }

        to_block = min(safe_latest, from_block + self.max_blocks_per_run - 1)
        total_logs = 0
        total_decoded = 0
        total_stored = 0
        failed_chunks: List[str] = []
        current = from_block

        while current <= to_block:
            chunk_to = min(to_block, current + self.chunk_blocks - 1)
            try:
                logs = self._get_order_filled_logs(current, chunk_to)
                total_logs += len(logs)
                fills = self._decode_logs(logs)
                total_decoded += len(fills)
                total_stored += self.cache.store_onchain_order_fills(fills)
                self.cache.set_state(self.STATE_KEY, str(chunk_to))
            except Exception as exc:
                failed_chunks.append(f"{current}-{chunk_to}: {exc}")
                break
            current = chunk_to + 1

        stats = self.cache.stats().get("onchain_order_fills", {})
        event_ts = stats.get("max_event_ts")
        event_lag_seconds = int(time.time()) - event_ts if event_ts else None
        result = {
            "enabled": True,
            "rpc_url": self.rpc.url,
            "latest_block": latest,
            "safe_latest_block": safe_latest,
            "from_block": from_block,
            "to_block": current - 1,
            "target_to_block": to_block,
            "scanned_blocks": max(0, current - from_block),
            "logs": total_logs,
            "decoded": total_decoded,
            "stored": total_stored,
            "failed_chunks": failed_chunks,
            "cache_after": stats,
            "event_lag_seconds": event_lag_seconds,
        }
        if failed_chunks:
            result["error"] = failed_chunks[0]
        return result

    def _get_order_filled_logs(self, from_block: int, to_block: int) -> List[Dict]:
        params = [
            {
                "fromBlock": hex(from_block),
                "toBlock": hex(to_block),
                "address": self.exchange_addresses,
                "topics": [[ORDER_FILLED_V1_TOPIC, ORDER_FILLED_V2_TOPIC]],
            }
        ]
        logs = self.rpc.call("eth_getLogs", params, timeout=90) or []
        return logs if isinstance(logs, list) else []

    def _decode_logs(self, logs: Iterable[Dict]) -> List[Dict]:
        logs = list(logs)
        block_numbers = sorted({_hex_to_int(log.get("blockNumber")) for log in logs})
        self._load_block_timestamps(block_numbers)

        fills = []
        for log in logs:
            decoded = self._decode_log(log)
            if decoded:
                fills.append(decoded)
        if fills:
            token_map = self.cache.get_token_map(fill.get("asset_id") for fill in fills if fill.get("asset_id"))
            for fill in fills:
                mapping = token_map.get(str(fill.get("asset_id") or ""))
                if mapping:
                    fill.update(
                        {
                            "market_slug": mapping.get("market_slug") or "",
                            "market_title": mapping.get("market_title") or "",
                            "outcome": mapping.get("outcome") or "",
                            "condition_id": mapping.get("condition_id") or "",
                        }
                    )
        return fills

    def _decode_log(self, log: Dict) -> Optional[Dict]:
        topics = [str(topic).lower() for topic in log.get("topics") or []]
        if len(topics) < 4:
            return None

        topic0 = topics[0]
        if topic0 == ORDER_FILLED_V1_TOPIC:
            return self._decode_v1(log, topics)
        if topic0 == ORDER_FILLED_V2_TOPIC:
            return self._decode_v2(log, topics)
        return None

    def _decode_v1(self, log: Dict, topics: List[str]) -> Optional[Dict]:
        words = _chunks(log.get("data") or "")
        if len(words) < 5:
            return None

        maker_asset_id = _word_int(words[0])
        taker_asset_id = _word_int(words[1])
        maker_amount = _word_int(words[2])
        taker_amount = _word_int(words[3])
        fee = _word_int(words[4])

        side = "BUY" if maker_asset_id == 0 else "SELL" if taker_asset_id == 0 else "UNKNOWN"
        asset_id = taker_asset_id if maker_asset_id == 0 else maker_asset_id if taker_asset_id == 0 else maker_asset_id
        size_raw = taker_amount if maker_asset_id == 0 else maker_amount if taker_asset_id == 0 else 0
        usdc_raw = maker_amount if maker_asset_id == 0 else taker_amount if taker_asset_id == 0 else 0
        return self._base_fill(
            log,
            topics,
            version="v1",
            side=side,
            asset_id=asset_id,
            maker_asset_id=maker_asset_id,
            taker_asset_id=taker_asset_id,
            maker_amount=maker_amount,
            taker_amount=taker_amount,
            fee=fee,
            size_raw=size_raw,
            usdc_raw=usdc_raw,
        )

    def _decode_v2(self, log: Dict, topics: List[str]) -> Optional[Dict]:
        words = _chunks(log.get("data") or "")
        if len(words) < 7:
            return None

        side_raw = _word_int(words[0])
        token_id = _word_int(words[1])
        maker_amount = _word_int(words[2])
        taker_amount = _word_int(words[3])
        fee = _word_int(words[4])
        builder = "0x" + words[5]
        metadata = "0x" + words[6]

        side = "BUY" if side_raw == 0 else "SELL" if side_raw == 1 else f"UNKNOWN_{side_raw}"
        usdc_raw = maker_amount if side == "BUY" else taker_amount if side == "SELL" else 0
        size_raw = taker_amount if side == "BUY" else maker_amount if side == "SELL" else 0
        fill = self._base_fill(
            log,
            topics,
            version="v2",
            side=side,
            asset_id=token_id,
            maker_asset_id=0 if side == "BUY" else token_id,
            taker_asset_id=token_id if side == "BUY" else 0,
            maker_amount=maker_amount,
            taker_amount=taker_amount,
            fee=fee,
            size_raw=size_raw,
            usdc_raw=usdc_raw,
        )
        if fill:
            fill["side_raw"] = side_raw
            fill["builder"] = builder
            fill["metadata"] = metadata
        return fill

    def _base_fill(
        self,
        log: Dict,
        topics: List[str],
        *,
        version: str,
        side: str,
        asset_id: int,
        maker_asset_id: int,
        taker_asset_id: int,
        maker_amount: int,
        taker_amount: int,
        fee: int,
        size_raw: int,
        usdc_raw: int,
    ) -> Dict:
        block_number = _hex_to_int(log.get("blockNumber"))
        log_index = _hex_to_int(log.get("logIndex"))
        tx_hash = str(log.get("transactionHash") or "").lower()
        maker = _topic_address(topics[2])
        taker = _topic_address(topics[3])
        timestamp = self._block_ts_cache.get(block_number)
        size = _amount(size_raw) if size_raw else 0.0
        usdc_size = _amount(usdc_raw) if usdc_raw else 0.0
        price = usdc_size / size if size else 0.0

        return {
            "record_id": f"onchain:{str(log.get('address') or '').lower()}:{block_number}:{log_index}",
            "source": "polygon_order_filled",
            "event_version": version,
            "exchange_address": str(log.get("address") or "").lower(),
            "block_number": block_number,
            "log_index": log_index,
            "transaction_hash": tx_hash,
            "timestamp": timestamp,
            "order_hash": topics[1],
            "maker": maker,
            "taker": taker,
            "trader": maker,
            "side": side,
            "asset_id": str(asset_id) if asset_id else "",
            "maker_asset_id": str(maker_asset_id),
            "taker_asset_id": str(taker_asset_id),
            "maker_amount_filled": str(maker_amount),
            "taker_amount_filled": str(taker_amount),
            "fee": str(fee),
            "price": round(price, 8) if price else 0.0,
            "size": size,
            "usdc_size": usdc_size,
        }

    def _load_block_timestamps(self, block_numbers: Iterable[int]) -> None:
        missing = [block for block in block_numbers if block and block not in self._block_ts_cache]
        if not missing:
            return
        batch = [
            {
                "jsonrpc": "2.0",
                "id": idx,
                "method": "eth_getBlockByNumber",
                "params": [hex(block), False],
            }
            for idx, block in enumerate(missing)
        ]
        responses = self.rpc.batch(batch, timeout=90)
        by_id = {item.get("id"): item.get("result") for item in responses if isinstance(item, dict)}
        for idx, block in enumerate(missing):
            payload = by_id.get(idx)
            if payload and payload.get("timestamp"):
                self._block_ts_cache[block] = _hex_to_int(payload.get("timestamp"))

    def _refresh_token_map_from_global_cache(self) -> int:
        start_ts = int(time.time()) - _env_int("POLYMARKET_ONCHAIN_TOKEN_MAP_LOOKBACK_SECONDS", 14 * 24 * 3600)
        limit = _env_int("POLYMARKET_ONCHAIN_TOKEN_MAP_GLOBAL_LIMIT", 50000)
        try:
            records = self.cache.get_global_trades(start_ts, limit=limit)
            return self.cache.upsert_token_map(records)
        except Exception:
            return 0
