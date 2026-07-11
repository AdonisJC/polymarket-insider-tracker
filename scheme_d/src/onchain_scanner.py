"""
onchain_scanner.py — Event-Driven Insider Detection (Hot Layer)

每 30 秒被 systemd timer 调用一次 (oneshot)。
扫描最近 2 个已确认块的 OrderFilled logs，做 O(1) condition 聚合，
触发判定写入 signal_queue 表。

设计原则:
  - 无状态进程: cursor 存 SQLite, 崩溃/重启零损失
  - 单一权威源: Polygon OrderFilled log (链上真账本)
  - 全市场覆盖: 不设 watchlist, 所有 condition 都被实时跟踪
  - 与现有 onchain_indexer 共享: PolygonRpc + 解码逻辑 + cache
"""

import os
import sys
import time
from collections import defaultdict
from typing import Dict, List, Optional, Set, Tuple

# 复用现有模块
from onchain_indexer import (
    PolygonRpc,
    ORDER_FILLED_V1_TOPIC,
    ORDER_FILLED_V2_TOPIC,
    DEFAULT_RPC_URLS,
    DEFAULT_EXCHANGE_ADDRESSES,
    _split_env,
    _env_int,
    _hex_to_int,
    _chunks,
    _word_int,
    _amount,
    _topic_address,
)
from data_cache import PolymarketDataCache


# =========================================================================
# 触发规则常量 (事件本征, 与地址无关)
# =========================================================================
# 集中度异常: condition 24h 内 <= N 个地址占总成交 >= P%
CONCENTRATION_MAX_ADDRESSES = int(os.getenv("SCANNER_CONCENTRATION_MAX_ADDRESSES", "5"))
CONCENTRATION_MIN_PCT = float(os.getenv("SCANNER_CONCENTRATION_MIN_PCT", "0.70"))

# 大额单笔: 单笔 BUY >= $N
LARGE_BUY_MIN_USDC = float(os.getenv("SCANNER_LARGE_BUY_MIN_USDC", "5000"))

# 价格驱动: 5 分钟内价格变动 >= P% 且单边成交 >= $N
PRICE_MOVE_MIN_PCT = float(os.getenv("SCANNER_PRICE_MOVE_MIN_PCT", "0.08"))
PRICE_MOVE_MIN_USDC = float(os.getenv("SCANNER_PRICE_MOVE_MIN_USDC", "3000"))

# 扫描参数 — 默认值由 OnchainScanner.__init__ 读取
SCANNER_STATE_KEY = "scanner:last_scanned_block"
SCANNER_MAX_BLOCKS_PER_RUN_DEFAULT = 200  # 单次最多追 200 块, 避免长断后被卡死


# =========================================================================
# Condition 聚合状态 (存 SQLite, 不存内存)
# =========================================================================
class ConditionStats:
    """单个 condition 的 24h 聚合统计, 从 onchain_order_fills 表实时计算。"""

    @staticmethod
    def compute_for_condition(cache: PolymarketDataCache,
                              asset_id: str,
                              hours: float = 24.0) -> Optional[Dict]:
        """从 onchain_order_fills 表聚合一个 asset_id 的 24h 统计。

        返回 None 表示无数据或查询失败。
        """
        cutoff_ts = int(time.time()) - int(hours * 3600)
        try:
            with cache._lock, cache._connect() as conn:
                row = conn.execute(
                    """
                    SELECT
                        COUNT(*) AS fill_count,
                        COUNT(DISTINCT maker) AS address_count,
                        SUM(CASE WHEN side = 'BUY' THEN usdc_size ELSE 0 END) AS buy_volume,
                        SUM(usdc_size) AS total_volume,
                        MAX(usdc_size) AS max_single_usdc,
                        SUM(CASE WHEN side = 'BUY' THEN 1 ELSE 0 END) AS buy_count,
                        SUM(CASE WHEN side = 'SELL' THEN 1 ELSE 0 END) AS sell_count,
                        MIN(CASE WHEN side = 'BUY' AND price > 0 THEN price END) AS buy_price_min,
                        MAX(CASE WHEN side = 'BUY' AND price > 0 THEN price END) AS buy_price_max,
                        MIN(CASE WHEN side = 'SELL' AND price > 0 THEN price END) AS sell_price_min,
                        MAX(CASE WHEN side = 'SELL' AND price > 0 THEN price END) AS sell_price_max,
                        MAX(timestamp) AS latest_ts
                    FROM onchain_order_fills
                    WHERE asset_id = ?
                      AND timestamp >= ?
                      AND usdc_size > 0
                    """,
                    (asset_id, cutoff_ts),
                ).fetchone()
        except Exception as exc:
            print(f"  ConditionStats query failed for {asset_id[:16]}...: {exc}")
            return None

        if not row or not row[0]:
            return None

        (fill_count, address_count, buy_volume, total_volume,
         max_single_usdc, buy_count, sell_count,
         buy_price_min, buy_price_max, sell_price_min, sell_price_max,
         latest_ts) = row

        total_volume = float(total_volume or 0)
        buy_volume = float(buy_volume or 0)
        buy_pct = buy_volume / total_volume if total_volume > 0 else 0.0

        # 价格变动
        price_range = 0.0
        if buy_price_min and buy_price_max and buy_price_min > 0:
            price_range = (buy_price_max - buy_price_min) / buy_price_min
        elif sell_price_min and sell_price_max and sell_price_min > 0:
            price_range = (sell_price_max - sell_price_min) / sell_price_min

        return {
            "asset_id": asset_id,
            "fill_count": int(fill_count or 0),
            "address_count": int(address_count or 0),
            "buy_volume": round(buy_volume, 2),
            "total_volume": round(total_volume, 2),
            "buy_pct": round(buy_pct, 4),
            "max_single_usdc": round(float(max_single_usdc or 0), 2),
            "buy_count": int(buy_count or 0),
            "sell_count": int(sell_count or 0),
            "buy_price_min": round(float(buy_price_min or 0), 6),
            "buy_price_max": round(float(buy_price_max or 0), 6),
            "sell_price_min": round(float(sell_price_min or 0), 6),
            "sell_price_max": round(float(sell_price_max or 0), 6),
            "price_range": round(price_range, 4),
            "latest_ts": int(latest_ts or 0),
        }


# =========================================================================
# 触发判定
# =========================================================================
def check_triggers(stats: Dict) -> List[str]:
    """对单个 condition 的聚合统计做触发判定, 返回触发的规则列表。

    三条 OR 触发:
      1. 集中度异常: address_count <= N AND buy_pct >= P
      2. 大额单笔: max_single_usdc >= $N (BUY)
      3. 价格驱动: price_range >= P AND buy_volume >= $N
    """
    triggers = []

    # 规则 1: 集中度异常
    if (stats["address_count"] <= CONCENTRATION_MAX_ADDRESSES
            and stats["buy_pct"] >= CONCENTRATION_MIN_PCT
            and stats["total_volume"] >= 500):  # 最低噪声门槛
        triggers.append("concentration")

    # 规则 2: 大额单笔
    if stats["max_single_usdc"] >= LARGE_BUY_MIN_USDC:
        triggers.append("large_buy")

    # 规则 3: 价格驱动
    if (stats["price_range"] >= PRICE_MOVE_MIN_PCT
            and stats["buy_volume"] >= PRICE_MOVE_MIN_USDC):
        triggers.append("price_move")

    return triggers


# =========================================================================
# Signal Queue (SQLite 表)
# =========================================================================
SIGNAL_QUEUE_DDL = """
CREATE TABLE IF NOT EXISTS signal_queue (
    signal_id INTEGER PRIMARY KEY AUTOINCREMENT,
    asset_id TEXT NOT NULL,
    trigger_reason TEXT NOT NULL,
    stats_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    scored_at INTEGER,
    score REAL,
    tier TEXT,
    decision TEXT,
    processed INTEGER DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_signal_queue_unprocessed
    ON signal_queue(processed, created_at);
CREATE INDEX IF NOT EXISTS idx_signal_queue_asset
    ON signal_queue(asset_id, created_at DESC);
"""


def ensure_signal_queue(cache: PolymarketDataCache) -> None:
    """确保 signal_queue 表存在。"""
    try:
        with cache._lock, cache._connect() as conn:
            conn.executescript(SIGNAL_QUEUE_DDL)
    except Exception as exc:
        print(f"  signal_queue DDL failed: {exc}")


def enqueue_signal(cache: PolymarketDataCache, asset_id: str,
                   trigger_reason: str, stats: Dict) -> int:
    """将触发信号写入队列。返回写入行数。"""
    import json
    now = int(time.time())
    try:
        with cache._lock, cache._connect() as conn:
            # 去重: 同一 asset_id 30 分钟内不重复入队
            recent = conn.execute(
                "SELECT signal_id FROM signal_queue "
                "WHERE asset_id = ? AND created_at > ? AND processed = 0",
                (asset_id, now - 1800),
            ).fetchone()
            if recent:
                return 0

            conn.execute(
                "INSERT INTO signal_queue (asset_id, trigger_reason, stats_json, created_at) "
                "VALUES (?, ?, ?, ?)",
                (asset_id, trigger_reason, json.dumps(stats, default=str), now),
            )
            return 1
    except Exception as exc:
        print(f"  enqueue_signal failed for {asset_id[:16]}...: {exc}")
        return 0


# =========================================================================
# OnchainScanner 主类
# =========================================================================
class OnchainScanner:
    """Event-driven insider detection scanner.

    每 30 秒被 systemd timer 调用:
      1. 从 RPC 拉最近 2~4 个块的 OrderFilled logs
      2. 解码 → 存储 (复用 OnchainTradeIndexer 的解码)
      3. 找出本次新出现的 asset_id (condition)
      4. 对每个新 asset_id 做 24h 聚合 + 触发判定
      5. 触发 → 写入 signal_queue
    """

    def __init__(self, cache: PolymarketDataCache | None = None):
        self.cache = cache or PolymarketDataCache.default()

        rpc_urls = _split_env("POLYMARKET_ONCHAIN_RPC_URLS", "")
        single_rpc = os.getenv("POLYMARKET_ONCHAIN_RPC_URL") or os.getenv("POLYGON_RPC_URL")
        if single_rpc:
            rpc_urls.insert(0, single_rpc)
        if not rpc_urls:
            rpc_urls = DEFAULT_RPC_URLS
        self.rpc = PolygonRpc(rpc_urls)
        self.exchange_addresses = _split_env(
            "POLYMARKET_ONCHAIN_EXCHANGE_ADDRESSES", DEFAULT_EXCHANGE_ADDRESSES,
        )
        self.confirmations = _env_int("SCANNER_CONFIRMATIONS", 20)
        # 初始回溯窗口 (无 cursor 时): 默认 4 个块 (~8 秒)
        self.initial_lookback_blocks = max(1, _env_int("SCANNER_INITIAL_LOOKBACK_BLOCKS", 4))
        # 单次追赶上限: 默认 200 块 (~400 秒), 防止长断后被 4 块/次 卡死
        self.max_blocks_per_run = max(1, _env_int("SCANNER_MAX_BLOCKS_PER_RUN",
                                                   SCANNER_MAX_BLOCKS_PER_RUN_DEFAULT))
        self._block_ts_cache: Dict[int, int] = {}

    def run(self) -> Dict:
        """主入口。返回扫描统计。"""
        ensure_signal_queue(self.cache)

        # The indexer owns Polygon RPC ingestion. Scanner consumes its durable cache,
        # avoiding duplicate archive-range requests and keeping one source of truth.
        indexer_state = self.cache.get_state("onchain:last_scanned_block")
        cache_backed = indexer_state is not None
        if cache_backed:
            safe_latest = max(0, int(indexer_state))
            latest = safe_latest
        else:
            latest = _hex_to_int(self.rpc.call("eth_blockNumber", []))
            safe_latest = max(0, latest - self.confirmations)

        last_state = self.cache.get_state(SCANNER_STATE_KEY)
        if last_state:
            from_block = int(last_state) + 1
        else:
            from_block = max(0, safe_latest - self.initial_lookback_blocks)

        if from_block > safe_latest:
            return {
                "scanned_blocks": 0,
                "decoded": 0,
                "stored": 0,
                "new_assets": 0,
                "triggers": 0,
                "signals_enqueued": 0,
                "status": "already_current",
            }

        # 关键修复: 用 max_blocks_per_run 而不是 initial_lookback_blocks 限制窗口
        # 这样长断后能逐步追赶上来, 而不是永远 4 块/次
        to_block = min(safe_latest, from_block + self.max_blocks_per_run - 1)

        # 2. Consume indexed fills. RPC remains a cold-start fallback only when the
        # upstream indexer has not published a cursor yet.
        if cache_backed:
            summary = self.cache.summarize_onchain_order_fills(from_block, to_block)
            fill_count = int(summary.get("fill_count") or 0)
            new_assets = set(summary.get("asset_ids") or [])
            decoded = fill_count
            stored = 0
            data_source = "onchain_indexer_cache"
        else:
            logs = self._get_order_filled_logs(from_block, to_block)
            fills = self._decode_logs(logs)
            stored = self.cache.store_onchain_order_fills(fills) if fills else 0
            fill_count = len(logs)
            decoded = len(fills)
            new_assets = {
                str(fill.get("asset_id"))
                for fill in fills
                if fill.get("asset_id")
                and fill.get("side") == "BUY"
                and (fill.get("usdc_size") or 0) > 100
            }
            data_source = "rpc_fallback"

        # 3. Advance only after the entire range is available and processed.
        self.cache.set_state(SCANNER_STATE_KEY, str(to_block))

        # 5. 对每个新 asset_id 做聚合 + 触发判定
        triggers_total = 0
        signals_enqueued = 0
        triggered_assets: List[str] = []

        for asset_id in sorted(new_assets):
            stats = ConditionStats.compute_for_condition(self.cache, asset_id)
            if not stats:
                continue

            trigger_reasons = check_triggers(stats)
            if not trigger_reasons:
                continue

            triggers_total += 1
            triggered_assets.append(asset_id)
            reason_str = "+".join(trigger_reasons)
            enqueued = enqueue_signal(self.cache, asset_id, reason_str, stats)
            signals_enqueued += enqueued

        result = {
            "scanned_blocks": max(0, to_block - from_block + 1),
            "logs": fill_count,
            "decoded": decoded,
            "stored": stored,
            "new_assets": len(new_assets),
            "triggers": triggers_total,
            "signals_enqueued": signals_enqueued,
            "triggered_assets": triggered_assets[:20],
            "from_block": from_block,
            "to_block": to_block,
            "latest_block": latest,
            "data_source": data_source,
            "status": "ok",
        }
        return result

    # ─── 以下方法复用 OnchainTradeIndexer 的逻辑 ───

    def _get_order_filled_logs(self, from_block: int, to_block: int) -> List[Dict]:
        params = [
            {
                "fromBlock": hex(from_block),
                "toBlock": hex(to_block),
                "address": self.exchange_addresses,
                "topics": [[ORDER_FILLED_V1_TOPIC, ORDER_FILLED_V2_TOPIC]],
            }
        ]
        logs = self.rpc.call("eth_getLogs", params, timeout=30) or []
        return logs if isinstance(logs, list) else []

    def _decode_logs(self, logs: List[Dict]) -> List[Dict]:
        """复用 OnchainTradeIndexer 的解码逻辑。"""
        if not logs:
            return []

        # 加载块时间戳
        block_numbers = sorted({_hex_to_int(log.get("blockNumber")) for log in logs})
        self._load_block_timestamps(block_numbers)

        fills = []
        for log in logs:
            decoded = self._decode_log(log)
            if decoded:
                fills.append(decoded)

        # 补充 token_map (market_slug/title/outcome)
        if fills:
            token_map = self.cache.get_token_map(
                fill.get("asset_id") for fill in fills if fill.get("asset_id")
            )
            for fill in fills:
                mapping = token_map.get(str(fill.get("asset_id") or ""))
                if mapping:
                    fill.update({
                        "market_slug": mapping.get("market_slug") or "",
                        "market_title": mapping.get("market_title") or "",
                        "outcome": mapping.get("outcome") or "",
                        "condition_id": mapping.get("condition_id") or "",
                    })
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
        return self._base_fill(log, topics, version="v1", side=side, asset_id=asset_id,
                               maker_asset_id=maker_asset_id, taker_asset_id=taker_asset_id,
                               maker_amount=maker_amount, taker_amount=taker_amount,
                               fee=fee, size_raw=size_raw, usdc_raw=usdc_raw)

    def _decode_v2(self, log: Dict, topics: List[str]) -> Optional[Dict]:
        words = _chunks(log.get("data") or "")
        if len(words) < 7:
            return None
        side_raw = _word_int(words[0])
        token_id = _word_int(words[1])
        maker_amount = _word_int(words[2])
        taker_amount = _word_int(words[3])
        fee = _word_int(words[4])
        side = "BUY" if side_raw == 0 else "SELL" if side_raw == 1 else f"UNKNOWN_{side_raw}"
        usdc_raw = maker_amount if side == "BUY" else taker_amount if side == "SELL" else 0
        size_raw = taker_amount if side == "BUY" else maker_amount if side == "SELL" else 0
        return self._base_fill(log, topics, version="v2", side=side, asset_id=token_id,
                               maker_asset_id=0 if side == "BUY" else token_id,
                               taker_asset_id=token_id if side == "BUY" else 0,
                               maker_amount=maker_amount, taker_amount=taker_amount,
                               fee=fee, size_raw=size_raw, usdc_raw=usdc_raw)

    def _base_fill(self, log: Dict, topics: List[str], *, version: str, side: str,
                   asset_id: int, maker_asset_id: int, taker_asset_id: int,
                   maker_amount: int, taker_amount: int, fee: int,
                   size_raw: int, usdc_raw: int) -> Dict:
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

    def _load_block_timestamps(self, block_numbers: List[int]) -> None:
        if not block_numbers:
            return
        missing = [b for b in block_numbers if b not in self._block_ts_cache]
        if not missing:
            return
        # 批量获取
        requests_payload = [
            {
                "jsonrpc": "2.0",
                "id": idx,
                "method": "eth_getBlockByNumber",
                "params": [hex(b), False],
            }
            for idx, b in enumerate(missing)
        ]
        results = self.rpc.batch(requests_payload, timeout=60)
        for resp in results:
            if not isinstance(resp, dict):
                continue
            result = resp.get("result")
            if not result:
                continue
            bn = _hex_to_int(result.get("number"))
            ts = _hex_to_int(result.get("timestamp"))
            if bn and ts:
                self._block_ts_cache[bn] = ts
        # 缓存不要无限增长
        if len(self._block_ts_cache) > 500:
            keep = sorted(self._block_ts_cache.keys())[-200:]
            self._block_ts_cache = {k: self._block_ts_cache[k] for k in keep}


# =========================================================================
# CLI 入口
# =========================================================================
if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")

    print("Onchain Scanner — Event-Driven Insider Detection")
    print(f"Started at: {time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime())}")

    scanner = OnchainScanner()
    result = scanner.run()

    print(f"Result: {result}")
