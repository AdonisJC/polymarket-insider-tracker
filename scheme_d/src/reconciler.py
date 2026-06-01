"""
reconciler.py — 兜底对账层

每 5 分钟被 systemd timer 调用 (oneshot)。
全量扫描最近 N 个块的 OrderFilled, 对比 scanner 已处理的集合,
漏掉的事件 → 补入 signal_queue (作为 reconciliation 标记)。

设计原则:
  - 处理 scanner 短暂卡顿或漏块的情况
  - 复用 OnchainTradeIndexer 的扫描逻辑 (不重写)
  - 与 scanner 共享 onchain_order_fills 表 (单一数据源)
"""

import os
import sys
import time
from typing import Dict, List, Set

from data_cache import PolymarketDataCache
from onchain_indexer import OnchainTradeIndexer, _env_int


# =========================================================================
# Reconciler 主类
# =========================================================================
class Reconciler:
    """全量扫描最近 N 个块, 补 scanner 漏掉的 condition 事件。

    实际上, 一旦 onchain_order_fills 表里有完整数据, 我们只需要找出
    scanner_processed_assets 之外的 asset_id, 重新触发判定即可。
    """

    RECONCILER_LOOKBACK_MINUTES = _env_int("RECONCILER_LOOKBACK_MINUTES", 10)

    def __init__(self, cache: PolymarketDataCache | None = None):
        self.cache = cache or PolymarketDataCache.default()
        # 复用现有 indexer 做全量扫描兜底
        self.indexer = OnchainTradeIndexer(cache=self.cache)

    def run(self) -> Dict:
        """主入口。

        步骤:
          1. 让 OnchainTradeIndexer 跑一次完整扫描 (会从自己的 cursor 推进)
             - 它扫描的是 scanner cursor 之外的更大范围
             - 同样写入 onchain_order_fills 表
          2. 对比最近 N 分钟的 asset_id 与 signal_queue 中已处理的
          3. 漏掉的 → 补入 signal_queue
        """
        # 1. 让 indexer 跑一次 (作为兜底, 它的扫描更深)
        indexer_result = self.indexer.run()

        # 2. 找出最近 N 分钟的所有 asset_id
        cutoff_ts = int(time.time()) - (self.RECONCILER_LOOKBACK_MINUTES * 60)
        recent_assets = self._get_recent_buy_assets(cutoff_ts)

        # 3. 找出 signal_queue 中已经入队的 asset_id (近 N 分钟)
        enqueued_assets = self._get_enqueued_assets(cutoff_ts)

        # 4. 差集 = scanner 漏掉的
        missed_assets = recent_assets - enqueued_assets

        # 5. 对漏掉的做触发判定 + 补入队
        from onchain_scanner import ConditionStats, check_triggers, enqueue_signal, ensure_signal_queue
        ensure_signal_queue(self.cache)

        recovered = 0
        for asset_id in list(missed_assets)[:50]:  # 单次最多补 50 个
            stats = ConditionStats.compute_for_condition(self.cache, asset_id)
            if not stats:
                continue
            triggers = check_triggers(stats)
            if not triggers:
                continue
            reason = "+".join(triggers) + "+reconciled"
            recovered += enqueue_signal(self.cache, asset_id, reason, stats)

        return {
            "indexer_result": {
                "scanned_blocks": indexer_result.get("scanned_blocks", 0),
                "decoded": indexer_result.get("decoded", 0),
                "stored": indexer_result.get("stored", 0),
            },
            "recent_assets": len(recent_assets),
            "enqueued_assets": len(enqueued_assets),
            "missed_assets": len(missed_assets),
            "recovered_signals": recovered,
            "status": "ok",
        }

    def _get_recent_buy_assets(self, cutoff_ts: int) -> Set[str]:
        """获取最近 N 分钟所有发生 BUY 的 asset_id (高于触发门槛)。

        门槛 usdc_size >= 500 与 check_triggers 的 total_volume >= 500 对齐,
        避免补一堆必然落空的低额事件。
        """
        try:
            with self.cache._lock, self.cache._connect() as conn:
                rows = conn.execute(
                    """
                    SELECT DISTINCT asset_id
                    FROM onchain_order_fills
                    WHERE timestamp >= ?
                      AND side = 'BUY'
                      AND usdc_size >= 500
                      AND asset_id IS NOT NULL AND asset_id != ''
                    """,
                    (cutoff_ts,),
                ).fetchall()
        except Exception as exc:
            print(f"  recent_buy_assets query failed: {exc}")
            return set()
        return {row[0] for row in rows if row[0]}

    def _get_enqueued_assets(self, cutoff_ts: int) -> Set[str]:
        """获取最近 N 分钟已入 signal_queue 的 asset_id。"""
        try:
            with self.cache._lock, self.cache._connect() as conn:
                rows = conn.execute(
                    "SELECT DISTINCT asset_id FROM signal_queue WHERE created_at >= ?",
                    (cutoff_ts,),
                ).fetchall()
        except Exception:
            return set()
        return {row[0] for row in rows if row[0]}


# =========================================================================
# CLI 入口
# =========================================================================
if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")

    print("Reconciler — Reconciliation Layer")
    print(f"Started at: {time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime())}")

    reconciler = Reconciler()
    result = reconciler.run()

    print(f"Result: {result}")
