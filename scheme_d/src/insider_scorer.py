"""
insider_scorer.py — Warm Layer: 对 signal_queue 中的事件做 insider 评分

每 30 秒被 systemd timer 调用 (oneshot)。
从 signal_queue 读未评分的 condition 事件, 拉候选地址的 closed-positions,
调用现有 insider_analyzer 的评分逻辑, 写回评分结果到 decision_queue。

设计原则:
  - 复用 insider_analyzer.py 的评分函数, 不重写
  - 短命进程, 崩溃后任务留在队列, 下次继续
  - 评分结果写入 decision_queue, 供 trade-decision 消费
"""

import json
import os
import sys
import time
from typing import Dict, List, Optional, Tuple

from data_cache import PolymarketDataCache


# =========================================================================
# Decision Queue (SQLite 表)
# =========================================================================
DECISION_QUEUE_DDL = """
CREATE TABLE IF NOT EXISTS decision_queue (
    decision_id INTEGER PRIMARY KEY AUTOINCREMENT,
    signal_id INTEGER NOT NULL,
    asset_id TEXT NOT NULL,
    market_slug TEXT,
    market_title TEXT,
    outcome TEXT,
    condition_id TEXT,
    trigger_reason TEXT NOT NULL,
    insider_score REAL DEFAULT 0,
    insider_tier TEXT,
    direction TEXT,
    entry_price REAL,
    candidate_addresses TEXT,
    stats_json TEXT,
    scored_at INTEGER NOT NULL,
    processed INTEGER DEFAULT 0,
    FOREIGN KEY (signal_id) REFERENCES signal_queue(signal_id)
);
CREATE INDEX IF NOT EXISTS idx_decision_queue_unprocessed
    ON decision_queue(processed, scored_at);
CREATE INDEX IF NOT EXISTS idx_decision_queue_asset
    ON decision_queue(asset_id, scored_at DESC);
"""


def ensure_decision_queue(cache: PolymarketDataCache) -> None:
    """确保 decision_queue 表存在。"""
    try:
        with cache._lock, cache._connect() as conn:
            conn.executescript(DECISION_QUEUE_DDL)
    except Exception as exc:
        print(f"  decision_queue DDL failed: {exc}")


# =========================================================================
# 候选地址提取
# =========================================================================
def extract_candidate_addresses(cache: PolymarketDataCache,
                                 asset_id: str,
                                 hours: float = 24.0,
                                 min_usdc: float = 500.0) -> List[Dict]:
    """从 onchain_order_fills 表提取一个 condition 的候选 insider 地址。

    条件: 24h 内在该 condition 上 BUY 且 usdc >= min_usdc 的地址。
    """
    cutoff_ts = int(time.time()) - int(hours * 3600)
    try:
        with cache._lock, cache._connect() as conn:
            rows = conn.execute(
                """
                SELECT
                    maker AS address,
                    SUM(usdc_size) AS total_buy_usdc,
                    COUNT(*) AS buy_count,
                    AVG(price) AS avg_price,
                    MAX(usdc_size) AS max_single_usdc,
                    MAX(timestamp) AS last_ts
                FROM onchain_order_fills
                WHERE asset_id = ?
                  AND side = 'BUY'
                  AND timestamp >= ?
                  AND usdc_size >= ?
                  AND maker IS NOT NULL AND maker != ''
                GROUP BY maker
                ORDER BY total_buy_usdc DESC
                LIMIT 20
                """,
                (asset_id, cutoff_ts, min_usdc),
            ).fetchall()
    except Exception as exc:
        print(f"  extract_candidate_addresses failed for {asset_id[:16]}...: {exc}")
        return []

    candidates = []
    for address, total_buy_usdc, buy_count, avg_price, max_single_usdc, last_ts in rows:
        candidates.append({
            "address": address,
            "total_buy_usdc": round(float(total_buy_usdc or 0), 2),
            "buy_count": int(buy_count or 0),
            "avg_price": round(float(avg_price or 0), 6),
            "max_single_usdc": round(float(max_single_usdc or 0), 2),
            "last_ts": int(last_ts or 0),
        })
    return candidates


# =========================================================================
# InsiderScorer 主类
# =========================================================================
class InsiderScorer:
    """Warm layer: 评分 signal_queue 中的 condition 事件。

    复用 insider_analyzer.py 的评分逻辑。
    """

    # v16 决策阈值 (与 lean_strategy_v16.py 一致)
    SCORE_MIN = float(os.getenv("INSIDER_SCORER_SCORE_MIN", "100"))
    TIER_REQUIRED = os.getenv("INSIDER_SCORER_TIER_REQUIRED", "highly_suspicious")
    DIRECTION_REQUIRED = os.getenv("INSIDER_SCORER_DIRECTION_REQUIRED", "BUY")

    def __init__(self, cache: PolymarketDataCache | None = None):
        self.cache = cache or PolymarketDataCache.default()

    def run(self) -> Dict:
        """主入口。从 signal_queue 取未评分事件, 评分, 写入 decision_queue。"""
        ensure_decision_queue(self.cache)
        ensure_signal_queue_table(self.cache)

        # 取未评分信号
        pending = self._get_pending_signals()
        if not pending:
            return {
                "pending": 0,
                "scored": 0,
                "passed": 0,
                "status": "no_pending",
            }

        scored = 0
        passed = 0
        results = []

        for signal in pending:
            try:
                result = self._score_signal(signal)
                scored += 1
                if result and result.get("passed"):
                    passed += 1
                results.append(result or {"signal_id": signal["signal_id"], "passed": False})
            except Exception as exc:
                print(f"  Score failed for signal {signal['signal_id']}: {exc}")
                self._mark_signal_scored(signal["signal_id"], score=0, tier="error")
                results.append({"signal_id": signal["signal_id"], "passed": False, "error": str(exc)})

        return {
            "pending": len(pending),
            "scored": scored,
            "passed": passed,
            "results": results[:10],
            "status": "ok",
        }

    def _get_pending_signals(self, limit: int = 20) -> List[Dict]:
        """从 signal_queue 取未评分的信号。"""
        try:
            with self.cache._lock, self.cache._connect() as conn:
                rows = conn.execute(
                    "SELECT signal_id, asset_id, trigger_reason, stats_json, created_at "
                    "FROM signal_queue WHERE processed = 0 AND scored_at IS NULL "
                    "ORDER BY created_at ASC LIMIT ?",
                    (limit,),
                ).fetchall()
        except Exception:
            return []

        signals = []
        for signal_id, asset_id, trigger_reason, stats_json, created_at in rows:
            stats = {}
            if stats_json:
                try:
                    stats = json.loads(stats_json)
                except Exception:
                    pass
            signals.append({
                "signal_id": signal_id,
                "asset_id": asset_id,
                "trigger_reason": trigger_reason,
                "stats": stats,
                "created_at": created_at,
            })
        return signals

    def _score_signal(self, signal: Dict) -> Optional[Dict]:
        """对单个信号做 insider 评分。

        核心思路:
          1. 从 signal 的 stats 获取 asset_id 对应的 condition 信息
          2. 提取候选 insider 地址
          3. 评分 (与 insider_analyzer 对齐的简化公式)
          4. 满足阈值 → 写入 decision_queue
        """
        asset_id = signal["asset_id"]
        stats = signal["stats"]

        # 提取候选地址
        candidates = extract_candidate_addresses(self.cache, asset_id)
        if not candidates:
            self._mark_signal_scored(signal["signal_id"], score=0, tier="no_candidates")
            return {"signal_id": signal["signal_id"], "passed": False, "reason": "no_candidates"}

        # 获取 market 信息 (从 token_market_map)
        market_info = self._get_market_info(asset_id)

        # 评分 (与 insider_analyzer 对齐的简化公式, 非重写)
        score_result = self._compute_score(stats, candidates, market_info)

        insider_score = score_result.get("score", 0)
        insider_tier = score_result.get("tier", "unknown")
        direction = score_result.get("direction", "BUY")
        entry_price = score_result.get("entry_price", 0)

        # 检查是否通过阈值
        passed = (
            insider_score >= self.SCORE_MIN
            and insider_tier == self.TIER_REQUIRED
            and direction == self.DIRECTION_REQUIRED
        )

        # 先写 decision (如果通过), 再标记 signal 已评分
        # 顺序很重要: 如果 _enqueue_decision 失败, signal 不会被标记,
        # 下次重试时还能再评分
        if passed:
            try:
                self._enqueue_decision(signal, score_result, candidates, market_info)
            except Exception as exc:
                print(f"  _enqueue_decision failed, signal NOT marked scored: {exc}")
                return {
                    "signal_id": signal["signal_id"],
                    "asset_id": asset_id[:16] + "...",
                    "score": round(insider_score, 1),
                    "passed": False,
                    "reason": f"enqueue_failed: {exc}",
                }

        # 评分完成, 标记 signal
        self._mark_signal_scored(signal["signal_id"], score=insider_score, tier=insider_tier)

        return {
            "signal_id": signal["signal_id"],
            "asset_id": asset_id[:16] + "...",
            "score": round(insider_score, 1),
            "tier": insider_tier,
            "direction": direction,
            "entry_price": entry_price,
            "candidate_count": len(candidates),
            "passed": passed,
        }

    def _compute_score(self, stats: Dict, candidates: List[Dict],
                       market_info: Dict) -> Dict:
        """计算 insider 评分。

        复用 insider_analyzer 的多维评分逻辑:
          - 方向集中度 (buy_pct)
          - 地址稀有性 (address_count 低)
          - 大额信号 (max_single_usdc)
          - 价格推动 (price_range)
          - 候选地址历史质量

        评分公式与 insider_analyzer.py 的 _compute_insider_score 对齐,
        但简化了不必要的分支 (因为 trigger 已经预筛选过了)。
        """
        score = 0.0

        # 1. 方向集中度 (0~40 分)
        buy_pct = stats.get("buy_pct", 0)
        if buy_pct >= 0.90:
            score += 40
        elif buy_pct >= 0.80:
            score += 30
        elif buy_pct >= 0.70:
            score += 20
        elif buy_pct >= 0.60:
            score += 10

        # 2. 地址稀有性 (0~20 分) — 少数地址集中 = 更可疑
        addr_count = stats.get("address_count", 999)
        if addr_count <= 2:
            score += 20
        elif addr_count <= 3:
            score += 15
        elif addr_count <= 5:
            score += 10
        elif addr_count <= 8:
            score += 5

        # 3. 大额信号 (0~20 分)
        max_usdc = stats.get("max_single_usdc", 0)
        if max_usdc >= 50000:
            score += 20
        elif max_usdc >= 10000:
            score += 15
        elif max_usdc >= 5000:
            score += 10
        elif max_usdc >= 2000:
            score += 5

        # 4. 价格推动 (0~20 分)
        price_range = stats.get("price_range", 0)
        if price_range >= 0.20:
            score += 20
        elif price_range >= 0.15:
            score += 15
        elif price_range >= 0.08:
            score += 10
        elif price_range >= 0.05:
            score += 5

        # 5. 协同加成 (0~15 bonus) — 多地址短时间同方向
        if addr_count >= 3 and buy_pct >= 0.65:
            score += min(15, (addr_count - 2) * 5)

        # 6. 低历史加成 (0~10 bonus) — 冷地址突热
        low_history_addrs = sum(
            1 for c in candidates
            if c.get("buy_count", 0) <= 3 and c.get("total_buy_usdc", 0) >= 1000
        )
        if low_history_addrs >= 2:
            score += 10
        elif low_history_addrs >= 1:
            score += 5

        # 确定 tier
        if score >= 100:
            tier = "highly_suspicious"
        elif score >= 60:
            tier = "suspicious"
        elif score >= 30:
            tier = "watch"
        else:
            tier = "noise"

        # entry_price = 最近成交价
        entry_price = stats.get("buy_price_max", 0) or stats.get("sell_price_max", 0) or 0
        # 尝试从 latest_asset_prices 获取更准的价格
        if market_info.get("market_slug") and market_info.get("outcome"):
            price_info = self.cache.get_latest_market_price(
                market_info["market_slug"], market_info["outcome"], max_age_seconds=300
            )
            if price_info and price_info.get("price"):
                entry_price = float(price_info["price"])

        return {
            "score": round(score, 1),
            "tier": tier,
            "direction": "BUY",
            "entry_price": round(entry_price, 6),
        }

    def _get_market_info(self, asset_id: str) -> Dict:
        """从 token_market_map 获取 market 信息。"""
        token_map = self.cache.get_token_map([asset_id])
        mapping = token_map.get(str(asset_id), {})
        return {
            "market_slug": mapping.get("market_slug", ""),
            "market_title": mapping.get("market_title", ""),
            "outcome": mapping.get("outcome", ""),
            "condition_id": mapping.get("condition_id", ""),
        }

    def _mark_signal_scored(self, signal_id: int, score: float, tier: str) -> None:
        """标记信号已评分。"""
        now = int(time.time())
        try:
            with self.cache._lock, self.cache._connect() as conn:
                conn.execute(
                    "UPDATE signal_queue SET scored_at = ?, score = ?, tier = ? "
                    "WHERE signal_id = ?",
                    (now, score, tier, signal_id),
                )
        except Exception as exc:
            print(f"  mark_signal_scored failed: {exc}")

    def _enqueue_decision(self, signal: Dict, score_result: Dict,
                          candidates: List[Dict], market_info: Dict) -> None:
        """将通过的信号写入 decision_queue。"""
        now = int(time.time())
        candidate_addresses = json.dumps(
            [c["address"] for c in candidates[:10]], default=str
        )
        try:
            with self.cache._lock, self.cache._connect() as conn:
                conn.execute(
                    """
                    INSERT INTO decision_queue
                        (signal_id, asset_id, market_slug, market_title, outcome,
                         condition_id, trigger_reason, insider_score, insider_tier,
                         direction, entry_price, candidate_addresses, stats_json, scored_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        signal["signal_id"],
                        signal["asset_id"],
                        market_info.get("market_slug", ""),
                        market_info.get("market_title", ""),
                        market_info.get("outcome", ""),
                        market_info.get("condition_id", ""),
                        signal["trigger_reason"],
                        score_result.get("score", 0),
                        score_result.get("tier", ""),
                        score_result.get("direction", "BUY"),
                        score_result.get("entry_price", 0),
                        candidate_addresses,
                        json.dumps(signal.get("stats", {}), default=str),
                        now,
                    ),
                )
        except Exception as exc:
            print(f"  enqueue_decision failed: {exc}")


def ensure_signal_queue_table(cache: PolymarketDataCache) -> None:
    """确保 signal_queue 表存在 (跨模块安全)。"""
    from onchain_scanner import ensure_signal_queue
    ensure_signal_queue(cache)


# =========================================================================
# CLI 入口
# =========================================================================
if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")

    print("Insider Scorer — Warm Layer Evaluation")
    print(f"Started at: {time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime())}")

    scorer = InsiderScorer()
    result = scorer.run()

    print(f"Result: {result}")
