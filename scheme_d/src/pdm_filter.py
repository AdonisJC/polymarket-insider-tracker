"""PDM/PPI 过滤器

当前生产采用回测验证后的最小有效规则:
    score >= 100 AND PPI_24H >= 0.7

说明:
- 原始 PDM 三指标 (DMI+PPI+VCI) 回测不成立。
- PPI 单指标有效: PPI>=0.7 + score>=100 在 534 个可计算样本中
  胜率 50.2%, avgPnL 16.07%, 显著优于 score>=100 基线。
- DMI 在当前账本样本中无区分度；VCI 反而破坏信号。
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional


PPI_MIN = 0.7
LOOKBACK_HOURS = 24
MIN_HOURLY_PRICES = 3
MIN_FILLS = 5


@dataclass
class PPIFilterResult:
    ok: bool
    ppi: Optional[float]
    reason: str
    fill_count: int = 0
    hourly_count: int = 0
    first_price: Optional[float] = None
    current_price: Optional[float] = None
    extreme_price: Optional[float] = None


def compute_ppi_for_asset(cache, asset_id: str, entry_ts: int, direction: str = "BUY") -> PPIFilterResult:
    """从 onchain_order_fills 计算指定 asset 入场前 24h 的 PPI。

    BUY: 价格越接近窗口高点越好。
    SELL: 价格越接近窗口低点越好。

    返回 ok=False 的情况不会抛异常，而是给出 reason，便于日志审计。
    """
    if not asset_id:
        return PPIFilterResult(False, None, "missing_asset_id")
    cutoff = int(entry_ts) - int(LOOKBACK_HOURS * 3600)

    try:
        with cache._lock, cache._connect() as conn:
            rows = conn.execute(
                """
                SELECT timestamp, price
                FROM onchain_order_fills
                WHERE asset_id = ?
                  AND timestamp >= ? AND timestamp < ?
                  AND price > 0
                ORDER BY timestamp ASC
                """,
                (str(asset_id), cutoff, int(entry_ts)),
            ).fetchall()
    except Exception as exc:
        return PPIFilterResult(False, None, f"ppi_query_failed:{exc}")

    if len(rows) < MIN_FILLS:
        return PPIFilterResult(False, None, f"insufficient_fills:{len(rows)}", fill_count=len(rows))

    # 每小时取最后一笔价格，降低高频噪声
    hourly = {}
    for ts, price in rows:
        if price and price > 0:
            hourly[int(ts) // 3600] = float(price)

    prices = [hourly[k] for k in sorted(hourly)]
    if len(prices) < MIN_HOURLY_PRICES:
        return PPIFilterResult(
            False, None, f"insufficient_hourly:{len(prices)}",
            fill_count=len(rows), hourly_count=len(prices)
        )

    quarter = max(1, len(prices) // 4)
    direction = (direction or "BUY").upper()

    if direction == "SELL":
        baseline = max(prices[:quarter])
        trough = min(prices)
        current = prices[-1]
        if baseline <= trough:
            ppi = 0.0
        else:
            ppi = (baseline - current) / (baseline - trough)
        extreme = trough
    else:
        baseline = min(prices[:quarter])
        peak = max(prices)
        current = prices[-1]
        if peak <= baseline:
            ppi = 0.0
        else:
            ppi = (current - baseline) / (peak - baseline)
        extreme = peak

    # 容忍轻微数值越界
    ppi = max(-1.0, min(1.0, float(ppi)))
    ok = ppi >= PPI_MIN
    return PPIFilterResult(
        ok=ok,
        ppi=round(ppi, 4),
        reason="ok" if ok else f"ppi_below_min:{ppi:.4f}< {PPI_MIN}",
        fill_count=len(rows),
        hourly_count=len(prices),
        first_price=round(prices[0], 6),
        current_price=round(current, 6),
        extreme_price=round(extreme, 6),
    )
