# Trading Core 运行手册

## 安全默认值

```bash
POLYMARKET_CORE_MODE=shadow
POLYMARKET_CORE_LIVE_ENABLED=0
POLYMARKET_CORE_DB=data/trading-core.sqlite3
```

初始化与检查：

```bash
python scripts/trading_core.py init
python scripts/trading_core.py audit
```

`audit` 在空数据库上失败是正确行为：它要求存在 canonical facts、完整且新鲜的 source watermark、外部账户快照和干净对账。

## 账户事实

```bash
python scripts/trading_core.py sync-account --address 0x...
python scripts/trading_core.py sync-onchain-cache
```

命令会完整分页 activity、positions 和 closed positions；只有空终止页才证明分页结束。官方 accounting ZIP 必须同时包含 `positions.csv` 和 `equity.csv`。

首次导入的真实仓位没有新内核 Fill 血缘，会进入 `EXTERNAL_UNLINKED`，随后被置为 exit-only 或 redeemable，并阻断 live。

## 抵押品资金流

```bash
python scripts/trading_core.py sync-collateral \
  --address 0x... \
  --start-block 12345678
```

只有已经独立证明 start block 位于账户第一笔 pUSD 资金变化之前，才允许增加 `--lifetime-start-confirmed`。否则历史报告会保留 `cashflow_complete=false`。

```bash
python scripts/trading_core.py rebuild-history
```

报告会给出 BUY、SELL、REDEEM、残余库存、最低资本需求、外部净资本及当前权益。资金流不完整时不会计算终身 PnL。

## CLOB 数据流

把要观察的 token ID 每行一个写入运行时文件：

```bash
python scripts/trading_core.py stream-clob --token-file data/runtime/active-token-ids.txt
```

订阅官方 public market channel，保存 book、book delta、last trade、best bid/ask、tick size 和 resolution。价格档变更不是成交，不会被误当资金流。

默认 universe 是未来 7 天内、事件流动性至少 100,000 USDC、单市场流动性至少 10,000 USDC，并且正在接受订单的市场。这是明确的可交易研究边界，不是把数万低流动性 token 伪装成“覆盖更全面”。

## 链上钱包热层

`sync-onchain-cache` 从现有 Polygon `OrderFilled` 确认块缓存增量读取事实，
把 maker 与 taker 归一化成方向相反、身份明确的两条事件。默认仅引入最近
900 秒且名义金额不少于 100 USDC 的热数据；影子候选边界仍为 500 USDC。
这避免复制 300 万条冷历史，同时保留实时聪明钱识别所需的身份和市场映射。

```bash
POLYMARKET_CACHE_DB=data/cache/polymarket_cache.sqlite \
python scripts/trading_core.py sync-onchain-cache
```

## 模型与准入

模型工件为不可变 JSON，禁止 pickle。模型或特征变化必须生成新版本并重新开始 forward shadow。

```bash
python scripts/trading_core.py admit \
  --model-version market-anchor-v1 \
  --feature-version causal-features-v1 \
  --initial-equity 10000
```

失败报告会列出具体门槛；不允许人工改写为通过。

## 对账异常

Break 不能删除或覆盖。只有时间更晚且状态为 `OK` 的账户快照可以作为解决证据：

```bash
python scripts/trading_core.py resolve-break \
  --break-id ... \
  --snapshot-id ... \
  --explanation '已核实的原因和证据'
```

## Live arm

Shadow 阶段不要执行。即使签发 arm，live gate 仍会复核 admission、数据水位、Account Truth、orphan、ACK_UNKNOWN 和 reconciliation。

```bash
python scripts/trading_core.py arm-live \
  --operator NAME \
  --reason 'approved tiny-live canary' \
  --max-total 5 \
  --max-order 1 \
  --ttl-seconds 900 \
  --confirm ARM_TINY_LIVE_WITH_REAL_MONEY
```

紧急撤销：

```bash
python scripts/trading_core.py revoke-live
```

## 验证

```bash
python -m unittest discover -s src/tests -v
python -m compileall -q src scheme_d/src scripts/trading_core.py
git diff --check
```
