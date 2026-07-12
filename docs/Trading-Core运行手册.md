# Trading Core 运行手册

> 最后更新：2026-07-11
> 当前版本：maker-bootstrap-r22（WS 冷启动、静态盘口新鲜度与前向证据修复）

## 安全默认值

```bash
POLYMARKET_CORE_MODE=shadow
POLYMARKET_CORE_LIVE_ENABLED=0
POLYMARKET_CORE_DB=/srv/polymarket-insider-tracker/shared/data/trading-core/trading-core-v2.sqlite3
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

首次导入的真实仓位没有新内核 Fill 血缘，会进入 `EXTERNAL_UNLINKED`。使用 `import-external-positions` 命令将其导入账本：

```bash
python scripts/trading_core.py import-external-positions
```

这会为每个 external_unlinked 持仓和现金余额创建对应的 ledger batch（借记 POSITION_COST / CASH，贷记 EXTERNAL_CAPITAL）。

## 抵押品资金流

```bash
python scripts/trading_core.py sync-collateral \
  --address 0x... \
  --start-block 12345678
python scripts/trading_core.py rebuild-history
```

## CLOB 数据流

```bash
python scripts/trading_core.py stream-clob --token-file data/runtime/active-token-ids.txt
```

订阅官方 public market channel，保存 BOOK_SNAPSHOT、BOOK_DELTA、BEST_BID_ASK、CLOB_TRADE 和 TICK_SIZE_CHANGE。指数退避重连（1s → 10s max）。

## 市场宇宙刷新

```bash
python scripts/trading_core.py refresh-universe
```

通过 Gamma API 分页获取活跃市场。默认筛选条件：事件流动性 >= 100000 USDC、单市场流动性 >= 10000 USDC、距结算 <= 7 天、正在接受订单的二元市场。3 次重试 + 60s 超时。

## 做市

### 单次报价测试

```bash
python scripts/trading_core.py market-make-once
```

执行一个完整的报价周期：加载 token → 从近期 WS 事件恢复盘口（缺失时才调用 REST）→ 计算 A-S 报价 → 持久化 Shadow 订单 → 用公开成交推进队列/Fill → 写 maker-state.json。

### 持续做市

```bash
python scripts/trading_core.py market-make
```

阻塞式循环，默认每 5 秒（可配置 `--interval`）检查一次；报价不变时保留原单和队列优先级。

### 做市参数

```bash
POLYMARKET_CORE_MAKER_GAMMA=0.1           # 风险厌恶系数
POLYMARKET_CORE_MAKER_MIN_SPREAD=0.02     # 最小 spread（2 分钱）
POLYMARKET_CORE_MAKER_MAX_SPREAD=0.15     # 最大 spread
POLYMARKET_CORE_MAKER_ORDER_SIZE_USDC=5.0 # 单笔挂单金额
POLYMARKET_CORE_MAKER_MAX_INVENTORY_USDC=50.0  # 最大库存
POLYMARKET_CORE_MAKER_REQUOTE_SECONDS=5  # 循环检查间隔；不变报价保留原单
POLYMARKET_CORE_MAKER_MIN_MARKETS=3      # 最少做市市场数
POLYMARKET_CORE_MAKER_MAX_MARKETS=20     # 最多做市市场数
```

## 链上钱包热层

`sync-onchain-cache` 从 Polygon `OrderFilled` 确认块缓存增量读取事实。默认仅引入最近 900 秒且名义金额不少于 100 USDC 的热数据。

```bash
POLYMARKET_CACHE_DB=data/cache/polymarket_cache.sqlite \
python scripts/trading_core.py sync-onchain-cache
```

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

`maker-admission` 的退出码 `2` 表示证据不足而被正常拒绝。r20 的默认最低条件为 28 天、500 Fill、净 MTM PnL > 0、单侧 95% 日 PnL 置信下界 > 0，以及最大回撤不超过 25 USDC。Live 还要求 `maker-user-stream` 新鲜、官方 geoblock 允许开仓，并且只使用认证频道的 `CONFIRMED` Fill。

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

## Dashboard

```bash
python -m trading_core.dashboard_api
# 默认仅监听 127.0.0.1:8787
```

生产主机必须设置 `POLYMARKET_DASHBOARD_HOST=<Tailscale IPv4>` 后，通过 Tailscale 访问 `http://<主机IP>:8787`；禁止绑定 `0.0.0.0`。

## 验证

```bash
python -m unittest discover -s src/tests -v   # 155 tests
python -m compileall -q src scripts/trading_core.py
git diff --check
```

当前 r22 生产合同：CLOB、Dashboard、Maker Shadow 应正常；Maker 必须能够仅凭当前 epoch 的 WS 快照冷启动，连续健康的 shard 在没有 Token delta 时表示盘口未变化，不得按固定秒数误判 stale。REST 只允许作为不阻塞且不覆盖更新 WS 盘口的后台修复。Live 开关保持关闭且不得存在真实 Maker 单、arm 或 `ACK_UNKNOWN`。新 evidence profile 从零积累证据；历史导入可赎回持仓仍会让 `audit` 以 `unlinked_positions` 失败，因此不得把其他健康项通过解释成 Live 已就绪。
