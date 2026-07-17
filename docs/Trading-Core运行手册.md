# Trading Core 运行手册

> 最后更新：2026-07-15
> 当前版本：resolution-reconcile-r27（r26 账户闭环 + 官方闭市结果补偿）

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

### 历史可赎回仓位

先生成只读计划；该命令会完整分页官方 positions、核对本地隔离仓位、读取 deposit wallet 的精确链上 Token 余额，并对每个 condition 做 `eth_call` 预检：

```bash
scripts/run_trading_core.sh redeem-account-positions
```

真实赎回不是 Maker Live，也不会打开 Live arm。执行时必须保持 Maker 为 Shadow、先做在线数据库备份，并一次只处理有限 condition：

```bash
POLYMARKET_REDEMPTION_ENABLED=1 \
scripts/run_trading_core.sh redeem-account-positions \
  --execute \
  --max-conditions 1 \
  --confirm 'REDEEM RESOLVED POSITIONS'
```

执行使用 Polymarket signature type 3 deposit wallet 的官方 relayer batch。状态与规则如下：

- `PREPARED`：签名请求和提交前余额已落库；过期但尚未提交的请求可安全重签。
- `SUBMITTING` / `SUBMISSION_UNKNOWN`：是否已被外部 relayer 接受无法证明，系统禁止自动重试，避免双提交。
- `SUBMITTED`：已有 relayer transaction ID；网络超时只继续轮询，不重新提交。
- `CONFIRMED`：链上 receipt 成功；随后核对条件 Token 已归零及 pUSD/USDC.e 实际增量。
- `RECONCILED`：不可变赎回账本、仓位 `SETTLED`、链上现金和账户事实全部闭环。
- `FAILED`：relayer 明确返回失败；必须人工复核，不能静默生成新请求。

正价值仓位应先单独执行并重新同步账户事实；确认现金增量、账本和官方 positions 一致后，才能继续零价值残仓。环境门仅用于当次命令，不应写入持久环境文件。

V2 赎回目标不是旧 CTF/NegRisk 合约本身，而是当前官方 `CtfCollateralAdapter` / `NegRiskCtfCollateralAdapter`。adapter 会在一个原子调用里烧毁历史 Token、领取 USDC.e 并返回 pUSD。若历史直接赎回已经留下 USDC.e，先只读检查，再用独立状态机包装为 pUSD：

```bash
scripts/run_trading_core.sh normalize-account-collateral

POLYMARKET_COLLATERAL_NORMALIZATION_ENABLED=1 \
scripts/run_trading_core.sh normalize-account-collateral \
  --execute \
  --confirm 'WRAP USDC.E TO PUSD'
```

该操作不改变总稳定币价值，也不重复记 PnL；它只把 cash 的链上载体从旧 USDC.e 归一为 CLOB V2 使用、官方账户快照识别的 pUSD。attempt/event 同样 append-only，pending 可恢复，提交歧义禁止重试。

网关会优先复用系统 `POLYGON_RPC_URL`，并以只读 `eth_chainId` 健康探测确认 Polygon 主网；若不可用才回退到专用 RPC 或公共默认端点。健康选择最多三轮短退避，后续只读 RPC 也使用有限重试。RPC 仍不可用时只会阻止计划生成，不会创建 attempt 或提交 relayer 交易。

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

订阅官方 public market channel。BOOK_SNAPSHOT、BOOK_DELTA 和 BEST_BID_ASK 在 CLOB 进程内构建完整盘口，再覆盖写入 `clob_book_state`；每个 Token 每秒最多一个 mid 样本写入 `clob_mid_sample`。CLOB_TRADE、TICK_SIZE_CHANGE 和市场生命周期事件仍作为永久事实写入 `canonical_event`。指数退避重连，当前 epoch 没有真实快照时禁止发布可用盘口状态。

该边界是强制的：`canonical_event` 不再充当高频盘口消息队列，避免数据库按小时增长数 GB；Shadow Fill 所需的公开成交仍一笔不漏地持久化。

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

执行一个完整的报价周期：加载结构化市场事实 → 由 `gameStartTime/endDate` 计算 NORMAL/REDUCE_ONLY/EXIT_ONLY → 读取当前 `clob_book_state` 和最近 30 分钟成交/mid 证据（缺失时才调用 REST）→ 计算 A-S 候选价格 → condition planner 联合规划 YES/NO → 对所有部分成交子场景执行终局风险门 → 持久化 Shadow 订单 → 用公开成交原子推进队列/Fill → 从真实 Fill 投影 markout → 写 maker-state.json。零库存 BUY 必须加入 `best_bid`；不能用发生在 `best_ask` 的 BUY 成交证明 bid 应抬到 ask，更不能跨价制造 taker 成交。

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

`maker-admission` 的退出码 `2` 表示证据不足而被正常拒绝。v5 的默认最低条件为 28 天、500 Fill、至少 50 个已闭合独立 event、净 MTM PnL > 0、单侧 95% 日 PnL 下界 > 0、event block-bootstrap 单侧 95% 均值下界 > 0、移除最大赢家后仍盈利，以及最大回撤不超过 25 USDC。正式 event 检验固定在预先声明的首批 50 个样本，防止反复查看直到偶然通过。任何 `RESEARCH_ENTRY` 都会令当前 evidence generation 不具备 production admission 资格；模型冻结后必须开启干净的新证据代际。停止 Maker 并等待最后一个 300 秒投影窗口后执行 `scripts/run_trading_core.sh freeze-maker-markout-model`，将命令输出的研究期完整 `data_quality_version` 与 `artifact_id` 分别固定到 `POLYMARKET_CORE_MAKER_MARKOUT_MODEL_SOURCE_VERSION` 和 `POLYMARKET_CORE_MAKER_MARKOUT_MODEL_ARTIFACT_ID`，同时设置 `POLYMARKET_CORE_MAKER_RESEARCH_ENABLED=0`。缺任一固定身份都会在启动配置校验时失败。Live 还要求 `maker-user-stream` 新鲜、官方 geoblock 允许开仓，并且只使用认证频道的 `CONFIRMED` Fill。

### `maker-reconcile-lifecycle`

```bash
scripts/run_trading_core.sh maker-reconcile-lifecycle
```

只消费已经进入 `canonical_event` 的结算事实，不访问交易接口。命令会重放 `MARKET_RESOLVED`、生成逐 token payout、幂等结算 Shadow Maker 库存并输出 lifetime metrics。重复执行不会重复确认收益。Live 模式只投影终态估值，不会伪造赎回或提前增加自由现金。若同一市场出现冲突 payout，相关库存保持隔离且退出码为 `2`。

### `reconcile-market-resolutions`

```bash
scripts/run_trading_core.sh reconcile-market-resolutions
```

这是 WS 终局消息的独立补偿层。命令只扫描尚无 terminal payout 的非零 Maker 库存；优先使用持久 `market_registry_token`，身份缺失时通过官方 `markets-by-token` 恢复 condition，再用官方 `GET /markets/{condition_id}` 核实终态。未闭市属于正常 pending；网络失败、字段畸形、token 集合冲突、非终态价格或 winner/payout 不一致均退出码 `2` 且不落账。`polymarket-trading-core-resolution-reconcile.timer` 每两分钟运行，追加事实、投影 payout 并幂等结算 Shadow。Live 库存绝不由该任务自动赎回。

生产 release 的 `run_trading_core.sh` 会在交互 shell 未加载 systemd EnvironmentFile 时自动发现共享的 `data/trading-core/trading-core-v2.sqlite3`，避免人工维护命令误建旁路数据库；显式设置 `POLYMARKET_CORE_DB` 时仍以显式值为准。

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

## SQLite 与备份

生产服务通过 `/srv/polymarket-insider-tracker/shared/sqlite/current` 加载项目隔离的 SQLite 3.53.3，不替换 Ubuntu 系统库，也不影响 `/opt/lianghua`。`audit` 和 Maker Live gate 会拒绝缺少 WAL-reset 修复的运行时。

```bash
sudo scripts/build_sqlite_runtime.sh
scripts/run_trading_core.sh maintain-core
scripts/run_trading_core.sh backup-core \
  --directory /srv/polymarket-insider-tracker/shared/backups/trading-core
```

- `maintain-core` 每 15 分钟删除超过 120 分钟的 mid 样本和超过 24 小时的非活跃盘口状态，只处理可重建投影，不删除 `canonical_event`、订单、Fill、账本或指标。
- `backup-core` 使用 SQLite `VACUUM INTO` 在线生成压缩的一致性快照，并在原子发布前执行 `quick_check`。持续写入会让增量 Backup API 反复重启，因此禁止恢复旧实现，也禁止用裸 `cp`、`immutable=1` 或 `nolock` 复制/检查活跃 WAL 数据库。
- `polymarket-trading-core-maintenance.timer`、`polymarket-trading-core-resolution-reconcile.timer` 与 `polymarket-trading-core-backup.timer` 各自使用独立的单实例 `flock`；备份不会再长期占用维护锁。异常退出留下的受控 partial 会在下次备份开始前清理。

## 验证

```bash
python -m unittest discover -s src/tests -v   # 196 tests
python -m compileall -q src scripts/trading_core.py
git diff --check
```

当前 r27 生产合同：CLOB、Dashboard、Maker Shadow 应正常；盘口状态必须来自当前 epoch 的真实 WS 快照及后续增量，mid/成交历史必须覆盖 markout 时间窗口。盘口 REST 只允许作为不阻塞、不覆盖更新 WS 的后台修复；闭市 REST 是独立的库存驱动终局补偿，只能追加经严格校验的官方 payout。Shadow 公开成交必须通过按 `(order_id, source_event_id)` 去重的原子应用更新队列、Fill 和库存；已失效的 v1 证据不得进入可信统计或准入。SQLite 必须通过运行时版本门和 `quick_check`。33 个历史持仓已经完成赎回、账本结算与官方账户对账，`unlinked_positions=0`。账户全量分页水位的覆盖终点是本次抓取的 `observed_at`，不是某条历史仓位的 `endDate`。Live 开关仍保持关闭且不得存在真实 Maker 单、arm 或 `ACK_UNKNOWN`；新 evidence profile 必须从零满足 Maker Admission，技术审计通过不能解释为盈利能力已经成立。
