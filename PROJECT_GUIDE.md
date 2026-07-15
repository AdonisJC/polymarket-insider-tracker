# Polymarket 做市系统项目指南

> 最后更新：2026-07-15
> 适用部署：神舟主机 `/srv/polymarket-insider-tracker`
> 当前版本：resolution-reconcile-r27（官方闭市结果补偿与库存终局闭环）

---

## 1. 系统定位

本系统是一个 Polymarket CLOB 做市系统。它不把方向预测作为主要收益来源，而是通过双边 POST_ONLY 限价单争取价差补偿、返利和流动性奖励。

核心假设：潜在 edge 来自提供流动性获得的价格补偿，而不是“挂单必赚”。单边成交只会改变现金与库存；只有后续反向成交或结算、扣除费用并按真实价格重估后，才知道是否产生净收益。排队、逆向选择和库存风险都可能使 PnL 为负。

---

## 2. 策略层

### 2.1 Avellaneda-Stoikov 报价模型

文件：`src/trading_core/market_maker.py`

报价公式（简化版）：

```
reservation_price = mid_price - gamma * inventory_shares * sigma^2 / 2
half_spread = gamma * sigma^2 / 2 + (1 / gamma) * ln(1 + gamma / k)

bid_price = reservation_price - half_spread
ask_price = reservation_price + half_spread
```

其中：
- `gamma` = 风险厌恶系数（配置：`POLYMARKET_CORE_MAKER_GAMMA`，默认 0.1）
- `sigma` = 近期价格波动率（从 CLOB_TRADE 事件估算）
- `k` = 订单到达率参数（默认 1.5）
- `inventory` = 当前持仓量（正=多头，负=空头）

当库存超过 `max_inventory_usdc` 时，策略自动进入库存减少模式——只挂减仓方向的订单。

### 2.2 做市 Worker

文件：`src/trading_core/maker_worker.py`

每个周期：
1. 读取目标 token 列表（从 active-token-ids.txt）
2. 从持久化的近期 WebSocket 事件恢复盘口；仅对缺失盘口使用 REST fallback
3. 对每个 token，读取 LiveOrderBookManager 中的实时盘口并校验新鲜度
4. 计算 Avellaneda-Stoikov 报价
5. 报价不变时保留原单和队列位置；价格或风险改变时才撤旧并提交新 POST_ONLY 限价单
6. 将状态写入 `data/runtime/maker-state.json`（供 Dashboard 读取）

### 2.3 实时盘口维护

文件：`src/trading_core/book_builder.py`

从 CLOB WebSocket 事件维护内存中的实时订单簿：
- `BOOK_SNAPSHOT` → 全量替换
- `BOOK_DELTA` → 增量更新（添加/修改/删除价格档）
- `BEST_BID_ASK` → 更新最优买卖价

也支持通过 REST API `/book` 端点校正盘口（`reconcile_from_rest`）。

---

## 3. 数据层

### 3.1 数据源

| 数据源 | 用途 | 频率 |
|---|---|---|
| CLOB WebSocket | 实时盘口（BOOK_SNAPSHOT / BOOK_DELTA / BEST_BID_ASK） | 持续 |
| Gamma API | 市场发现（活跃 token universe） | 每 15 分钟 |
| Polygon OrderFilled | 链上成交（onchain-indexer → onchain-cache bridge） | 每分钟 |
| Polymarket Data API | 账户事实（positions / cash / equity） | 每 5 分钟 |

### 3.2 数据库

| 数据库 | 位置 | 内容 |
|---|---|---|
| trading-core-v2.sqlite3 | shared/data/trading-core/ | 核心数据库（事件、账本、持仓、信号、审计、对账） |
| polymarket_cache.sqlite | shared/data/cache/ | 链上成交缓存（onchain_indexer 写入） |

### 3.3 数据新鲜度

`source_watermark` 表记录每个数据源的覆盖窗口和完整性。Dashboard 实时展示水位状态。

---

## 4. 账本与对账

### 4.1 不可变双重记账

文件：`src/trading_core/accounting.py`

- 每个批次（ledger_batch）包含至少 2 行分录（ledger_line），借方总额 = 贷方总额。
- 批次通过 hash 链链接（previous_hash → batch_hash）。
- 密封触发器（ledger_seal_validate）在 INSERT 时验证借贷平衡。
- 所有账本表（batch / line / seal）都有 `no_update` / `no_delete` 触发器，强制 append-only。

### 4.2 对账

- `account_snapshot` 表记录外部账户真值（cash / positions_value / equity）。
- `reconciliation_break` 表记录内部账本与外部真值的差异。
- `reconciliation_break_resolution` 表记录差异解决证据。
- 导入外部持仓命令：`import-external-positions`（为每个 external_unlinked 持仓和现金创建账本批次）。

---

## 5. 执行层

### 5.1 执行模式

| 模式 | 说明 | Venue |
|---|---|---|
| shadow | 真实行情、保守队列成交模型，不提交真实订单 | trade-through-queue-v2-atomic-application |
| live | 真实做市，提交 GTC POST_ONLY 限价单 | PyClobVenue（py-clob-client） |

### 5.2 意图状态机

```
PROPOSED → RISK_RESERVED → PREFLIGHT_OK → SUBMITTING
  → RESTING（做市新增：挂单等待成交）
  → PARTIAL / FILLED / CANCELED / REJECTED
  → RECONCILED（最终状态）
```

### 5.3 POST_ONLY 保证

所有做市订单使用 `post_only=True`：
- 如果挂单价会穿越对手最优价（变成 taker 单），订单被拒绝。
- 确保被交易所接受的订单保持 maker 身份，而不是意外成为 taker；这不保证订单会成交，更不保证最终盈利。

---

## 6. Dashboard

### 6.1 API Server

文件：`src/trading_core/dashboard_api.py`

端口：8787（通过 Tailscale 访问 `http://<主机IP>:8787`）

| 端点 | 数据源 | 用途 |
|---|---|---|
| /api/overview | trading-core-v2.sqlite3 | 系统概览（模式/权益/持仓/断裂/账本/信号/Token） |
| /api/account | account_snapshot + reconciliation_break | 账户与对账 |
| /api/positions | root_position | 持仓管理 |
| /api/ledger | ledger_batch + ledger_line | 账本流水 |
| /api/signals | signal_decision | 信号决策 |
| /api/watermarks | source_watermark | 数据新鲜度 |
| /api/audit | audit-state.json | 审计结果 |
| /api/services | systemctl | 服务状态 |
| /api/maker | maker-state.json | 做市状态 |

### 6.2 前端

- `dashboard/index.html` — 7 个页面：概览、做市、账户与对账、持仓、账本、信号、服务
- `dashboard/assets/app.js` — 前端逻辑（10s 自动刷新，消费 /api/all）
- `dashboard/assets/style.css` — 深色主题设计系统

---

## 7. 系统服务

### 7.1 运行中的服务

| 服务 | 类型 | 说明 |
|---|---|---|
| polymarket-trading-core-clob | 常驻 | CLOB WebSocket 盘口流 |
| polymarket-smart-money-dashboard | 常驻 | Dashboard API server |
| polymarket-trading-core-maker | 常驻（已启用） | 做市 worker（shadow 生产模式） |
| polymarket-trading-core-maker-user | 常驻（Shadow 停用） | Live 认证 CONFIRMED Fill 用户流 |

### 7.2 定时器

| 定时器 | 频率 | 说明 |
|---|---|---|
| polymarket-trading-core-onchain-cache | 每分钟 | 链上成交桥接 |
| polymarket-trading-core-shadow | 已停用 | 退役的方向策略 worker；不得与 Maker 并行 |
| polymarket-trading-core-account | 每 5 分钟 | 账户真值同步 |
| polymarket-trading-core-audit | 每 5 分钟 | 系统审计 |
| polymarket-trading-core-universe | 每 15 分钟 | 市场宇宙刷新 |
| polymarket-trading-core-maker-admission | 每天 | 发布 Maker 前向统计准入 |
| polymarket-trading-core-resolution-reconcile | 每 2 分钟 | 补偿错过的官方闭市结果并幂等结算 Shadow 库存 |
| polymarket-smart-money-onchain-indexer | 每 3 分钟 | Polygon OrderFilled 索引 |
| polymarket-smart-money-account-truth | 每 5 分钟 | 账户真值发布 |
| polymarket-smart-money-log-cleanup | 每天 | 日志清理 |
| polymarket-smart-money-cache-maintenance | 每周 | 缓存维护 |

### 7.3 已停服务（旧链）

以下服务已停止并禁用，不再运行：

- `polymarket-smart-money-reconciler.timer`
- `polymarket-smart-money-live-position-sentinel.timer`
- `polymarket-smart-money-global-trades-refresh.timer`

旧链代码（scheme_d/）已归档到 `archives/scheme_d-archived-20260711/`。

---

## 8. 配置

环境变量（`polymarket-smart-money.env`）：

```bash
# 核心模式
POLYMARKET_CORE_MODE=shadow          # shadow | live
POLYMARKET_CORE_LIVE_ENABLED=0       # 1 时允许 live
POLYMARKET_CORE_DB=...               # trading-core SQLite 路径

# 做市参数
POLYMARKET_CORE_MAKER_GAMMA=0.1       # 风险厌恶系数
POLYMARKET_CORE_MAKER_MIN_SPREAD=0.02 # 最小 spread（2 分钱）
POLYMARKET_CORE_MAKER_MAX_SPREAD=0.15 # 最大 spread
POLYMARKET_CORE_MAKER_ORDER_SIZE_USDC=5.0  # 单笔挂单金额
POLYMARKET_CORE_MAKER_MAX_INVENTORY_USDC=50.0  # 最大库存
POLYMARKET_CORE_MAKER_REQUOTE_SECONDS=5   # 循环检查间隔；不变报价不会撤单
POLYMARKET_CORE_MAKER_MIN_MARKETS=3  # 最少做市市场数
POLYMARKET_CORE_MAKER_MAX_MARKETS=20 # 最多做市市场数
```

---

## 9. 验证

```bash
# 测试
python -m unittest discover -s src/tests -v   # 155 tests

# 审计
python scripts/trading_core.py audit

# 做市单次测试
python scripts/trading_core.py market-make-once

# Dashboard API 测试
curl http://localhost:8787/api/overview
```

## 10. r22 当前结论

- 生产运行：CLOB、Dashboard、Maker Shadow 正常常驻，Maker Admission 定时器已启用；认证 Maker User Stream 在 Shadow 阶段按设计停用。
- Shadow 行为：使用真实公开成交、下单时队列前置量和严格价格穿透规则，通过 `trade-through-queue-v2-atomic-application` 原子生成 Fill；禁止无库存裸 SELL，跨数据缺口订单不得补记 Fill。
- 行情架构：广域目录与热执行宇宙分离；最多 40 个候选市场进入完整 CLOB 订阅，Maker 再按成交到达率、队列、深度、markout、奖励约束和到期风险选择最多 20 个市场。
- 故障边界：当前连接 epoch 的 Token 快照、真实盘口新鲜度和双边深度同时通过才可报价；单市场异常只撤对应 YES/NO，账户/用户流/未知订单才触发全局 kill switch。
- 性能与稳定性：WebSocket 事件使用 `0.5s / 1000 events / 500 frames` 有界微批并与 shard 水位单事务落库；REST 每分钟最多渐进补偿 6 个 Token、单请求 3 秒，不能拖住健康市场。稳定报价保留队列位置，默认每 `5s` 发起下一次检查。
- 安全状态：Live 开关关闭，真实 Maker 订单、有效 arm、`ACK_UNKNOWN` 均为零；风险预算不超过 `100 USDC`。
- 当前阻断：33 个历史外部持仓已全部赎回、结算并通过账户对账，`unlinked_positions=0`；Live 仍只因 Maker Admission 尚无足够的 28 天/500 Fill 前向样本、正净 PnL 与正的单侧 95% 日 PnL 置信下界而保持关闭。
- 直接判断：r22 修复了 WS 冷启动、重启回放、静态盘口误判 stale、REST 关键路径和前向证据双重否决；是否真正赚钱仍只能由新 evidence profile 下至少 28 天/500 Fill 的前向证据和后续 tiny-live 证明。
