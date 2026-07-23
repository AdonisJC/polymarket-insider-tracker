# Polymarket 做市系统项目指南

> 最后更新：2026-07-23
> 适用部署：神舟主机 `/srv/polymarket-insider-tracker`
> 当前版本：v5.1.8（per-token 双侧 markout floor + 不对称 spread 校准）
> Shadow 实证：10.5 天 / 1811 fills / spread capture -0.0197 / PnL -$549 已实现 + -$524 未实现库存

v5 的完整设计、不变量、研究/正式证据代际切换、回放与 Live 准入见 `docs/MAKER_V5_QUEUE_AWARE_CONTROL.md`。v4 章节保留为历史基线；v4 证据不得混入 v5。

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

# v5.1.8: per-token 双侧 markout floor
bid_adverse = max(0, -markout_60s_buy + exit_half_spread_buy)
ask_adverse = max(0, -markout_60s_sell + exit_half_spread_sell)
half_spread = max(half_spread, bid_adverse, ask_adverse)

bid_extra = max(0, bid_adverse - half_spread)   # 额外加宽 bid
ask_extra = max(0, ask_adverse - half_spread)   # 额外加宽 ask

bid_price = reservation_price - half_spread - bid_extra
ask_price = reservation_price + half_spread + ask_extra
```

其中：
- `gamma` = 风险厌恶系数（配置：`POLYMARKET_CORE_MAKER_GAMMA`，默认 0.1）
- `sigma` = 近期价格波动率（从 CLOB_TRADE 事件估算）
- `k` = 订单到达率参数（默认 25.0）
- `inventory` = 当前持仓量（正=多头，负=空头）
- `markout_60s_buy/sell` = 该 token BUY/SELL 侧的 60 秒 fill 后 mid 移动均值（per-token 逆向选择证据）
- `exit_half_spread_buy/sell` = 退出库存时需要穿越的 bid/ask 半价差

当库存超过 `max_inventory_usdc` 时，策略自动进入库存减少模式——只挂减仓方向的订单。

v5.1.8 新增 `bid_half_spread` 和 `ask_half_spread` 字段到 `MakerQuote`，允许双侧独立加宽。当某侧 adverse selection 更严重时，该侧 spread 自动加宽，另一侧保持正常。

### 2.2 做市 Worker

文件：`src/trading_core/maker_worker.py`

每个周期：
1. 读取 active market/token 事实与结构化 `gameStartTime/endDate`
2. 计算 NORMAL / REDUCE_ONLY / EXIT_ONLY；无可靠截止时间或赛中无 fair value 时禁止加风险
3. 从持久化 WebSocket 状态恢复盘口；REST 只作后台渐进补偿
4. 计算每个 Token 的 Avellaneda-Stoikov 候选价与真实 Fill 经济性证据
5. 在整个 YES/NO condition 上联合规划，枚举全部 BUY 部分成交子场景并执行单 condition/组合终局最坏损失门
6. 报价不变时保留队列；只隔离异常 condition，不因局部缺价全局停机
7. 将订单、Fill、真实 Fill markout、库存、终局结算与状态写入不可变账本和 `maker-state.json`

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
| /api/maker-v5 | maker 状态 + v5 精确分区 SQLite 投影 | 前向准入、队列控制、markout、event episode、风险、订单和局部隔离原因 |
| /api/maker-v4 | 兼容别名 | 返回同一份当前 v5 投影，供旧客户端过渡 |

### 6.2 前端

- `dashboard/index.html` — 4 个 v5 观测面：前向准入、成交证据、风险与订单、系统健康
- `dashboard/assets/app.js` — 每 10 秒并行消费 4 个有界端点，不再拉取 `/api/all` 全量聚合
- `dashboard/assets/style.css` — 桌面与移动端自适应的深色控制台设计系统

`maker_dashboard.py` 只接受当前 `(mode, strategy_version, evidence_profile)` 的精确证据分区，
旧版本只保留审计，不混入 v4 计数或 PnL。数据库连接强制 `mode=ro`、
`PRAGMA query_only=ON`；5 秒缓存仅减轻大库读取压力，不运行 Admission、不写 metric、
不发单。Dashboard 的 gate 视图是最近一次正式 Admission 加当前只读进度，不是新的准入裁决。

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
POLYMARKET_CORE_MAKER_REDUCE_ONLY_SECONDS=86400 # 安全截止前仅减风险
POLYMARKET_CORE_MAKER_EXIT_ONLY_SECONDS=3600    # 安全截止前仅退出
POLYMARKET_CORE_MAKER_MAX_CONDITION_LOSS_USDC=10
POLYMARKET_CORE_MAKER_SHADOW_BOOTSTRAP_CONDITION_LOSS_USDC=5
POLYMARKET_CORE_MAKER_MAX_PORTFOLIO_WORST_LOSS_USDC=40
POLYMARKET_CORE_MAKER_MIN_CLOSED_EVENTS=50
```

---

## 9. 验证

```bash
# 测试
python -m unittest discover -s src/tests -v

# 审计
python scripts/trading_core.py audit

# 做市单次测试
python scripts/trading_core.py market-make-once

# Dashboard API 测试
curl http://localhost:8787/api/overview
curl http://localhost:8787/api/maker-v5
```

## 10. v5.1.8 当前结论

### 系统工程层面

- 生产运行：CLOB、Dashboard、Maker Shadow 正常常驻（v5.1.8，23 小时 0 ImmutableControlConflict 崩溃）。
- 334 tests pass（1 skip），本地和远程一致。
- CLOB feed 稳定（80K mid samples / 10min），markout 证据积累正常（6387 samples / 69 tokens）。
- per-token 双侧 markout floor 代码实现干净、有 6 个专项测试覆盖。
- Shadow 行为：使用真实公开成交、下单时队列前置量和严格价格穿透规则，通过 `trade-through-queue-v2-atomic-application` 原子生成 Fill；禁止无库存裸 SELL。
- 安全状态：Live 开关关闭；总资金占用 `100 USDC` 硬上限，另有 `10 USDC/condition` 与 `40 USDC/portfolio` 的终局部分成交最坏损失上限。

### Shadow 实证结论（10.5 天 / 1811 fills）

- **Spread capture 始终为负**：pre-v5.1.7 = -0.0301，v5.1.7 = -0.0273，v5.1.8 = -0.0197。每次改版都改善了 capture，但从未达到 0。
- **PnL 持续亏损**：全生命周期已实现 -$549 + 未实现库存 $524（92 个 token 卡住 1469 shares）。
- **逆向选择是结构性的**：80% 的 BUY fill 后价格下跌；BUY 侧 markout -0.0243 vs SELL 侧 -0.0174。
- **盈亏结构不利**：61 个 token 盈利 +$75，200 个 token 亏损 -$623；盈亏比 0.12。
- **根因**：Polymarket 是 event-driven 市场，A-S 连续做市模型的前提假设（连续波动率、对称信息）不成立。informed traders 在信息公布前抢先吃做市商的 bid，价格跳跃后做市商在低价被迫卖出。

### 直接判断

系统已经具备可投产运行 Shadow 的风险、控制和证据闭环。但 **Shadow 实证已证明当前策略在 Polymarket 市场结构下不可盈利**。这不是可以通过继续微调 spread 参数解决的问题——需要根本性的策略变更（如事件套利、resolution 套利、或转向其他市场结构）。在 PnL 持续转正之前不应投真实资金 Live。
