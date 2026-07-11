# Polymarket 做市系统项目指南

> 最后更新：2026-07-11
> 适用部署：神舟主机 `/srv/polymarket-insider-tracker`
> 当前版本：maker-production-r19（持久化订单与保守 Shadow Fill）

---

## 1. 系统定位

本系统是一个 Polymarket CLOB 做市系统。它不预测价格方向，而是通过双边挂 POST_ONLY 限价单赚取 spread。

核心假设：做市的 edge 不来自"比市场更准"，而是来自提供流动性获得的价格补偿。做市商在 bid 和 ask 两侧挂限价单，每被吃一次就赚半个 spread。风险是库存风险——可能在错误方向积累仓位。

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
2. 通过 REST API 拉取盘口快照（60s 间隔，用于初始化和校正）
3. 对每个 token，读取 LiveOrderBookManager 中的实时盘口
4. 计算 Avellaneda-Stoikov 报价
5. 撤销旧挂单，提交新 POST_ONLY 限价单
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
| shadow | 真实行情、保守队列成交模型，不提交真实订单 | trade-through-queue-v1 |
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
- 如果挂单价会穿过中间价（变成 taker 单），订单被拒绝。
- 确保做市商永远是 maker（赚 spread）而非 taker（付 spread）。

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

### 7.2 定时器

| 定时器 | 频率 | 说明 |
|---|---|---|
| polymarket-trading-core-onchain-cache | 每分钟 | 链上成交桥接 |
| polymarket-trading-core-shadow | 每 30 秒 | Shadow 决策 worker |
| polymarket-trading-core-account | 每 5 分钟 | 账户真值同步 |
| polymarket-trading-core-audit | 每 5 分钟 | 系统审计 |
| polymarket-trading-core-universe | 每 15 分钟 | 市场宇宙刷新 |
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
POLYMARKET_CORE_MAKER_REQUOTE_SECONDS=30  # 重新报价间隔
POLYMARKET_CORE_MAKER_MIN_MARKETS=3  # 最少做市市场数
POLYMARKET_CORE_MAKER_MAX_MARKETS=20 # 最多做市市场数
```

---

## 9. 验证

```bash
# 测试
python -m unittest discover -s src/tests -v   # 98 tests

# 审计
python scripts/trading_core.py audit

# 做市单次测试
python scripts/trading_core.py market-make-once

# Dashboard API 测试
curl http://localhost:8787/api/overview
```
