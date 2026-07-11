# 架构审查

审查对象：`polymarket-insider-tracker` 做市系统
最后更新：`2026-07-11`
当前版本：maker-production-r19

## 系统分层

项目分为 5 层：

### 1. 数据采集层

| 模块 | 数据源 | 职责 |
|---|---|---|
| `clob_stream.py` | Polymarket CLOB WebSocket | 实时盘口流（BOOK_SNAPSHOT / BOOK_DELTA / BEST_BID_ASK / CLOB_TRADE） |
| `market_universe.py` | Gamma API | 活跃市场发现（带 3 次重试 + 60s 超时） |
| `onchain_bridge.py` | Polygon OrderFilled（via polymarket_cache.sqlite） | 链上成交桥接（maker/taker 身份保留） |
| `polymarket_api.py` | Polymarket Data API | 账户事实（positions / cash / activity） |

### 2. 策略层

| 模块 | 职责 |
|---|---|
| `book_builder.py` | 维护内存实时订单簿（LiveOrderBookManager） |
| `market_maker.py` | Avellaneda-Stoikov 报价计算（reservation_price + half_spread） |
| `maker_worker.py` | 做市 worker（报价 → 撤旧 → 挂新 → 写状态） |
| `shadow_worker.py` | Shadow 决策 worker（旧信号链，仍运行） |

### 3. 执行层

| 模块 | 职责 |
|---|---|
| `venues.py` | ShadowVenue（模拟）/ PyClobVenue（GTC POST_ONLY 限价单 + 撤单） |
| `execution.py` | 意图状态机（PROPOSED → ... → RESTING → FILLED → RECONCILED） |
| `client_builder.py` | py-clob-client 认证客户端构建 |
| `risk.py` | 组合风险服务 |

### 4. 账本与对账层

| 模块 | 职责 |
|---|---|
| `accounting.py` | 不可变双重记账（hash 链 + 密封触发器 + append-only） |
| `reconciliation.py` | 对账解决服务 |
| `account_sync.py` | 官方账户事实同步 |
| `audit.py` | 系统审计（13 项检查） |

### 5. 展示层

| 模块 | 职责 |
|---|---|
| `dashboard_api.py` | Dashboard API server（读取 trading-core-v2 SQLite） |
| `dashboard/index.html` | 前端页面（概览 / 做市 / 账户 / 持仓 / 账本 / 信号 / 服务） |
| `dashboard/assets/app.js` | 前端逻辑（10s 自动刷新） |

## 数据流

```text
CLOB WebSocket ──────────────→ LiveOrderBookManager ──→ MarketMakerStrategy
Gamma API ──────→ ActiveMarketUniverse ──→ token list ──→   (报价计算)
Polygon OrderFilled ──→ onchain-cache bridge ──→ canonical_event
                                                           ↓
                                                    POST_ONLY 限价单
                                                    (ShadowVenue / PyClobVenue)
                                                           ↓
                                                    AccountingLedger
                                                    (不可变双重账本)
                                                           ↓
                                                    Reconciliation
                                                    (对账 / 断裂 / 解决)
                                                           ↓
                                                    Dashboard API
                                                    (实时 UI 展示)
```

## 关键设计决策

### 为什么选择做市而非方向性交易

旧链（Scheme D + V16 + insider_analyzer）的 dry-run 结果为 -13.44% ROI（100 笔交易，统计显著为负）。"跟随聪明钱"策略在 Polymarket 上已被证伪——链上 OrderFilled 数据不包含额外信息量。

做市策略的 edge 来自提供流动性获得的价格补偿，不需要预测价格方向。冷启动时模型默认返回市场中间价，但作为 maker（挂单在 mid 附近），edge = 0 而非 -spread/2（taker 的数学必然）。

### 为什么用 Avellaneda-Stoikov

- 解析解，不需要训练数据，冷启动即可运行
- 参数（gamma / sigma / k）有物理含义，可用简单统计估算
- 库存自动偏移：库存越多，报价越偏向卖出方向
- 代码量小（~165 行），易于验证和维护

### 为什么 POST_ONLY

确保做市单永远不会意外吃单。如果挂单价穿过中间价（变成 taker 单），订单被拒绝。这保证了做市商永远是 maker（赚 spread）而非 taker（付 spread）。py_clob_client 0.34.6 已支持 `post_order(order, OrderType.GTC, post_only=True)`。

### 为什么新建 maker_worker.py 而非改 pipeline.py

pipeline.py 为方向性交易设计（候选事件 → 特征 → 模型 → signal → risk → execution）。做市逻辑完全不同（实时盘口 → 报价 → 挂单 → 监控 → 撤单 → 重新报价）。两个 worker 共享 event_store / accounting / execution 基础设施，但各自有独立的决策逻辑。

## 配置层

- `config.py`：CoreConfig dataclass，所有参数从环境变量加载
- 做市参数：gamma / min_spread / max_spread / order_size / max_inventory / requote_interval
- 风控参数：max_single_risk_pct / max_event_risk_pct / max_total_open_risk_pct
- 准入参数：min_shadow_positions (300) / min_shadow_days (84) / min_profit_factor_lcb (1.10)

## 安全边界

1. **账本不可变**：ledger_batch / ledger_line / ledger_batch_seal 都有 `no_update` / `no_delete` 触发器
2. **时间防泄漏**：event_time / available_at / ingested_at / decision_at 四个时间戳
3. **模式隔离**：shadow / live 永久隔离，不允许跨模式回退
4. **PnL 只能从事实派生**：Fill / fee / cash flow / redeem，不允许估计
5. **Live 多重门**：mode=live + 静态开关 + admission + 数据水位 + 账户真值 + 无未解释差异 + 数据库 arm
6. **POST_ONLY 保证**：做市单永远不会变成 taker 单
7. **对账 append-only**：break 不可删除或覆盖，只有更新的 OK 快照可解决

## 已归档的旧系统

- `scheme_d/` → `archives/scheme_d-archived-20260711/`（8000+ 行死代码，已归档）
- 旧链服务（reconciler / sentinel / global-trades-refresh）已停止 + 禁用
- `src/` 中的旧文件（fetcher.py / trade_executor.py / insider_analyzer.py 等）保留但不再被新系统调用
- Dashboard 已完全重写，不再引用旧链数据源
