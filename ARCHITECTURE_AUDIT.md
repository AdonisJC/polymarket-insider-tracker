# 架构审查

审查对象：`polymarket-insider-tracker` 做市系统
最后更新：`2026-07-11`
当前版本：maker-production-r20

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
| `venues.py` | Shadow 下单适配 / PyClobVenue（GTC POST_ONLY 限价单 + 撤单） |
| `maker_store.py` | 持久化订单事件、不可变 Fill、库存与 MTM PnL 投影 |
| `maker_user_stream.py` | Live 认证用户流；只接纳 CONFIRMED 成交 |
| `maker_gate.py` | Maker 专用 fail-closed 风险与实盘门 |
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
                                              (Shadow queue model / PyClobVenue)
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

做市策略争取的 edge 来自提供流动性的价格补偿，而不是必须预测方向。它仍暴露于排队、逆向选择、费用与库存重估风险；冷启动能生成报价不等于冷启动已有可验证 edge。

### 为什么用 Avellaneda-Stoikov

- 解析解，不需要训练数据即可生成初始报价；盈利能力仍必须用前向数据验证
- 参数（gamma / sigma / k）有物理含义，可用简单统计估算
- 库存自动偏移：库存越多，报价越偏向卖出方向
- 代码量小（~165 行），易于验证和维护

### 为什么 POST_ONLY

确保做市单不会意外吃单。如果挂单价会穿越对手最优价（变成 taker 单），订单应被拒绝。它只保证 maker 身份，不保证成交或盈利。py_clob_client 0.34.6 支持 `post_order(order, OrderType.GTC, post_only=True)`。

### 为什么新建 maker_worker.py 而非改 pipeline.py

pipeline.py 为方向性交易设计（候选事件 → 特征 → 模型 → signal → risk → execution）。做市逻辑完全不同（实时盘口 → 报价 → 挂单 → 监控 → 撤单 → 重新报价）。两个 worker 共享 event_store / accounting / execution 基础设施，但各自有独立的决策逻辑。

## 配置层

- `config.py`：CoreConfig dataclass，所有参数从环境变量加载
- 做市参数：gamma / min_spread / max_spread / order_size / max_inventory / requote_interval
- 风控参数：max_single_risk_pct / max_event_risk_pct / max_total_open_risk_pct
- Maker 准入参数：min_admission_fills (500) / min_admission_days (28) / max_drawdown_usdc (25)
- 收益门：净 MTM PnL > 0，且单侧 95% 日 PnL 置信下界 > 0

## 安全边界

1. **账本不可变**：ledger_batch / ledger_line / ledger_batch_seal 都有 `no_update` / `no_delete` 触发器
2. **时间防泄漏**：event_time / available_at / ingested_at / decision_at 四个时间戳
3. **模式隔离**：shadow / live 永久隔离，不允许跨模式回退
4. **PnL 只能从事实派生**：Fill / fee / cash flow / redeem，不允许估计
5. **Live 多重门**：mode=live + 全局/Maker 静态开关 + admission + 数据水位 + 认证用户流 + 账户真值 + 无未解释差异 + 数据库 arm
6. **POST_ONLY 保证**：做市单永远不会变成 taker 单
7. **对账 append-only**：break 不可删除或覆盖，只有更新的 OK 快照可解决

## 已归档的旧系统

- `scheme_d/` → `archives/scheme_d-archived-20260711/`（8000+ 行死代码，已归档）
- 旧链服务（reconciler / sentinel / global-trades-refresh）已停止 + 禁用
- `src/` 中的旧文件（fetcher.py / trade_executor.py / insider_analyzer.py 等）保留但不再被新系统调用
- Dashboard 已完全重写，不再引用旧链数据源

## r20 审查结论

`maker-production-r20` 将主链升级为“广域发现 → 热执行宇宙 → 独立心跳 → 0.5 秒有界原子微批 → 逐 Token 当前 epoch 快照 → 经济性筛选 → 可执行订单 → 保守 Fill → 版本化指标与准入”。单 shard/Token 故障不再扩大为全局撤单，watermark 每十秒节流并且 Token 文件变化只开启必要的新快照 epoch。

旧 `maker-as-v2` 与 r22 指标不进入 `maker-as-v3 / maker-feed-v3:<evidence-profile>` Admission；局部行情缺口只 censor 受影响订单，并由最大 censor 比例门阻止选择性删除不利样本。r23 把永久经济事实与可重建盘口状态分离，修复 WS delta 读取合同和按成交笔数截断 markout 历史的问题，并要求含 WAL-reset 修复的 SQLite。Live 还必须具有新鲜且未阻断的官方 geoblock 检查。当前系统适合正式运行 Shadow 重新积累证据，但尚不具备 Live 准入。
