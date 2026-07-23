# Polymarket Market Maker

一套以 Avellaneda-Stoikov 做市策略为核心的 Polymarket 自动化交易系统。

系统不依赖方向预测作为主要收益来源，而是通过在 Polymarket CLOB 上提供 POST_ONLY 流动性争取 spread、返利和流动性奖励。报价基于库存、波动率、成交到达强度、订单流毒性和 per-token 逆向选择证据动态调整。

> 当前生产模式是 `shadow`。Shadow 使用真实盘口和真实公开成交，按价格穿透与队列前置量生成保守模拟 Fill；只有样本期、成交数、已闭合独立 event、日级与事件级收益下界、去最大赢家稳健性、回撤、账户真值、数据水位、用户成交频道和短时 arm 全部通过后，Live 才可能下单。

> **Shadow 实证结论（10.5 天 / 1811 fills / v5.1.3–v5.1.8）：** 系统工程层面已验证稳定运行（334 tests、3 个 systemd 服务、0 个 ImmutableControlConflict 崩溃），但 Shadow PnL 仍为 **-$549 已实现亏损 + $524 未实现库存**（全生命周期 -$586）。5 个版本的 spread capture 从 -0.0301 改善到 -0.0197，但始终为负——系统在以 0.59 买入、0.56 卖出。详见下方 [Shadow 实证诊断](#shadow-实证诊断)。**在 PnL 持续转正之前不应投真实资金 Live。**

## 系统架构

```text
Polymarket CLOB WebSocket  →  append-only EventStore → LiveOrderBookManager
                                   ↓
Gamma API（市场发现）      →  ActiveMarketUniverse（目标 Token）
                                   ↓
                           MarketMakerStrategy（Avellaneda-Stoikov）
                             · reservation_price = mid - γ·inventory·σ²/2
                             · half_spread = γ·σ²/2 + (1/γ)·ln(1+γ/k)
                             · per-side markout floor (BUY/SELL 独立校准)
                                   ↓
                 MarketPhasePolicy + ConditionPlanner（YES/NO 联合风险）
                                   ↓
                           POST_ONLY 限价单（bid + ask）
                                   ↓
                           Shadow queue/fill model / PyClobVenue
                                   ↓
                           MakerStore（订单事件 / Fill / 库存 / PnL）
                                   ↓
                   Account truth / User WS / Admission / Audit / Live arm
                                   ↓
                           Dashboard（实时 UI）
```

核心实现位于 `src/trading_core/`。

## 关键模块

| 模块 | 职责 |
|---|---|
| `clob_stream.py` | CLOB WebSocket 盘口流（BOOK_SNAPSHOT / BOOK_DELTA / BEST_BID_ASK） |
| `book_builder.py` | 实时盘口维护（内存中双边订单簿） |
| `market_maker.py` | Avellaneda-Stoikov 报价策略 |
| `maker_market_phase.py` | 基于结构化截止时间的 NORMAL / REDUCE_ONLY / EXIT_ONLY 状态机 |
| `maker_condition_planner.py` | YES/NO 联合订单规划与全部部分成交子场景终局风险 |
| `maker_worker.py` | 做市 worker（报价 → 挂单 → 撤单 → 重新报价循环） |
| `maker_store.py` | 可审计订单状态、不可变 Fill、库存成本和 PnL 投影 |
| `market_lifecycle.py` | 持久 market/token 身份、结算 payout、冲突隔离和确定性重放 |
| `resolution_reconcile.py` | 对非零 Maker 库存查询官方闭市状态，补偿错过的 WS 终局事件 |
| `maker_user_stream.py` | 认证用户频道，只接纳 CONFIRMED 实盘成交 |
| `maker_gate.py` | Maker 专用 fail-closed 实盘闸门与资金预算 |
| `maker_admission.py` | Shadow 日级/独立事件级前向收益、置信下界、去最大赢家与回撤准入 |
| `market_universe.py` | Gamma API 市场发现（带重试 + 超时保护） |
| `venues.py` | Shadow 下单适配 / PyClobVenue（实盘 GTC POST_ONLY） |
| `client_builder.py` | py-clob-client 认证客户端构建 |
| `accounting.py` | 不可变双重记账（hash 链 + 密封触发器） |
| `dashboard_api.py` | Dashboard API server（只读暴露受限端点） |
| `maker_dashboard.py` | 当前 Maker 精确证据分区、准入、控制、风险与订单观测投影 |
| `maker_quote_intent.py` | v5 不可变报价授权：价格/数量包络、阶段、风险与证据身份 |
| `maker_order_value.py` | 队列、成交流、Markout 与撤换价值置信下界 |
| `maker_order_controller.py` | 唯一订单生命周期决策边界 |
| `maker_order_control_store.py` | Intent/Decision/Command 事务 Outbox 与重启对账依据 |
| `maker_lifecycle_replay.py` | v4 精确目标与 v5 持久 Intent 的保守离线对照回放 |
| `config.py` | 全系统配置（做市参数 + 风控参数） |

## 核心安全边界

- 账本、事件、模型工件、评估记录不可覆盖（触发器强制 append-only）。
- `event_time / available_at / ingested_at / decision_at` 四个时间严格防止未来数据泄漏。
- `shadow / live` 永久隔离，不允许样本不足时跨模式回退。
- PnL 只能由 Fill、费用、返利和实时库存估值派生；Shadow Fill 明确标记其队列模型版本。
- 活跃多头库存按可执行 bid 估值；已确认结算库存按 payout vector 估值并通过不可变 `maker_settlement` 落账。局部缺价只隔离相关 condition，绝不猜零或触发无关市场全局停机。
- 闭市结果不依赖一次性 WS 消息：库存驱动的 REST 补偿只接受官方、完整、无歧义的终局向量；超时、半终态或冲突结果继续 fail-closed。
- Live 必须同时满足：`mode=live`、全局开关、Maker 专用开关、有效 Maker Admission、完整新鲜数据水位、认证用户频道、最新账户真值、无未解释差异、短时数据库 arm。
- POST_ONLY 确保做市单不会意外吃单——会穿越对手最优价时订单被拒绝而非变成 taker 单。
- POST_ONLY 只保证订单身份，不保证成交、价差收入或盈利；库存重估、逆向选择、费用和排队失败仍可能令净 PnL 为负。
- Reconciliation break 不可删除或覆盖；只有时间更晚且状态为 OK 的快照可作为解决证据。

## 快速开始

```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt

python scripts/trading_core.py init
python -m unittest discover -s src/tests -v
python scripts/trading_core.py audit
```

刷新市场宇宙：

```bash
python scripts/trading_core.py refresh-universe
```

同步账户事实：

```bash
python scripts/trading_core.py sync-account --address 0xYOUR_PROFILE_ADDRESS
python scripts/trading_core.py sync-onchain-cache
```

订阅 CLOB 盘口流：

```bash
python scripts/trading_core.py stream-clob --token-file data/runtime/active-token-ids.txt
```

运行做市（shadow 模式）：

```bash
python scripts/trading_core.py market-make-once    # 单次报价
python scripts/trading_core.py market-make           # 持续循环
python scripts/trading_core.py maker-admission       # 发布统计准入结果
python scripts/trading_core.py reconcile-market-resolutions  # 补偿错过的闭市终局
```

导入外部持仓到账本：

```bash
python scripts/trading_core.py import-external-positions
```

启动 Dashboard API：

```bash
python -m trading_core.dashboard_api
# 默认仅监听 127.0.0.1:8787；生产主机通过 POLYMARKET_DASHBOARD_HOST 绑定 Tailscale IPv4
```

v5 控制台每 10 秒并行读取 `/api/maker-v5`、`/api/services`、`/api/watermarks` 和
`/api/account`，展示前向准入、Fill markout、独立 event episode、终局风险、活跃订单和
系统健康。后端以 SQLite URI `mode=ro` 和 `PRAGMA query_only=ON` 打开数据库，并使用 5 秒
只读缓存；它不会运行 Admission、写入证据、触发报价或改变交易状态。

## Shadow 实证诊断

> 以下结论基于 2026-07-12 至 2026-07-23 共 10.5 天的 Shadow 运行数据（1811 fills，6387 markout samples），覆盖 v5.1.3 至 v5.1.8 共 5 个版本迭代。

### 版本迭代与 spread capture 改善

| 版本 | 运行时间 | Fills | Spread capture | Net PnL | 每小时亏损 | 库存堆积 |
|------|---------|-------|---------------|---------|-----------|---------|
| pre-v5.1.7 | 19h | 1086 | -0.0301 | -$282.8 | -$14.9/h | +796 shares |
| v5.1.7 (touch-join 移除 + markout 锚定) | 21h | 359 | -0.0273 | -$102.6 | -$4.9/h | +223 shares |
| v5.1.8 (per-token 双侧 markout floor) | 23h | 366 | -0.0197 | -$163.2 | -$7.1/h | +503 shares |

每次版本迭代确实改善了 spread capture（-0.0301 → -0.0273 → -0.0197），但 capture 始终为负。

### 核心数学矛盾

- 平均买入价 0.5915 > 平均卖出价 0.5645 — 系统在以 0.59 买入、0.56 卖出。
- 需要总 spread > 0.0617 才能覆盖实测 adverse selection，但实际 spread capture 为 -0.0270（负值）。
- 差距 0.0887 — 需要把 spread 扩大到当前水平的 4 倍才能盈亏平衡，但如此宽的 spread 下 fill rate 会趋近于零。

### 逆向选择（adverse selection）证据

- 6387 个 markout 样本：平均 signed_markout = -0.0207。
- 80% 的 BUY fill 后价格下跌（系统在局部高点买入）；15.8% 的 fill 后价格暴跌 >5 cents。
- BUY 侧 adverse（-0.0243）比 SELL 侧（-0.0174）严重 1.4 倍。
- 37.4% 的 fill 是 adverse 的，只有 21% 是 favorable 的。

### 盈利 token vs 亏损 token

- 262 个 token 有 fills：61 个盈利（23%），200 个亏损（76%）。
- 盈利 token 总贡献 +$75；亏损 token 总损失 -$623；盈亏比 0.12。
- 即使有完美 foresight 只做盈利 token，10 天也只能赚 $75 — 不够覆盖运营成本。
- 顶部四分位 token buy/sell ratio = 0.97（正常做市）；底部四分位 = 1.54（单向库存堆积）。

### 库存堆积

- 92 个 token 有 >5 shares 卡住，总计 1469 shares，成本 $475。
- 平均入场价 0.32 — 多数库存是低价 token，流动性差，难以退出。
- 库存从 v5.1.7 的 $10 增长到 v5.1.8 的 $14。

### 系统工程质量

系统工程层面已验证可靠：
- 334 tests pass（1 skip），本地和远程均一致。
- 3 个 systemd 服务稳定运行，v5.1.8 的 ImmutableControlConflict 从 40 次/19h 降到 0。
- CLOB feed 稳定（80K mid samples / 10min），markout 证据收集正常（6387 samples）。
- per-token markout floor 的代码实现干净、有测试覆盖。

### 根因判断

**这不是可修补的 bug，是策略与市场结构不匹配。** Polymarket 是 event-driven 市场（新闻、比赛、裁决驱动跳跃式价格变动），而 A-S 做市模型假设连续波动率（sigma 是正态扩散）。在 event-driven 市场上，informed traders 在信息公布前抢先吃做市商的 bid，价格跳跃后做市商在低价被迫卖出 — 系统性地高买低卖。

5 个版本的迭代证明了改善是可能的（capture 改善了 33%），但要从 -0.02 改善到 0 需要再改善 100% — 边际收益递减，且每次改版后库存堆积更严重。

## 实盘边界

系统无法保证盈利，也不会声称任何 shadow 结果证明未来收益。做市策略的 edge 来自提供流动性获得的价格补偿，但库存风险可能导致净 PnL 为负。**10.5 天 Shadow 实证已确认这一点：spread capture 始终为负，PnL 持续亏损。**

`maker-lifecycle-r24` 在 r23 状态平面上补齐市场终态：CLOB `MARKET_RESOLVED` 被确定性投影为 payout vector，既支持显式 vector，也支持真实消息中的 `winning_outcome="Over: 0.5, Under: 0.5"` 等额拆分格式。解析器升级只追加版本化修正，不覆盖旧 REJECTED 审计记录。Shadow 库存幂等结算，Live 将经济结算与真实赎回现金严格分离。综合经济分只做排序/研究，Live BUY 还要求按同方向成交、队列、60 秒 markout、退出价差和样本误差得到的净 EV 单侧下界为正。候选订阅保留有界轮换探索，避免固定 Top 40 形成机会盲区。新结算与盈利门进入 evidence profile 指纹，旧 r23 指标不能混入新准入。当前结论仍是“可投产运行 Shadow”，不是“已证明可投真实资金 Live”。

`maker-fill-atomic-r25` 将每个公开成交对每张 Shadow 订单的队列扣减、零 Fill 观察、真实 Fill 和库存投影合并为一个按 `(order_id, source_event_id)` 去重的 SQLite 事务。进程或周期重放不能再次扣队列，也不能把“刚好吃完 queue_ahead”的成交伪造成 Fill。旧 `trade-through-queue-v1` 证据统一写入不可变 `maker_evidence_invalidation`，保留原始行但不进入新指纹准入、库存保护或终局结算；新证据从 `trade-through-queue-v2-atomic-application` 重新积累。

`account-redemption-r26` 增加真实账户历史仓位的独立赎回状态机。signature type 3 账户的条件 Token 实际位于 deposit wallet 合约，因此赎回通过官方 relayer 的 EIP-712 deposit-wallet batch 提交，而不是让 signer EOA 直接调用 CTF。V2 下标准与 NegRisk 仓位都必须经过官方 collateral adapter：adapter 销毁旧 CTF Token、领取 USDC.e 并在同一交易中包装成 pUSD；直接调用旧 CTF 只会留下不被 CLOB V2 计入 cash 的 USDC.e。命令默认只生成计划；真实提交同时要求临时环境门、精确确认短语和单次最大 condition 数。每个 condition 均持久化 PREPARED → SUBMITTING → SUBMITTED → CONFIRMED → RECONCILED 事件；pending 可恢复，提交结果不确定时禁止自动重试，链上 Token 归零、抵押品净增量、仓位生命周期和双重账本必须全部一致才算闭环。

`resolution-reconcile-r27` 消除终局生命周期的单点依赖：每两分钟从 Shadow/Live 的非零 Maker 库存反查持久 market/token 身份，再查询官方 CLOB market 状态。只有 `closed=true`、停止接单、关闭 order book，且两个 Token 的 payout 严格为 `0/1` 或官方确认的 `0.5/0.5` 时，才追加一个幂等 `MARKET_RESOLVED` 事实。随后复用既有投影和 Shadow 结算；Live 仍只取得终态估值，不自动伪造赎回现金。该版本不放宽经济性门、不改变报价参数，也不重置 Admission 证据。

`maker-condition-v5` 在 v4 的 condition/event 风险平面之上加入持久 QuoteIntent、队列价值和订单生命周期控制。订单不因目标轻微漂移而机械撤换；只有硬安全失败、授权过期、价格/可执行余量越界，或具有完整证据且扣除切换成本后替换占优时才改变队列。公开流量按 shares 计量并要求当前连接 epoch 内完整覆盖；Markout 使用 28 天、按 BUY/SELL 和候选价格校正的真实 Fill 样本。Research 订单只负责 Shadow 冷启动，不能满足生产 Admission。v4 及更早证据只保留审计。

`maker-condition-v5` 在上述 condition/event 风险与证据闭环上新增队列感知控制：策略输出允许继续工作的 `QuoteIntent`，订单控制器统一决定 KEEP/FREEZE/CANCEL/REPLACE，短暂断流冻结而非立即毁掉队列，市场 incumbent 不因排序抖动被清空；只有完整证据证明替换价值下界为正或硬安全失效才允许撤换。产生副作用的 Intent、Decision 和 Venue Command 进入 schema 12 事务 Outbox，重启必须先对账未知结果。v5 是独立证据代际，详见 [队列感知控制与投产验收](docs/MAKER_V5_QUEUE_AWARE_CONTROL.md)。

Live arm 只是一把短时操作钥匙，不会绕过准入门。首次 Live 之前还必须启动 `maker-user-stream`，并显式设置 `POLYMARKET_CORE_MAKER_LIVE_READY=1`：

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

## Repository layout

```text
src/trading_core/   做市交易内核（策略、账本、执行、审计、API）
src/tests/          测试套件（334 tests, 1 skip）
dashboard/          前端静态资源（index.html / app.js / style.css）
scripts/            运维入口（run_trading_core.sh / trading_core.py）
ops/systemd/        systemd 服务模板
docs/               架构、验收和运行说明
archives/           历史归档（scheme_d 等，只读参考）
```

Secrets、运行账本、SQLite、账户快照、钱包凭据和主机地址均不得提交。参见 `SECURITY.md`。
