# Maker 生产门与盈利证据规范

## 当前生产阶段

`shadow` 是正式生产阶段，不是演示模式。它消费真实 Gamma 市场目录、CLOB WebSocket 盘口和公开成交，但不会向交易所提交订单。

Shadow Fill 采用 `trade-through-queue-v2-atomic-application`：同价成交先消耗下单时看到的队列前置量；市场成交价格严格穿过报价时，按价格优先规则成交剩余挂单。队列扣减、Fill 和库存投影处于同一事务，并按 `(order_id, source_event_id)` 幂等。该模型有意不假设“挂单就成交”。

零库存报价采用 `inventory-aware-visible-touch-v1`：BUY 加入真实 `best_bid`，而不是把 ask 成交价误当作买一或挂在买一下一档。这样 Shadow 只利用真实同价/穿价 SELL 流量并完整扣除可见队列前置量；不会用“假设自己的不可见订单能吸引新流量”伪造成交。获得库存后，A-S 库存偏移可以降低继续买入意愿，SELL 只使用已确认库存并加入 `best_ask`。不得以 Shadow 订单对市场不可见为由绕过 Admission 直接 tiny-live。

现行策略与数据代际是 `maker-condition-v5 / maker-feed-v5:<evidence_profile 指纹>`。系统把结构化市场阶段、condition 联合规划、队列感知 Intent、订单价值、生命周期控制、真实 Fill markout、可执行 bid 估值、风险上限、市场筛选阈值、证据 generation、Research 开关和冻结模型源全部纳入指纹。Maker 订单、Fill、库存、指标和 Admission 必须完全匹配；v4 及更早结果保留为历史审计，但从零开始的新 v5 准入不能继承它们。

## 数据闭环

1. `active-markets.json` 保留 condition、event、YES/NO 配对、`gameStartTime`、`endDate`、官方接单/闭市状态、分类、标签、流动性、费用和奖励字段。
2. `maker_order` 保存每一张报价；`maker_order_event` 保存完整状态迁移。
3. `maker_fill` 是不可更新、不可删除的成交事实。
4. `maker_inventory` 从 Fill 投影签名库存、成本、费用、返利和已实现 PnL。
5. `maker_metric_snapshot` 使用可执行 bid 或已确认 payout 保存资金占用、库存估值和净 PnL 曲线；缺价只隔离相关 condition，不污染其他健康市场，也不伪造全局 PnL 快照。
6. Live 只接受认证 User WebSocket 的 `CONFIRMED` 成交。
7. `market_registry` 永久保存 market/token 身份；`active-markets.json` 只负责当前可交易视图。
8. `MARKET_RESOLVED` 经 `market_resolution` 投影为逐 token payout vector；活跃库存使用健康 mid，已结算库存使用已确认 payout，未知状态禁止猜零。
9. `maker_settlement` 是不可更新、不可删除的终态经济事实。Shadow 在结算确认后幂等落账；Live 只做终态估值，必须等待赎回/账户真值确认后才增加可用现金。
10. 终局解析同时接受显式 payout vector、winner token 和 Polymarket 的等额文本格式（如 `Yes: 0.5, No: 0.5`）。解析器升级不得改写历史投影；旧 REJECTED 保留，版本化修正以新的不可变记录追加，已有 terminal payout 后不再被旧拒绝阻断。
11. Shadow 成交应用必须按 `(order_id, source_event_id)` 幂等；队列扣减、零 Fill 应用、Fill 和库存更新必须处于同一事务。任何 `trade-through-queue-v1` 历史 Fill 都属于失效证据，不得满足 Admission。
12. 终局事实不得只依赖一次性 WS 消息。非零 Maker 库存缺少 payout 时，独立 REST 补偿只接受官方闭市、停止接单、关闭 order book 且 payout/winner 完全一致的终态；模糊状态禁止猜测，Live 禁止自动赎回。
13. `maker_fill_markout` 只从本策略真实 Fill 价格投影 `1/10/60/300s` side-normalized markout；公开市场成交不能冒充本系统的成交质量。缺少健康 mid 的 horizon 必须显式 censor。
14. `maker_reward_receipt` 只允许追加真实 Live 到账奖励；目录中的 reward pool 只用于候选排序，不能直接计入 PnL。

## 市场阶段与 condition 风险

市场目录只记录事实，交易阶段统一由 `maker-market-phase-v1` 决定：优先使用 `gameStartTime`，缺失时才使用 `endDate`。默认在安全截止前 24 小时进入 `REDUCE_ONLY`，前 1 小时及开赛后进入 `EXIT_ONLY`；没有结构化截止时间时 fail-closed。没有专用健康 fair-value 的赛中体育盘禁止新增方向风险。

报价不再把 YES/NO 当作两个互不相关 Token。`maker-condition-planner-v1` 对整个 condition 联合产生订单意图，并枚举“零条、一条、两条 BUY 成交”的所有子场景，取二元终局 payout 下的最大损失：

- 单 condition 默认终局最坏损失不超过 `10 USDC`；全组合不超过 `40 USDC`。
- 新 evidence 代际没有真实 Fill markout 时，Shadow 允许仅缺 `1/10/60s` markout、其余执行证据完整的有界 bootstrap，且单 condition 最坏损失降为 `5 USDC`。达到真实 Fill 样本门后自动退出 bootstrap；Live 永远不允许走该路径。
- 完整套只有两边相同份额且合计 bid 留出至少配置 edge 时才成立；单腿先成交的风险也必须过门。
- `REDUCE_ONLY` 只允许覆盖 SELL 或成交后严格改善、且任一部分成交都不恶化终局最坏损失的互补 BUY。
- `EXIT_ONLY` 禁止新增 BUY，只保留有库存覆盖的退出单。

## 报价盈利门

综合经济分只用于排序与 Shadow 研究。每个报价同时记录基于同方向成交到达率、可见队列、60 秒 Maker markout、样本标准误和退出半价差计算的净 EV 与单侧下界。

- Shadow 可在完整前向证据下进行有限研究，不把研究成交当作盈利保证。
- Research 期与正式验证期是两个不可混合的 evidence generation。正式期关闭 Research，并按研究期完整 `evidence_version` 与不可变 artifact ID 只读冻结 Markout 模型；artifact 固定 Shadow 来源、绝对训练区间、精确样本 ID 和内容哈希，正式 Shadow/tiny-live 共用，正式订单、Fill、PnL 与回撤从零累计。
- Live 新增 BUY 除全部全局生产门外，还要求至少 30 个可用 markout 样本且单侧净 EV 下界 `> 0`。
- 库存减少型 SELL 不因 BUY 的 EV 门而被阻止。
- 未经真实到账证明的流动性奖励不得被当成确定收益。

候选池采用有界探索：默认 75% 使用奖励、24h 成交量和流动性稳定优选，25% 每六小时轮换；库存和活跃订单市场永远受保护。探索只改变研究覆盖，不放宽 Live 门。

## Live 必须同时满足

- `POLYMARKET_CORE_MODE=live`
- `POLYMARKET_CORE_LIVE_ENABLED=1`
- `POLYMARKET_CORE_MAKER_LIVE_READY=1`
- 最近 24 小时内存在 `maker-condition-v5 / maker-feed-v5:<evidence_profile 指纹>` 的完全匹配型 Shadow Admission
- 运行时 SQLite 含 WAL-reset 并发缺陷修复（3.51.3+，或官方修复回移 3.50.7 / 3.44.6）
- Shadow 至少达到配置的天数与 Fill 数
- 至少 50 个已经闭合的独立 event；正式事件检验固定使用预先声明的首批 50 个，不允许每来一个赢家就重复试到通过
- 净 mark-to-market PnL 大于零
- 日 PnL 单侧 95% 置信下界大于零
- event PnL circular-block bootstrap 单侧 95% 均值下界大于零
- 移除最大赢家后，正式 event 样本总 PnL 仍大于零
- 最大回撤不超过配置
- CLOB 市场流、认证用户流和全部必要数据水位新鲜完整
- 官方 geoblock 检查新鲜且允许从实际交易出口开新仓
- 最新账户真值不超过十分钟
- 无未解释对账差异、未知订单结果或隔离持仓
- 存在未过期、金额受限的数据库 Live arm
- 已确认自由现金覆盖 BUY；已确认 Maker 库存覆盖 SELL

任一条件失败，系统拒绝新订单。提交结果或撤单结果不确定时，订单进入 `ACK_UNKNOWN`，触发 kill switch，并阻止后续 Live。

## 投产顺序

```bash
# 1. 永远先部署 Shadow
export POLYMARKET_CORE_MODE=shadow
export POLYMARKET_CORE_LIVE_ENABLED=0
export POLYMARKET_CORE_MAKER_LIVE_READY=0
export POLYMARKET_CORE_MAKER_EVIDENCE_GENERATION=research-1
export POLYMARKET_CORE_MAKER_RESEARCH_ENABLED=1
scripts/run_trading_core.sh refresh-universe
scripts/run_trading_core.sh market-make-once
scripts/run_trading_core.sh maker-reconcile-lifecycle
sudo systemctl enable --now polymarket-trading-core-maker.service
sudo systemctl enable --now polymarket-trading-core-maker-admission.timer

# 2. 查看证据；退出码 2 表示尚未达到准入，不是程序故障
scripts/run_trading_core.sh maker-admission

# 3. 只有准入通过后，单独安排 tiny-live canary
#    Live 切换必须同时启用 maker-user-stream，随后短时 arm。
```

## “赚钱”的判定

测试通过、服务在线、成功挂单都不是盈利证据。只有经过足够市场状态的前向 Fill 和已闭合独立 event 样本，在库存按可执行 bid/确认 payout 计价、费用与真实到账返利入账后，日级和事件级下界仍为正，并且利润不依赖单一大赢家，才允许称为存在可验证的候选 edge。Live 仍从极小额度 canary 开始，任何系统都不能保证未来盈利。
