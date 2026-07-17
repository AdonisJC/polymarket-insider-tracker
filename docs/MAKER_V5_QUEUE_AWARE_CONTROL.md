# maker-condition-v5：队列感知订单控制与投产验收

## 1. 这次重构解决什么

v4 的报价与风险模型可以生成合理的目标价格，但 Worker 把每个控制周期的新目标当成必须精确相等的订单。目标价格或数量轻微漂移、市场排序变化或短暂数据断流，都会先撤旧单再挂新单。对价格—时间优先的 CLOB，这等价于反复放弃已经消耗的排队进度。

v5 把策略与执行拆成两个契约：

1. `ConditionPlanner` 继续决定 condition 级风险、ENTRY 与 EXIT；
2. `QuoteIntent` 给出允许继续工作的价格 Tick 区间、剩余数量区间、阶段、风险许可、证据身份和安全有效期；
3. `MakerOrderController` 统一决定 `KEEP / FREEZE / ADD / CANCEL / CANCEL_THEN_REPLACE / RECONCILE_UNKNOWN`；
4. 只有硬安全失效，或完整证据证明替换订单的价值下界高于保留订单的价值上界与切换成本之和时，才允许撤换；
5. Intent、产生副作用的 Decision 和 Venue Command 使用不可变记录与事务 Outbox；进程重启先处理未决命令，禁止在结果不明时重复加仓。

### 单一价格权威

`ConditionPlan` 只提供连续策略目标，不能直接成为交易所参数。系统在创建
`QuoteIntent` 时完成一次定向 Tick 规范化；此后 fresh-order price、size、
queue estimate、risk notional、`maker_order`、execution outbox 和 venue request
必须全部从同一个 Intent revision 派生。`_submit` 不接受独立的裸价格或裸数量，
并在任何落库或 venue 副作用之前校验 market/token 身份、价格区间、合法 Tick、
数量区间与当前盘口 Tick。一旦任一校验失败，必须 fail closed。

生命周期不仅检查数值是否位于区间内，还检查价格是否落在该 Intent 的离散 Tick
集合上。这样可以从结构上阻止“控制器授权已对齐价格、执行层却提交原始浮点价格”
导致的周期性撤挂和队列重置。

Intent 显式区分 fresh-order `placement_price` 与 incumbent hard safe envelope。
placement 的轻微漂移属于软优化，不会自动撤销仍合法、仍 post-only 的旧单；旧单只有
越过当前 post-only 上/下界、Tick 失效、风险门失败或 continuation UCB 已证实为负时
才立即撤销。替换仍须满足扣除队列损失后的增量 LCB 并完成连续确认。

## 2. 不变量

- 现有 `maker_order / maker_fill / maker_inventory_versioned / maker_metric_snapshot` 仍是唯一订单、成交、库存和 PnL 账本；v5 不建立第二套财务账。
- Shadow 同价成交必须先真实消耗 `queue_ahead`；只有严格穿价才绕过队列。撤单后的新单从当前完整队列重新开始，绝不继承旧队列。
- Shadow 的 `SUSPECT` 数据状态只冻结非必要变更；Live 没有冗余可信价格源时，公开行情不健康立即视为 `UNRECOVERABLE` 并精确撤单。
- 策略或证据代际改变、市场终局、风险突破、紧急停止及无法恢复的数据状态始终优先于队列价值。
- ENTRY 与 EXIT 永久分离。EXIT/风险缩减可以接受负短期 EV；它们不能被 ENTRY 盈利阈值阻断。
- `RESEARCH_ENTRY` 只允许 Shadow 冷启动，并继续受 condition、portfolio、总资本和阶段硬限约束；Live 永远不能用研究授权开仓。
- v4 及更早的 Fill、PnL、Markout 和 Admission 只保留审计，不得满足 v5 准入。
- 订单和执行命令必须同时匹配 `mode / strategy_version / evidence_version`；任何 Worker 都无权恢复、撤销或改写其他执行分区。
- 当前连接 epoch 不足 12 个完整一分钟块时，流量证据不完整；公开成交统一以 shares 计量，少量 strictly-through 事件不能用 MLE 点估计伪装成保守强度。
- Research Markout 使用最近 28 天真实 Fill；冻结后生成包含精确样本 ID、绝对训练区间、来源 Shadow 代际、内容 SHA-256 和模型 schema 的不可变 artifact，正式期不再按当前时间滚动裁剪。模型按 BUY/SELL、成交价格 decile、市场阶段、类别、spread、queue 和 depth 预注册分层并按支持数逐级收缩。跨 token 只迁移方向归一化的相对 Markout，绝不把历史绝对成交价与当前报价相减制造均值回归；它与 30 分钟公开流量窗分离。
- Research cohort 不能满足 production Admission。模型冻结后必须开启没有 Research 的新 evidence generation；新代际通过精确 `evidence_version` 只读冻结研究模型，不能重新从自己的空样本开始研究。
- Research lease 到期只会持久化抑制基线，不会因等待或重启自动重入。只有方向变化、价格至少跨 2 Tick、队列减半或保守流速翻倍才允许新的研究单。
- Live 撤单只能用真实 `exchange_order_id` 并由明确撤单回执或认证 open-orders 中确认缺席；本地 client id 不能冒充交易所身份。旧 Live 代际由启动接管器账户级逐单处置，任何不确定结果继续 fail-closed。
- Live arm 通过与 prepared order 绑定的 reservation 原子预留：未 dispatch 可释放，UNKNOWN 继续占用并阻断，ACK 后终态不可逆。

## 3. 订单价值

订单持续价值由可观测输入计算：排队区间、同价可成交量块、严格穿价强度、实际 Fill Markout、退出成本、库存边际风险和资金占用成本。替换判据固定为：

```text
LCB(V_replace - V_keep - C_switch)
= replacement LCB - keep UCB - switch cost
> 0
```

证据不足时进入不作为区间，不得靠点估计触发软撤换。深队列不能掩盖负 Markout 的潜在满成交损失；未知 Venue 结果必须先对账。

## 4. 市场分配

市场排名不再让 incumbent 绝对优先。持仓市场优先；普通市场按经济分排序，incumbent 只获得等于一 Tick 切换损失的有界滞回奖励。更好的 challenger 超过该切换成本后可以替代旧市场，低流量旧队列不会成为永久吸收态。

## 5. 持久化控制面

Schema 12 新增控制账：

- `maker_quote_intent`：不可变授权修订；
- `maker_order_decision`：不可变生命周期决策；
- `maker_execution_command`：`PENDING → DISPATCHING → ACKED/UNKNOWN/FAILED` 的事务 Outbox。

Schema 13 新增 `maker_live_arm_reservation`，把 Live 额度与 prepared order 绑定。Schema 14 新增不可变 `maker_markout_model_artifact`，固定正式 Shadow 与 tiny-live 共用的 Shadow 研究样本清单和内容哈希。

`KEEP/FREEZE` 不产生 Venue Command，只在 action/reason 变化时记录一次不可变决策。Worker 启动时只枚举自己的执行分区：未开始调度的命令安全退役并释放 reservation；结果未知的 SUBMIT 不做宽泛 `cancel_all`，而是保持 UNKNOWN 和 blocked，等待按 client order id 精确对账。

## 6. 回放与验收

`maker_lifecycle_replay.py` 能在同一组目标、健康事件和公开成交上对照 v4 精确目标策略与 v5 持久 Intent。回放仍使用生产 Shadow 的保守成交原则。

代码上线前必须通过：

1. 全量自动测试和 Python 编译；
2. SQLite migration 重复执行与 `quick_check`；
3. 回放证明小幅目标漂移不会重置队列，硬安全仍立即撤单；
4. Shadow 部署后 `maker_execution_command` 未决数稳定为 0；
5. Live 开关保持关闭。

## 7. v5 Live 准入

v5 从零累计至少 28 天连续完整证据、500 个有效 Fill 和 50 个已关闭独立 event，同时满足：

- gap/markout censor 比例不过线；
- 净 MTM PnL 为正；
- 日收益单侧 95% 下界为正；
- event block-bootstrap 单侧 95% 下界为正；
- 删除最佳 event 后累计收益仍为正；
- 最大回撤、condition/portfolio 风险和对账差异均不过线；
- 未决执行命令为 0；
- 另行人工授权 tiny-live canary。

通过上述条件只说明具备受控小额实盘验证资格，不等于未来收益承诺。

## 8. 研究到正式证据的单向切换

研究阶段固定使用：

```text
POLYMARKET_CORE_MAKER_EVIDENCE_GENERATION=research-1
POLYMARKET_CORE_MAKER_RESEARCH_ENABLED=1
POLYMARKET_CORE_MAKER_MARKOUT_MODEL_SOURCE_VERSION=
POLYMARKET_CORE_MAKER_MARKOUT_MODEL_ARTIFACT_ID=
```

达到预先声明的模型样本条件后，先停止 Maker，等待最后一个 300 秒 Markout 投影窗口结束，再冻结 artifact：

```bash
scripts/run_trading_core.sh freeze-maker-markout-model
```

记录命令输出的研究期完整 `data_quality_version` 与 `artifact_id`，再启动全新的正式 Shadow 代际：

```text
POLYMARKET_CORE_MAKER_EVIDENCE_GENERATION=production-1
POLYMARKET_CORE_MAKER_RESEARCH_ENABLED=0
POLYMARKET_CORE_MAKER_MARKOUT_MODEL_SOURCE_VERSION=maker-feed-v5:<研究期完整指纹>
POLYMARKET_CORE_MAKER_MARKOUT_MODEL_ARTIFACT_ID=maker_markout_model_artifact_<固定ID>
```

配置校验禁止“关闭 Research 但未同时固定模型源和 artifact”。正式代际的订单、Fill、PnL、回撤与 Admission 从零独立累计；模型查询只读 artifact 中的精确 Shadow Markout ID，tiny-live 也读取同一 Shadow artifact，不按 Live mode 错查。模型源、artifact ID 和可迁移分层 schema 都进入证据指纹，运行中不得漂移。新 token 只能映射到样本数达标的同方向/价格 decile 冻结分层；没有支持时安全 abstain，不能悄悄恢复 Research 污染试验。正式期 Fill 只用于评估和漂移监控，不回写冻结决策模型；再训练必须开启新的 research → artifact → production 代际。
