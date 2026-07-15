# Maker 生产门与盈利证据规范

## 当前生产阶段

`shadow` 是正式生产阶段，不是演示模式。它消费真实 Gamma 市场目录、CLOB WebSocket 盘口和公开成交，但不会向交易所提交订单。

Shadow Fill 采用 `trade-through-queue-v1`：同价成交先消耗下单时看到的队列前置量；市场成交价格严格穿过报价时，按价格优先规则成交剩余挂单。该模型有意不假设“挂单就成交”。

零库存报价采用 `inventory-aware-visible-touch-v1`：BUY 加入真实 `best_bid`，而不是把 ask 成交价误当作买一或挂在买一下一档。这样 Shadow 只利用真实同价/穿价 SELL 流量并完整扣除可见队列前置量；不会用“假设自己的不可见订单能吸引新流量”伪造成交。获得库存后，A-S 库存偏移可以降低继续买入意愿，SELL 只使用已确认库存并加入 `best_ask`。不得以 Shadow 订单对市场不可见为由绕过 Admission 直接 tiny-live。

`maker-feed-v3` 是可读的基础标签；系统会把 `require_ws`、盘口状态投影、Fill 模型、markout 历史、队列假设、报价参数、风险上限和市场筛选阈值生成稳定的 `evidence_profile` 指纹。Maker 订单、Fill、库存、指标和 Admission 必须使用完全相同的派生 `evidence_version`。关键参数变化会撤销旧配置订单并开启独立证据窗口，不能靠保持同一个人工版本名混用结果。当前指纹可从 `maker-state.json` 和 Admission 报告审计。

## 数据闭环

1. `active-markets.json` 保留 condition、YES/NO 配对、流动性、结算时间、费用和奖励字段。
2. `maker_order` 保存每一张报价；`maker_order_event` 保存完整状态迁移。
3. `maker_fill` 是不可更新、不可删除的成交事实。
4. `maker_inventory` 从 Fill 投影签名库存、成本、费用、返利和已实现 PnL。
5. `maker_metric_snapshot` 保存资金占用、库存估值和净 PnL 曲线。
6. Live 只接受认证 User WebSocket 的 `CONFIRMED` 成交。
7. `market_registry` 永久保存 market/token 身份；`active-markets.json` 只负责当前可交易视图。
8. `MARKET_RESOLVED` 经 `market_resolution` 投影为逐 token payout vector；活跃库存使用健康 mid，已结算库存使用已确认 payout，未知状态禁止猜零。
9. `maker_settlement` 是不可更新、不可删除的终态经济事实。Shadow 在结算确认后幂等落账；Live 只做终态估值，必须等待赎回/账户真值确认后才增加可用现金。
10. 终局解析同时接受显式 payout vector、winner token 和 Polymarket 的等额文本格式（如 `Yes: 0.5, No: 0.5`）。解析器升级不得改写历史投影；旧 REJECTED 保留，版本化修正以新的不可变记录追加，已有 terminal payout 后不再被旧拒绝阻断。
11. Shadow 成交应用必须按 `(order_id, source_event_id)` 幂等；队列扣减、零 Fill 应用、Fill 和库存更新必须处于同一事务。任何 `trade-through-queue-v1` 历史 Fill 都属于失效证据，不得满足 Admission。
12. 终局事实不得只依赖一次性 WS 消息。非零 Maker 库存缺少 payout 时，独立 REST 补偿只接受官方闭市、停止接单、关闭 order book 且 payout/winner 完全一致的终态；模糊状态禁止猜测，Live 禁止自动赎回。

## 报价盈利门

综合经济分只用于排序与 Shadow 研究。每个报价同时记录基于同方向成交到达率、可见队列、60 秒 Maker markout、样本标准误和退出半价差计算的净 EV 与单侧下界。

- Shadow 可在完整前向证据下进行有限研究，不把研究成交当作盈利保证。
- Live 新增 BUY 除全部全局生产门外，还要求至少 30 个可用 markout 样本且单侧净 EV 下界 `> 0`。
- 库存减少型 SELL 不因 BUY 的 EV 门而被阻止。
- 未经真实到账证明的流动性奖励不得被当成确定收益。

候选池采用有界探索：默认 75% 使用奖励、24h 成交量和流动性稳定优选，25% 每六小时轮换；库存和活跃订单市场永远受保护。探索只改变研究覆盖，不放宽 Live 门。

## Live 必须同时满足

- `POLYMARKET_CORE_MODE=live`
- `POLYMARKET_CORE_LIVE_ENABLED=1`
- `POLYMARKET_CORE_MAKER_LIVE_READY=1`
- 最近 24 小时内存在 `maker-as-v3 / maker-feed-v3:<evidence_profile 指纹>` 的完全匹配型 Shadow Admission
- 运行时 SQLite 含 WAL-reset 并发缺陷修复（3.51.3+，或官方修复回移 3.50.7 / 3.44.6）
- Shadow 至少达到配置的天数与 Fill 数
- 净 mark-to-market PnL 大于零
- 日 PnL 单侧 95% 置信下界大于零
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

测试通过、服务在线、成功挂单都不是盈利证据。只有经过足够市场状态的前向 Fill 样本，在库存按真实中间价计价、费用与返利入账后，净收益和置信下界仍为正，才允许称为存在可投产 edge。Live 仍从极小额度 canary 开始，不能将历史或 Shadow 收益解释为未来保证。
