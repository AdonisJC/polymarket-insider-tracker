# 架构审查

审查对象：Mac 上的 `polymarket-smart-money` 项目  
本地打包日期：`2026-04-07`

## 总体结构

项目可以分成 6 层：

1. `src/fetcher.py`
   职责：从 Goldsky PNL、Polymarket Data API、Gamma API 拉取地址与市场数据。
2. `src/scorer.py`
   职责：对地址做质量分和置信度分，形成候选池排序。
3. `src/tracker.py`
   职责：构建核心观察名单，并汇总最近 48 小时动作。
4. `src/trend_analyzer.py`
   职责：把最近动作聚合成趋势信号，分层为：
   - `multi_address_resonance`
   - `single_address_conviction`
   - `noise_probe`
5. `src/rule_review_analyzer.py`
   职责：作为第二层决策器，给出 `enter_now / observe / skip`，并生成入场上限、仓位倍率、止损止盈。
6. `src/trade_executor.py`
   职责：连接 Polymarket CLOB，检查余额、解析市场、执行买入/卖出，并维护 `trade-state.json`。

## 调度层

- `scripts/run_scheduled_job.sh`
  统一的定时任务入口，负责运行对应模式并抽取摘要。
- `ops/launchd/*.plist`
  Mac 上的 `launchd` 任务定义。
  当前项目里有 5 个：
  - `candidate-refresh`
  - `tracking-refresh`
  - `rule-review`
  - `trend-analysis`
  - `health-check`

## 配置层

- `config/discord_template.json`
  Discord 推送模板。
- `requirements.txt`
  Python 依赖。
- `README.md`
  简要说明。
- `PROJECT_GUIDE.md`
  当前真实实现说明。

## 数据层

运行时数据全部在 `data/` 下生成，主要包括：

- `candidate-pool-*.json`
- `core-watchlist-*.json`
- `recent-actions-*.json`
- `trend-report-*.md`
- `rule-review-*.md`
- `trade-state.json`
- `logs/run-*.log`
- `history/run-*/`

这些文件大多属于运行产物，不应该直接当成部署包主体。

## 本次打包判断

适合迁移部署的核心文件：

- `src/`
- `scripts/`
- `config/`
- `ops/`
- `README.md`
- `PROJECT_GUIDE.md`
- `requirements.txt`

不建议随部署包一起迁移的大体积运行产物：

- `venv/`
- `data/history/`
- `data/logs/`
- 大量历史 `trend-report-*`
- 大量历史 `rule-review-*`

## 当前项目状态判断

从架构角度看，这个项目已经形成闭环：

`地址发现 -> 候选评分 -> 核心名单 -> 最近动作 -> 趋势分层 -> 规则复核 -> 自动交易 -> 持仓巡检 -> 自动退出 -> Discord 推送`

但它仍然依赖外部环境才能真正实盘运行：

- Polygon RPC
- 钱包助记词 / 钱包地址
- USDC / MATIC 余额
- Polymarket 市场接口
- Discord 发送能力

## 迁移部署注意点

1. 新机器不要直接复制 `venv`，应重新建虚拟环境。
2. `data/` 目录可为空，但必须存在。
3. `launchd` 只适用于 Mac；如果目标机器不是 Mac，要把 `ops/launchd/*.plist` 改写成对应平台的定时方案。
4. 真正能不能成交，不只取决于代码，还取决于钱包余额和规则复核的入场限制。
