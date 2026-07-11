# Polymarket Insider Money Tracker

一套以“证据准入”为核心的 Polymarket 资金追踪、研究与交易系统。

系统不会把“大额”“可疑钱包”或漂亮回测直接转换成订单。它只在完整数据、点时特征、样本外概率增益、净成本 edge、组合风险、真实盘口和账户对账全部通过时生成交易意图；任何证据不足都会返回 `ABSTAIN`。

> 当前默认且生产要求的模式是 `shadow`。在完成不少于 12 周、300 个独立根仓位的前瞻验证前，不允许自动实盘。

## 新交易内核

```text
官方 API / CLOB WebSocket / Polygon
  -> CanonicalEvent（不可变事实）
  -> 点时 FeatureSnapshot
  -> 市场价格锚定概率模型
  -> 净成本 Edge / ABSTAIN
  -> 唯一 PortfolioRiskService
  -> immutable TradeIntent
  -> 盘口 VWAP / FOK 执行
  -> confirmed Fill
  -> 根仓位生命周期
  -> 双重账本 / Account Truth / Reconciliation
  -> Forward Evaluation / Admission
```

核心实现位于 `src/trading_core/`。旧 V16 / Scheme D 暂时保留为迁移证据和只读对照，不再被视为可信 Alpha 或新实盘入口。

## 核心安全边界

- 原始事件、账本、模型工件、评估记录和准入报告不可覆盖。
- `event_time / available_at / ingested_at / decision_at` 四个时间严格防止未来数据泄漏。
- `dry_run / shadow / live` 永久隔离，不允许样本不足时跨模式回退。
- PnL 只能由真实 Fill、费用、现金流和 redeem 派生。
- 右删失、未知成交和外部仓位不能记成零收益。
- Live 必须同时满足：`mode=live`、静态开关、当前模型的 shadow admission、完整新鲜数据水位、最新账户真值、无未解释仓位/资金差异、短时数据库 arm。
- `ACK_UNKNOWN` 不盲重试；必须先对账。

## 快速开始

```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
cp env.example .env

python scripts/trading_core.py init
python -m unittest discover -s src/tests -v
python scripts/trading_core.py audit
```

同步官方账户事实：

```bash
python scripts/trading_core.py sync-account --address 0xYOUR_PROFILE_ADDRESS
python scripts/trading_core.py sync-onchain-cache
python scripts/trading_core.py sync-collateral \
  --address 0xYOUR_PROFILE_ADDRESS \
  --start-block CONFIRMED_START_BLOCK
python scripts/trading_core.py rebuild-history
```

订阅官方公共 CLOB 市场频道：

```bash
python scripts/trading_core.py stream-clob --token-file data/runtime/active-token-ids.txt
```

钱包事实与盘口事实是两条独立证据链：Polygon 确认块缓存桥只接管
15 分钟热窗口中不少于 100 USDC 的成交，并保留 maker/taker 身份；CLOB
WebSocket 只负责连续盘口、成交时点和跟单成本。300 万条冷历史留在原始缓存中，
供离线研究按需读取，不复制进交易核心。

详细设计、迁移顺序和准入标准见：

- `docs/系统重构设计与验收规范.md`
- `docs/Trading-Core运行手册.md`

## 实盘边界

系统无法保证盈利，也不会声称任何 dry-run 或历史回测证明未来收益。项目目标是证明并维护“扣除费用、滑点、延迟和逆向选择以后仍为正”的样本外期望；如果证据消失，正确行为就是不交易。

Live arm 只是一把短时操作钥匙，不会绕过准入门。命令要求明确确认短语、金额上限和到期时间；不应在 shadow 阶段执行。

## Repository layout

```text
src/trading_core/   新的证据准入交易内核
src/tests/          新内核测试与旧链历史测试
src/                旧运行链，迁移期只读参考
scheme_d/           旧 Scheme D/V16，禁止恢复自动实盘
scripts/            运维入口
ops/systemd/        Ubuntu 服务模板
docs/               架构、验收和运行说明
```

Secrets、运行账本、SQLite、账户快照、钱包凭据和主机地址均不得提交。参见 `SECURITY.md`。
