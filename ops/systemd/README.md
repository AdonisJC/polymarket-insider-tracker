# systemd Units

当前系统已从旧链（Scheme D / V16 / insider-analyzer）迁移到 Avellaneda-Stoikov 做市策略。旧链服务已停止并禁用。

## 当前架构

```text
常驻服务：
  polymarket-trading-core-clob.service      CLOB WebSocket 盘口流
  polymarket-smart-money-dashboard.service  Dashboard API server
  polymarket-trading-core-maker.service     做市 worker（Shadow 生产常驻）
  polymarket-trading-core-maker-user.service 认证成交流（仅 Live）

定时器：
  polymarket-trading-core-universe.timer        每 15 分钟：市场宇宙刷新
  <- polymarket-smart-money-onchain-indexer.timer  每 3 分钟：Polygon OrderFilled 索引
  -> polymarket-trading-core-onchain-cache.timer   每分钟：链上成交桥接
  -> polymarket-trading-core-account.timer          每 5 分钟：账户真值同步
  -> polymarket-trading-core-audit.timer             每 5 分钟：系统审计
  -> polymarket-trading-core-maker-admission.timer    每天：Maker 统计准入
  -> polymarket-trading-core-geoblock.timer          每 5 分钟：交易出口地域资格
  -> polymarket-trading-core-maintenance.timer       每 15 分钟：有界盘口投影维护
  -> polymarket-trading-core-resolution-reconcile.timer 每 2 分钟：官方闭市结果补偿与 Shadow 库存结算
  -> polymarket-trading-core-backup.timer            每天：一致性在线备份

基础设施定时器（保留）：
  polymarket-smart-money-account-truth.timer    每 5 分钟：账户真值发布
  polymarket-smart-money-log-cleanup.timer       每天：日志清理
  polymarket-smart-money-cache-maintenance.timer 每周：缓存维护
```

## 已停服务（旧链）

```text
polymarket-smart-money-reconciler.timer           已停止 + 禁用
polymarket-smart-money-live-position-sentinel.timer 已停止 + 禁用
polymarket-smart-money-global-trades-refresh.timer  已停止 + 禁用
```

旧链代码（scheme_d/）已归档到 `archives/scheme_d-archived-20260711/`。

## 安装

安装前必须确认：

- `POLYMARKET_CORE_MODE=shadow`
- `POLYMARKET_CORE_LIVE_ENABLED=0`
- `POLYMARKET_CORE_TOKEN_FILE` 指向真实 token ID 列表
- core DB 位于 shared data 或 release 外的持久路径
- 运行用户对 shared data 有读写权限

```bash
sudo cp ops/systemd/polymarket-trading-core-*.service /etc/systemd/system/
sudo cp ops/systemd/polymarket-trading-core-*.timer /etc/systemd/system/
sudo cp ops/systemd/polymarket-smart-money-dashboard.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now \
  polymarket-trading-core-clob.service \
  polymarket-smart-money-dashboard.service \
  polymarket-trading-core-universe.timer \
  polymarket-trading-core-onchain-cache.timer \
  polymarket-trading-core-account.timer \
  polymarket-trading-core-audit.timer \
  polymarket-trading-core-geoblock.timer \
  polymarket-trading-core-maker.service \
  polymarket-trading-core-maker-admission.timer \
  polymarket-trading-core-resolution-reconcile.timer \
  polymarket-trading-core-maintenance.timer \
  polymarket-trading-core-backup.timer
```

`polymarket-trading-core-maker-user.service` 不得在 Shadow 启用；它只在通过 Admission 后的 tiny-live 阶段与 Maker 一起启动。旧 `polymarket-trading-core-shadow.timer` 必须保持 disabled，它属于已退役的方向信号 worker。

## CLI 入口

```bash
scripts/run_trading_core.sh <mode>
```

可用模式：`init` / `audit` / `account-sync` / `onchain-cache-sync` / `collateral-sync` / `rebuild-history` / `clob-stream` / `shadow-once` / `refresh-universe` / `geoblock-check` / `import-external-positions` / `market-make-once` / `market-make` / `maker-admission` / `maker-reconcile-lifecycle` / `reconcile-market-resolutions` / `maker-user-stream` / `maintain-core` / `backup-core` / `arm-live` / `revoke-live` / `dashboard`

生产 Dashboard 必须通过 `POLYMARKET_DASHBOARD_HOST` 绑定主机的 Tailscale IPv4；默认 localhost，禁止 `0.0.0.0`。服务单元设置 `PYTHONDONTWRITEBYTECODE=1`，release 目录不得生成运行时 bytecode。

`audit` 返回退出码 2 表示证据门未满足；systemd 将 2 视为预期的"尚不可实盘"，不是服务崩溃。
