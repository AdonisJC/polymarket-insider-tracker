# systemd Units

Ubuntu 生产目标已经迁移到证据准入内核。旧 Scheme D/V16 units 在迁移期仅保留文件，不应与新 shadow 主链同时执行入场。

新主链：

```text
polymarket-trading-core-clob.service
  <- polymarket-trading-core-universe.timer
  <- polymarket-smart-money-onchain-indexer.timer
  -> polymarket-trading-core-onchain-cache.timer
  -> polymarket-trading-core-shadow.timer
  -> polymarket-trading-core-account.timer
  -> polymarket-trading-core-audit.timer
```

安装前必须确认：

- `POLYMARKET_CORE_MODE=shadow`
- `POLYMARKET_CORE_LIVE_ENABLED=0`
- `POLYMARKET_CORE_TOKEN_FILE` 指向真实 token ID 列表
- core DB 位于 shared data 或 release 外的持久路径
- 运行用户对 shared data 有读写权限

安装：

```bash
sudo cp ops/systemd/polymarket-trading-core-* /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now \
  polymarket-trading-core-clob.service \
  polymarket-trading-core-universe.timer \
  polymarket-trading-core-onchain-cache.timer \
  polymarket-trading-core-shadow.timer \
  polymarket-trading-core-account.timer \
  polymarket-trading-core-audit.timer
```

迁移切换时，应先停止旧入场 timers：

```bash
sudo systemctl disable --now \
  polymarket-smart-money-scanner.timer \
  polymarket-smart-money-scorer.timer \
  polymarket-smart-money-trade-decision-d.timer \
  polymarket-smart-money-trade-intent-executor.timer
```

不要停止账户真值、redeem/exit-only 或必要的数据采集，除非已经由新服务接管并完成对账。

`audit` 返回退出码 2 表示证据门未满足；systemd 将 2 视为预期的“尚不可实盘”，不是服务崩溃。
