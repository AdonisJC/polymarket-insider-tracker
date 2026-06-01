# Polymarket Insider Money Tracker

> Event-driven Polymarket insider-flow tracker with V16 signal filtering, market evidence allocation, execution lifecycle control, and dry-run/live account dashboards.

[中文](#中文) · [English](#english) · [日本語](#日本語)

---

## Dry-run Scorecard

This project was built around one practical question: can suspicious, time-sensitive Polymarket flow be converted into a repeatable trading workflow?

A historical dry-run account snapshot recorded:

| Metric | Result |
|---|---:|
| Initial capital | `$10,000` |
| Ending cash / equity | `$28,063` |
| Total profit | `+$18,063` |
| Total return | `+180.63%` |
| Win rate | `46.2%` |
| Open positions at snapshot | `0` |

This is **dry-run performance**, not live-trading proof. It is still worth showing because it demonstrates the system's complete loop: signal discovery, filtering, sizing, entry, lifecycle management, exit, ledger accounting, and dashboard reporting.

---

## 中文

**Polymarket Insider Money Tracker** 是一个用于追踪 Polymarket 异常资金流和疑似内幕钱行为的自动化系统。

它不是简单的钱包监控脚本，而是一套完整的事件驱动交易研究系统：从链上成交与市场数据中发现异常资金，经过 V16 质量过滤、市场证据分配、执行前校验、仓位生命周期管理，再把模拟盘或实盘结果写入账本和 UI。

核心能力：

- 追踪事件前短窗口进场、单向集中押注、新钱包/低历史钱包、异常仓位、多地址协同等内幕钱结构。
- 使用 V16 score / tier / edge 机制判断是否值得入场。
- 使用 Market Evidence Allocator 根据市场历史表现动态调整仓位表达。
- 支持 dry-run 模拟盘和 live 实盘两套运行模式。
- 提供持仓、历史平仓、账户权益、PnL、系统状态和交易设置 UI。
- 内置执行控制层，处理可交易性检查、经济最小单、幂等执行、状态恢复和账户事实同步。
- 支持 systemd 定时任务、缓存维护、日志清理和账户 truth 快照。

模拟盘曾跑出一段非常漂亮的曲线：`$10,000 → $28,063`，总收益 `+180.63%`，已实现 PnL `+$18,063`。这不是用来承诺收益，而是说明系统的闭环能力确实跑通过，并且能在特定市场阶段捕捉到高弹性的资金流机会。

---

## English

**Polymarket Insider Money Tracker** is an automated research and execution system for detecting suspicious Polymarket flow and possible insider-style positioning.

It is not just a wallet watcher. It is a full event-driven trading pipeline: ingest market and on-chain activity, score suspicious flow, filter it through V16 quality gates, allocate capital by market evidence, execute through a controlled intent pipeline, manage the full position lifecycle, and publish account/ledger state to a dashboard.

Key capabilities:

- Detects short-window pre-event entries, one-sided concentration, new/low-history wallets, unusually large sizing, shared funding/exit patterns, and multi-wallet coordination.
- Uses V16 score / tier / edge logic to decide whether a signal is tradable.
- Uses a Market Evidence Allocator to scale exposure based on observed market-category performance.
- Supports both dry-run simulation and live trading modes.
- Provides dashboard views for positions, closed trades, account equity, PnL, system health, and trading settings.
- Includes an execution control plane for actionability checks, economic order gates, idempotent intent execution, recovery, and account truth projection.
- Ships with systemd timers, cache maintenance, log cleanup, and account-truth publishing.

One dry-run snapshot reached `$28,063` from a `$10,000` starting balance: `+180.63%` total return and `+$18,063` realized PnL. This is not a live-profit guarantee; it is evidence that the research loop, simulation ledger, and execution workflow can operate end to end.

---

## 日本語

**Polymarket Insider Money Tracker** は、Polymarket 上の不自然な資金フローやインサイダー的なポジション形成を検出するための、自動化されたリサーチ・実行システムです。

単なるウォレット監視ツールではありません。マーケットデータとオンチェーン取引を取り込み、疑わしいフローをスコアリングし、V16 の品質フィルターで選別し、マーケット証拠に基づいてポジションサイズを調整し、意図キューを通じて実行し、ポジションのライフサイクルを管理し、結果を台帳とダッシュボードに反映します。

主な機能：

- イベント直前の短時間エントリー、一方向への集中、低履歴ウォレット、大きすぎるポジション、資金源/出金先の共有、複数ウォレットの協調行動を検出。
- V16 の score / tier / edge ロジックでエントリー可否を判断。
- Market Evidence Allocator により、市場カテゴリごとの実績に応じてポジションサイズを調整。
- dry-run シミュレーションと live 実行の両モードをサポート。
- ポジション、決済履歴、口座資産、PnL、システム状態、取引設定を UI で確認可能。
- 取引可能性チェック、最小経済注文、冪等実行、状態復旧、アカウント truth 投影を含む実行制御レイヤーを搭載。

dry-run のあるスナップショットでは、初期資金 `$10,000` から `$28,063` まで増加し、総収益率は `+180.63%`、実現 PnL は `+$18,063` でした。これはライブ取引の利益保証ではありませんが、シグナル検出から台帳・UI までの完全なループが機能することを示しています。

---

## Project Layout

Use a generic deployment root such as:

```bash
<project-root>
# example: /srv/polymarket-insider-tracker
```

Important paths:

```text
src/                 Core runtime, dashboard, executor, lifecycle, account truth
scheme_d/src/        Event-driven scanner/scorer/decision/intent execution chain
dashboard/           Web UI assets
ops/systemd/         Linux service and timer templates
scripts/             Runtime helpers
docs/                Architecture and workflow notes
env.example          Safe environment template without secrets
```

Do not commit runtime data, ledgers, SQLite caches, wallet credentials, API keys, RPC keys, or machine-specific IP addresses.

---

## Quick Start

```bash
cd <project-root>
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp env.example .env
```

Run the dashboard locally:

```bash
POLYMARKET_DASHBOARD_HOST=127.0.0.1 POLYMARKET_DASHBOARD_PORT=8787 \
python src/dashboard_server.py --host 127.0.0.1 --port 8787
```

Run basic health checks:

```bash
python src/main.py --mode health-check
python -m compileall -q src scheme_d/src
```

For live trading, configure secrets only in your private runtime environment file. Start with `POLYMARKET_DRY_RUN=1`, validate the full loop, then enable live mode only after wallet, CLOB, RPC, and order execution checks pass.

---

## Safety

This repository is published without private runtime data. See [SECURITY.md](SECURITY.md).

Live trading is risky. Dry-run performance can overstate real-world results because live execution has slippage, fill uncertainty, latency, market closure risk, and account synchronization edge cases.
