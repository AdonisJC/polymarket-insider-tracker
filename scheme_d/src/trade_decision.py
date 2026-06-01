"""
trade_decision.py — 决策消费者

每 30 秒被 systemd timer 调用 (oneshot)。
从 decision_queue 读取通过评分的信号, 调用 lean_strategy.estimate_position
做仓位决策, 决策结果写入 trade_intent 表供下游执行。

设计原则:
  - 只做决策, 不做执行 (执行交给现有 trade_executor 链路)
  - 出场检测由现有 live-position-sentinel 处理, 不重复
  - 短命进程, 崩溃后任务留在队列, 下次继续
"""

import json
import os
import sys
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional

from data_cache import PolymarketDataCache
from dry_run_accounting import dry_run_account_truth
from market_allocator import MarketAllocator
from pdm_filter import compute_ppi_for_asset, PPI_MIN

PPI_BOOST_THRESHOLD = 0.9
PPI_CUT_THRESHOLD = 0.0


# =========================================================================
# trade_intent 表 (决策结果, 供 trade_executor 消费)
# =========================================================================
TRADE_INTENT_DDL = """
CREATE TABLE IF NOT EXISTS trade_intent (
    intent_id INTEGER PRIMARY KEY AUTOINCREMENT,
    decision_id INTEGER NOT NULL,
    asset_id TEXT NOT NULL,
    market_slug TEXT NOT NULL,
    outcome TEXT NOT NULL,
    direction TEXT NOT NULL,
    entry_price REAL NOT NULL,
    amount_usdc REAL NOT NULL,
    insider_score REAL NOT NULL,
    insider_tier TEXT NOT NULL,
    source_addresses TEXT,
    w_current REAL,
    edge REAL,
    kelly_f REAL,
    created_at INTEGER NOT NULL,
    executed_at INTEGER,
    executed_status TEXT,
    executed_tx TEXT,
    intent_key TEXT,
    source_pipeline TEXT NOT NULL DEFAULT 'scheme_d_ppi',
    source_signal_id INTEGER,
    source_decision_id INTEGER,
    strategy_version TEXT,
    ppi REAL,
    ppi_min REAL,
    ppi_fill_count INTEGER,
    ppi_hourly_count INTEGER,
    ppi_size_mult REAL,
    ppi_action TEXT,
    ppi_reason TEXT,
    base_amount_usdc REAL,
    market_key TEXT,
    market_score REAL,
    market_gamma REAL,
    market_allocation_usdc REAL,
    market_size_mult REAL,
    market_history_n INTEGER,
    market_roi REAL,
    market_allocator_reason TEXT,
    status TEXT NOT NULL DEFAULT 'READY',
    status_reason TEXT,
    last_error TEXT,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    next_attempt_at INTEGER NOT NULL DEFAULT 0,
    lease_owner TEXT,
    lease_until INTEGER,
    claimed_at INTEGER,
    claimed_by_pid INTEGER,
    submitted_at INTEGER,
    order_id TEXT,
    tx_hash TEXT,
    execution_mode TEXT,
    confirmed_at INTEGER,
    confirmed_share_size REAL,
    confirmation_status TEXT,
    payload_json TEXT,
    execution_result_json TEXT,
    updated_at INTEGER,
    executor_version TEXT,
    UNIQUE(decision_id)
);
CREATE INDEX IF NOT EXISTS idx_trade_intent_unexec
    ON trade_intent(executed_at, created_at);
"""

TRADE_INTENT_EXTRA_COLUMNS = {
    "intent_key": "TEXT",
    "source_pipeline": "TEXT NOT NULL DEFAULT 'scheme_d_ppi'",
    "source_signal_id": "INTEGER",
    "source_decision_id": "INTEGER",
    "strategy_version": "TEXT",
    "ppi": "REAL",
    "ppi_min": "REAL",
    "ppi_fill_count": "INTEGER",
    "ppi_hourly_count": "INTEGER",
    "ppi_size_mult": "REAL",
    "ppi_action": "TEXT",
    "ppi_reason": "TEXT",
    "base_amount_usdc": "REAL",
    "market_key": "TEXT",
    "market_score": "REAL",
    "market_gamma": "REAL",
    "market_allocation_usdc": "REAL",
    "market_size_mult": "REAL",
    "market_history_n": "INTEGER",
    "market_roi": "REAL",
    "market_allocator_reason": "TEXT",
    "status": "TEXT NOT NULL DEFAULT 'READY'",
    "status_reason": "TEXT",
    "last_error": "TEXT",
    "attempt_count": "INTEGER NOT NULL DEFAULT 0",
    "max_attempts": "INTEGER NOT NULL DEFAULT 3",
    "next_attempt_at": "INTEGER NOT NULL DEFAULT 0",
    "lease_owner": "TEXT",
    "lease_until": "INTEGER",
    "claimed_at": "INTEGER",
    "claimed_by_pid": "INTEGER",
    "submitted_at": "INTEGER",
    "order_id": "TEXT",
    "tx_hash": "TEXT",
    "execution_mode": "TEXT",
    "confirmed_at": "INTEGER",
    "confirmed_share_size": "REAL",
    "confirmation_status": "TEXT",
    "payload_json": "TEXT",
    "execution_result_json": "TEXT",
    "updated_at": "INTEGER",
    "executor_version": "TEXT",
}

DECISION_AUDIT_COLUMNS = {
    "v16_action": "TEXT",
    "v16_reason": "TEXT",
    "v16_base_amount_usdc": "REAL",
    "v16_final_amount_usdc": "REAL",
    "v16_w_current": "REAL",
    "v16_edge": "REAL",
    "v16_kelly_f": "REAL",
    "v16_ppi": "REAL",
    "v16_ppi_size_mult": "REAL",
    "v16_ppi_action": "TEXT",
    "v16_ppi_reason": "TEXT",
    "v16_market_key": "TEXT",
    "v16_market_score": "REAL",
    "v16_market_gamma": "REAL",
    "v16_market_allocation_usdc": "REAL",
    "v16_market_size_mult": "REAL",
    "v16_market_history_n": "INTEGER",
    "v16_market_roi": "REAL",
    "v16_market_allocator_reason": "TEXT",
    "v16_evaluated_at": "INTEGER",
}


def ensure_trade_intent(cache: PolymarketDataCache) -> None:
    try:
        with cache._lock, cache._connect() as conn:
            conn.executescript(TRADE_INTENT_DDL)
            existing = {row[1] for row in conn.execute("PRAGMA table_info(trade_intent)").fetchall()}
            for name, ddl in TRADE_INTENT_EXTRA_COLUMNS.items():
                if name not in existing:
                    conn.execute(f"ALTER TABLE trade_intent ADD COLUMN {name} {ddl}")
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS ux_trade_intent_key "
                "ON trade_intent(intent_key) WHERE intent_key IS NOT NULL"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_trade_intent_ready "
                "ON trade_intent(status, next_attempt_at, created_at)"
            )
    except Exception as exc:
        print(f"  trade_intent DDL failed: {exc}")


def ensure_decision_audit(cache: PolymarketDataCache) -> None:
    """Add decision-observability columns without changing decision behavior."""
    try:
        with cache._lock, cache._connect() as conn:
            existing = {row[1] for row in conn.execute("PRAGMA table_info(decision_queue)").fetchall()}
            for name, ddl in DECISION_AUDIT_COLUMNS.items():
                if name not in existing:
                    conn.execute(f"ALTER TABLE decision_queue ADD COLUMN {name} {ddl}")
    except Exception as exc:
        print(f"  decision audit DDL failed: {exc}")


# =========================================================================
# TradeDecision: 消费 decision_queue → 调 lean_strategy → 写 trade_intent
# =========================================================================
class TradeDecision:
    """消费 decision_queue, 调用 lean_strategy 做决策, 写入 trade_intent。"""

    # trade-state.json 字段映射 (基于主机实际 schema)
    TRADE_STATE_PATHS = [
        "/opt/openclaw/projects/polymarket-smart-money/shared/data/trade-state.json",
        "./data/trade-state.json",
    ]
    EQUITY_KEY = "last_live_equity_usdc"
    HIGH_WATERMARK_KEY = "live_equity_high_watermark_usdc"
    DAILY_TRADED_KEY = "daily_traded"

    def __init__(self, cache: PolymarketDataCache | None = None):
        self.cache = cache or PolymarketDataCache.default()
        self._strategy = None
        self._pool = None
        self._market_allocator = None

    @property
    def strategy(self):
        """延迟加载 lean_strategy 模块 (主机上文件名是 lean_strategy.py)。"""
        if self._strategy is None:
            import lean_strategy as ls
            self._strategy = ls
        return self._strategy

    @property
    def pool(self):
        if self._pool is None:
            self._pool = self.strategy.get_pool()
        return self._pool

    @property
    def market_allocator(self) -> MarketAllocator:
        if self._market_allocator is None:
            mode = "dry-run" if os.getenv("POLYMARKET_DRY_RUN", "0") == "1" else "live"
            self._market_allocator = MarketAllocator(self.TRADE_STATE_PATHS, mode)
        return self._market_allocator

    def run(self) -> Dict:
        """主入口。"""
        ensure_trade_intent(self.cache)
        ensure_decision_audit(self.cache)

        pending = self._get_pending_decisions()
        if not pending:
            return {
                "pending": 0,
                "executed": 0,
                "skipped": 0,
                "status": "no_pending",
            }

        intents_written = 0
        skipped = 0
        results = []

        for decision in pending:
            try:
                result = self._process_decision(decision)
                if result.get("action") == "intent_written":
                    intents_written += 1
                else:
                    skipped += 1
                results.append(result)
            except Exception as exc:
                print(f"  Decision processing failed for {decision['decision_id']}: {exc}")
                skipped += 1
                self._record_decision_audit(
                    decision["decision_id"],
                    action="error",
                    reason=str(exc),
                )
                self._mark_decision_processed(decision["decision_id"])
                results.append({
                    "decision_id": decision["decision_id"],
                    "action": "error",
                    "reason": str(exc),
                })

        # 更新 pool 缓存 (确保 lean_v16_pool.json 是最新的)
        try:
            self.strategy.save_pool_to_cache(self.pool)
        except Exception:
            pass

        return {
            "pending": len(pending),
            "intents_written": intents_written,
            "skipped": skipped,
            "results": results[:10],
            "status": "ok",
        }

    def _get_pending_decisions(self, limit: int = 20) -> List[Dict]:
        try:
            with self.cache._lock, self.cache._connect() as conn:
                rows = conn.execute(
                    """
                    SELECT decision_id, signal_id, asset_id, market_slug,
                           market_title, outcome, condition_id, trigger_reason,
                           insider_score, insider_tier, direction, entry_price,
                           candidate_addresses, stats_json, scored_at
                    FROM decision_queue
                    WHERE processed = 0
                    ORDER BY scored_at ASC
                    LIMIT ?
                    """,
                    (limit,),
                ).fetchall()
        except Exception as exc:
            print(f"  _get_pending_decisions failed: {exc}")
            return []

        decisions = []
        for row in rows:
            (decision_id, signal_id, asset_id, market_slug,
             market_title, outcome, condition_id, trigger_reason,
             insider_score, insider_tier, direction, entry_price,
             candidate_addresses, stats_json, scored_at) = row

            candidates = []
            if candidate_addresses:
                try:
                    candidates = json.loads(candidate_addresses)
                except Exception:
                    pass

            decisions.append({
                "decision_id": decision_id,
                "signal_id": signal_id,
                "asset_id": asset_id,
                "market_slug": market_slug or "",
                "market_title": market_title or "",
                "outcome": outcome or "",
                "condition_id": condition_id or "",
                "trigger_reason": trigger_reason or "",
                "insider_score": float(insider_score or 0),
                "insider_tier": insider_tier or "",
                "direction": direction or "BUY",
                "entry_price": float(entry_price or 0),
                "candidate_addresses": candidates,
                "scored_at": int(scored_at or 0),
            })
        return decisions

    def _process_decision(self, decision: Dict) -> Dict:
        """处理单条决策。

        步骤:
          1. 构造 Signal
          2. 加载账户状态
          3. 调用 estimate_position
          4. amount > 0 且无 block_reason → 写入 trade_intent
          5. 标记 decision processed
        """
        ls = self.strategy
        now = datetime.now(timezone.utc)

        # 1. 构造 Signal
        sig = ls.Signal(
            signal_id=f"scanner:{decision['asset_id']}:{int(now.timestamp())}",
            market_slug=decision["market_slug"],
            outcome=decision["outcome"],
            direction=decision["direction"],
            entry_price=decision["entry_price"],
            tier=decision["insider_tier"],
            score=decision["insider_score"],
            market_type="other",
            source_addresses=decision["candidate_addresses"][:5],
            timestamp=now,
        )

        # 2. PPI is retained for audit only. V16 owns entry and the market
        # allocator owns sizing; PPI must not multiply the live amount.
        ppi_result = compute_ppi_for_asset(
            self.cache,
            decision["asset_id"],
            int(now.timestamp()),
            decision["direction"],
        )
        ppi_sizing = self._ppi_sizing_overlay(ppi_result)

        # 3. 加载账户状态
        acct = self._get_account_state()
        if acct is None:
            self._record_decision_audit(
                decision["decision_id"],
                action="skip",
                reason="no_account_state",
                ppi_result=ppi_result,
                ppi_sizing=ppi_sizing,
            )
            self._mark_decision_processed(decision["decision_id"])
            return {
                "decision_id": decision["decision_id"],
                "action": "skip",
                "reason": "no_account_state",
            }
        market_allocation = self.market_allocator.allocation_for(
            decision.get("market_slug", ""),
            decision.get("market_title", ""),
            acct.equity,
        )

        # 4. 调用 estimate_position
        result = ls.estimate_position(sig, acct, self.pool, now)

        action = "skip"
        reason = result.block_reason or "ok"
        base_amount = result.amount
        raw_amount = round(base_amount, 2) if base_amount > 0 else 0.0
        market_amount = round(raw_amount * market_allocation.multiplier, 2) if raw_amount > 0 else 0.0
        final_cap = (
            self._allocator_aware_final_cap(ls, acct, market_allocation.multiplier)
            if raw_amount > 0
            else 0.0
        )
        amount = round(min(market_amount, final_cap), 2) if raw_amount > 0 else 0.0
        if 0 < amount < getattr(ls, "MIN_ORDER_USDC", 2.0):
            reason = "market_allocator_below_min_order"
            amount = 0.0

        # 4. 写入 trade_intent (如果通过)
        if amount > 0 and result.block_reason is None:
            written = self._write_trade_intent(
                decision,
                sig,
                result,
                ppi_result,
                ppi_sizing,
                market_allocation,
                amount,
            )
            if written:
                action = "intent_written"
            else:
                action = "skip"
                reason = "intent_already_exists"

        # Persist evaluated values for dashboard/audit only. This does not
        # participate in the V16/allocator decision or order execution path.
        self._record_decision_audit(
            decision["decision_id"],
            action=action,
            reason=reason,
            result=result,
            ppi_result=ppi_result,
            ppi_sizing=ppi_sizing,
            market_allocation=market_allocation,
            base_amount=base_amount,
            final_amount=amount,
        )

        # 5. 标记 decision processed
        self._mark_decision_processed(decision["decision_id"])

        return {
            "decision_id": decision["decision_id"],
            "asset_id": decision["asset_id"][:16] + "...",
            "market_slug": sig.market_slug,
            "outcome": sig.outcome,
            "action": action,
            "reason": reason,
            "amount": round(amount, 2),
            "base_amount": round(base_amount, 2),
            "ppi_size_mult": ppi_sizing["mult"],
            "ppi_action": ppi_sizing["action"],
            "ppi_reason": ppi_sizing["reason"],
            "market_key": market_allocation.market_key,
            "market_size_mult": round(market_allocation.multiplier, 4),
            "market_allocator_reason": market_allocation.reason,
            "score": sig.score,
            "tier": sig.tier,
            "edge": round(result.edge, 4),
            "w_current": round(result.w_current, 4),
            "ppi": ppi_result.ppi,
            "ppi_fills": ppi_result.fill_count,
            "ppi_hours": ppi_result.hourly_count,
        }

    @staticmethod
    def _ppi_sizing_overlay(ppi_result) -> Dict:
        """Keep PPI as an audit signal. Market allocator owns live sizing."""
        if ppi_result is None:
            return {"mult": 1.0, "action": "ppi_audit_missing", "reason": "ppi_missing; sizing_disabled"}
        ppi = getattr(ppi_result, "ppi", None)
        reason = getattr(ppi_result, "reason", "") or ""
        if ppi is None:
            return {"mult": 1.0, "action": "ppi_audit_no_data", "reason": f"{reason}; sizing_disabled"}
        try:
            ppi = float(ppi)
        except Exception:
            return {"mult": 1.0, "action": "ppi_audit_invalid", "reason": f"{reason}; sizing_disabled"}
        if ppi >= PPI_BOOST_THRESHOLD:
            return {"mult": 1.0, "action": "ppi_audit_high", "reason": f"ppi_high:{ppi:.4f}>={PPI_BOOST_THRESHOLD}; sizing_disabled"}
        if ppi < PPI_CUT_THRESHOLD:
            return {"mult": 1.0, "action": "ppi_audit_negative", "reason": f"ppi_negative:{ppi:.4f}<0; sizing_disabled"}
        return {"mult": 1.0, "action": "ppi_audit_neutral", "reason": f"ppi_neutral:{ppi:.4f}; sizing_disabled"}

    @staticmethod
    def _allocator_aware_final_cap(ls, acct, market_multiplier: float) -> float:
        """Let market allocation widen the upside cap while preserving the base floor."""
        base_cap = ls.final_position_cap_usdc(acct.equity, acct.high_watermark)
        try:
            floor = float(getattr(ls, "FINAL_POSITION_CAP_FLOOR_USDC", base_cap))
            pct = float(getattr(ls, "FINAL_POSITION_CAP_PCT", 0.0))
            absolute = float(getattr(ls, "FINAL_POSITION_CAP_ABSOLUTE", base_cap))
            multiplier = max(0.0, float(market_multiplier or 0.0))
            if pct <= 0:
                return base_cap
            cap = max(floor, float(acct.equity or 0.0) * pct * multiplier)
            return min(cap, absolute)
        except Exception:
            return base_cap

    def _get_account_state(self) -> Optional[object]:
        """从 trade-state.json 加载账户状态。

        基于主机实际 schema:
          last_live_equity_usdc          → equity
          live_equity_high_watermark_usdc → high_watermark
          daily_traded                   → daily_traded

        如果文件不存在或字段缺失, 返回 None (拒绝伪造)。
        """
        ls = self.strategy
        for path in self.TRADE_STATE_PATHS:
            if not os.path.exists(path):
                continue
            try:
                with open(path, encoding="utf-8") as f:
                    state = json.load(f)
            except Exception as exc:
                print(f"  Failed to read {path}: {exc}")
                continue

            if os.getenv("POLYMARKET_DRY_RUN", "0") == "1":
                initial = float(os.getenv("POLYMARKET_DRY_RUN_INITIAL_BALANCE", "10000") or 10000)
                truth = dry_run_account_truth(
                    state,
                    os.path.join(os.path.dirname(path), "dry-run-ledger"),
                    initial,
                )
                today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
                daily_traded = (
                    float(state.get(self.DAILY_TRADED_KEY, 0.0) or 0.0)
                    if str(state.get("date") or "") == today
                    else 0.0
                )
                equity = float(truth["total_equity_usdc"])
                return ls.AccountState(
                    equity=equity,
                    cash=float(truth["cash_balance_usdc"]),
                    high_watermark=max(
                        initial,
                        float(state.get("dry_run_equity_high_watermark_usdc", 0.0) or 0.0),
                        equity,
                    ),
                    initial=initial,
                    daily_traded=daily_traded,
                )

            equity = state.get(self.EQUITY_KEY)
            high_watermark = state.get(self.HIGH_WATERMARK_KEY)
            daily_traded = (
                state.get(self.DAILY_TRADED_KEY, 0.0)
                if str(state.get("date") or "") == datetime.now(timezone.utc).strftime("%Y-%m-%d")
                else 0.0
            )

            if equity is None or high_watermark is None:
                print(f"  trade-state.json missing equity/high_watermark fields")
                return None

            equity = float(equity)
            high_watermark = float(high_watermark)
            live_truth = state.get("live_account_truth") if isinstance(state.get("live_account_truth"), dict) else {}
            cash = float(live_truth.get("cash_balance_usdc", equity) or equity)
            # cash 假定 = equity (实际由 trade_executor 单独管理)
            return ls.AccountState(
                equity=equity,
                cash=cash,
                high_watermark=high_watermark,
                initial=high_watermark,  # initial 不参与决策
                daily_traded=float(daily_traded or 0.0),
            )

        return None

    def _write_trade_intent(
        self,
        decision: Dict,
        sig,
        result,
        ppi_result,
        ppi_sizing: Dict,
        market_allocation,
        final_amount: float,
    ) -> bool:
        """写入 trade_intent 表。返回 True 表示新写入, False 表示已存在。"""
        now = int(time.time())
        bucket = int(decision.get("scored_at") or now) // 600 * 600
        intent_key = ":".join([
            "scheme_d_ppi",
            "v1",
            str(decision["asset_id"]),
            str(sig.market_slug),
            str(sig.outcome),
            str(sig.direction),
            str(bucket),
        ])
        source_addresses_json = json.dumps(
            decision["candidate_addresses"][:5], default=str
        )
        payload = {
            "decision_id": decision["decision_id"],
            "signal_id": decision.get("signal_id"),
            "asset_id": decision["asset_id"],
            "market_slug": sig.market_slug,
            "outcome": sig.outcome,
            "direction": sig.direction,
            "entry_price": sig.entry_price,
            "amount_usdc": round(final_amount, 2),
            "score": sig.score,
            "tier": sig.tier,
            "ppi": getattr(ppi_result, "ppi", None),
            "ppi_min": PPI_MIN,
            "ppi_size_mult": ppi_sizing["mult"],
            "ppi_action": ppi_sizing["action"],
            "ppi_reason": ppi_sizing["reason"],
            "base_amount_usdc": round(result.amount, 2),
            "market_key": market_allocation.market_key,
            "market_score": round(market_allocation.score, 6),
            "market_gamma": round(market_allocation.gamma, 6),
            "market_allocation_usdc": round(market_allocation.allocation_usdc, 2),
            "market_size_mult": round(market_allocation.multiplier, 6),
            "market_history_n": market_allocation.history_n,
            "market_roi": (
                round(market_allocation.roi, 6)
                if market_allocation.roi is not None
                else None
            ),
            "market_allocator_reason": market_allocation.reason,
            "w_current": round(result.w_current, 6),
            "edge": round(result.edge, 6),
            "kelly_f": round(result.kelly_f, 6),
            "created_at": now,
            "intent_key": intent_key,
        }
        try:
            with self.cache._lock, self.cache._connect() as conn:
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO trade_intent
                        (decision_id, asset_id, market_slug, outcome, direction,
                         entry_price, amount_usdc, insider_score, insider_tier,
                         source_addresses, w_current, edge, kelly_f, created_at,
                         intent_key, source_pipeline, source_signal_id, source_decision_id,
                         strategy_version, ppi, ppi_min, ppi_fill_count, ppi_hourly_count,
                         ppi_size_mult, ppi_action, ppi_reason, base_amount_usdc,
                         market_key, market_score, market_gamma, market_allocation_usdc,
                         market_size_mult, market_history_n, market_roi, market_allocator_reason,
                         status, status_reason, next_attempt_at, payload_json, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        decision["decision_id"],
                        decision["asset_id"],
                        sig.market_slug,
                        sig.outcome,
                        sig.direction,
                        sig.entry_price,
                        round(final_amount, 2),
                        sig.score,
                        sig.tier,
                        source_addresses_json,
                        round(result.w_current, 6),
                        round(result.edge, 6),
                        round(result.kelly_f, 6),
                        now,
                        intent_key,
                        "scheme_d_ppi",
                        decision.get("signal_id"),
                        decision["decision_id"],
                        getattr(self.strategy, "VERSION", "v16"),
                        getattr(ppi_result, "ppi", None),
                        PPI_MIN,
                        getattr(ppi_result, "fill_count", None),
                        getattr(ppi_result, "hourly_count", None),
                        ppi_sizing["mult"],
                        ppi_sizing["action"],
                        ppi_sizing["reason"],
                        round(result.amount, 2),
                        market_allocation.market_key,
                        round(market_allocation.score, 6),
                        round(market_allocation.gamma, 6),
                        round(market_allocation.allocation_usdc, 2),
                        round(market_allocation.multiplier, 6),
                        market_allocation.history_n,
                        (
                            round(market_allocation.roi, 6)
                            if market_allocation.roi is not None
                            else None
                        ),
                        market_allocation.reason,
                        "READY",
                        "scheme_d_allocator_ready",
                        0,
                        json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str),
                        now,
                    ),
                )
                return cur.rowcount > 0
        except Exception as exc:
            print(f"  _write_trade_intent failed: {exc}")
            return False

    def _record_decision_audit(
        self,
        decision_id: int,
        *,
        action: str,
        reason: str,
        result=None,
        ppi_result=None,
        ppi_sizing: Optional[Dict] = None,
        market_allocation=None,
        base_amount: Optional[float] = None,
        final_amount: Optional[float] = None,
    ) -> None:
        """Record the values already evaluated by V16 and sizing controls for UI observability."""
        overlay = ppi_sizing or {}
        try:
            with self.cache._lock, self.cache._connect() as conn:
                conn.execute(
                    """
                    UPDATE decision_queue
                    SET v16_action = ?, v16_reason = ?,
                        v16_base_amount_usdc = ?, v16_final_amount_usdc = ?,
                        v16_w_current = ?, v16_edge = ?, v16_kelly_f = ?,
                        v16_ppi = ?, v16_ppi_size_mult = ?,
                        v16_ppi_action = ?, v16_ppi_reason = ?,
                        v16_market_key = ?, v16_market_score = ?, v16_market_gamma = ?,
                        v16_market_allocation_usdc = ?, v16_market_size_mult = ?,
                        v16_market_history_n = ?, v16_market_roi = ?,
                        v16_market_allocator_reason = ?,
                        v16_evaluated_at = ?
                    WHERE decision_id = ?
                    """,
                    (
                        action,
                        reason,
                        round(base_amount, 2) if base_amount is not None else None,
                        round(final_amount, 2) if final_amount is not None else None,
                        round(result.w_current, 6) if result is not None else None,
                        round(result.edge, 6) if result is not None else None,
                        round(result.kelly_f, 6) if result is not None else None,
                        getattr(ppi_result, "ppi", None),
                        overlay.get("mult"),
                        overlay.get("action"),
                        overlay.get("reason"),
                        getattr(market_allocation, "market_key", None),
                        (
                            round(market_allocation.score, 6)
                            if market_allocation is not None
                            else None
                        ),
                        (
                            round(market_allocation.gamma, 6)
                            if market_allocation is not None
                            else None
                        ),
                        (
                            round(market_allocation.allocation_usdc, 2)
                            if market_allocation is not None
                            else None
                        ),
                        (
                            round(market_allocation.multiplier, 6)
                            if market_allocation is not None
                            else None
                        ),
                        getattr(market_allocation, "history_n", None),
                        (
                            round(market_allocation.roi, 6)
                            if market_allocation is not None and market_allocation.roi is not None
                            else None
                        ),
                        getattr(market_allocation, "reason", None),
                        int(time.time()),
                        decision_id,
                    ),
                )
        except Exception as exc:
            print(f"  decision audit write failed: {exc}")

    def _mark_decision_processed(self, decision_id: int) -> None:
        try:
            with self.cache._lock, self.cache._connect() as conn:
                conn.execute(
                    "UPDATE decision_queue SET processed = 1 WHERE decision_id = ?",
                    (decision_id,),
                )
        except Exception as exc:
            print(f"  _mark_decision_processed failed: {exc}")


# =========================================================================
# CLI 入口
# =========================================================================
if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")

    print("Trade Decision — Consume decision_queue → Write trade_intent")
    print(f"Started at: {time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime())}")

    td = TradeDecision()
    result = td.run()
    print(f"Result: {result}")
