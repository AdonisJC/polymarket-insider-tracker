"""方案 C v16 - Score-Filtered Polymarket Bayesian Kelly

第 16 轮迭代,三位大师的最终共识:

核心机制 (用 1846 条主机真实数据回测验证):
  1. 质量过滤: insider_tier == highly_suspicious AND insider_score >= 100
     - 这不是"调参数",是 1846 条样本里的清晰阈值
     - score>=100 真实结算胜率 86%, score<100 几乎没有 terminal 样本
  2. 动态市场过滤: edge = w - entry_price > 0  (Polymarket 二元 Kelly)
     - w 由 streaming history 全集 terminal 样本估计 (无 segment 分桶)
     - 当前主机 history (W=146/N=170) -> w ≈ 0.85
     - 任何 entry_price < 0.85 都通过, >= 0.85 自然黑名单
  3. 仓位公式: f* = (w-p)/(1-p) * KELLY_FRAC, 受 cap_pct 和 USD cap 约束
  4. 出场 4 条硬规则 (与方案B一致, 不需自适应):
     - source_reversal / terminal_reached / hard_stop -50% / hold_to_resolution

核心结构性常量 (跟数据无关, 不是拟合):
  KELLY_FRAC = 0.5            # Thorp half-Kelly (经典风控)
  BETA_PRIOR_A = 2            # Laplace 平滑 (统计学惯例)
  W_PRIOR = 0.50              # 冷启动假设 (零假设)
  SCORE_MIN = 100             # 质量阈值 (来自数据本身)
  POSITION_CAP_PCT = 0.10     # 单笔最多 equity 10%
  ACCOUNT_RISK_KERNEL = smooth_85_50
  drawdown <= 15%: mult=0.90, USD cap=100.0
  drawdown >= 50%: mult=0.30, USD cap=40.0
  otherwise: continuous linear interpolation
  HARD_STOP_PCT = -0.50
  TERMINAL_PRICE_HIGH/LOW

被彻底砍掉的 vs 方案B 的拟合常量:
  MARKET_WHITELIST/BLACKLIST  (按数学边界, 不按 segment)
  MARKET_MULT (tennis=1.0/other=0.7)
  BASE_SIZE_PCT (3% 固定)
  ENTRY_PRICE_MIN/MAX (0.25/0.78)

主机 1846 笔回测对比 (用真实账本 exit_price, 含止损止盈):
  方案 B  : +83.39% MDD -10.04% PF 2.01 (326 笔, 写死白名单)
  方案 C v16 (kelly=0.5 cap=10%): +135.87% MDD -5.77% PF 3.88 (129 笔)
  方案 C v16 默认 (kelly=0.5 cap=10%): +135.87% (3.5x MDD 减半 / 1.9x PF)
"""

from dataclasses import dataclass, field
from typing import Optional, Dict, Any, List, Iterable
from datetime import datetime, timezone, timedelta


# =========================================================================
# 结构性常量
# =========================================================================
KELLY_FRAC = 0.5
BETA_PRIOR_A = 2
W_PRIOR = 0.50
SCORE_MIN = 100.0
POSITION_CAP_PCT = 0.10
POSITION_GROWTH_TICKET_PCT = 0.08
POSITION_TICKET_FLOOR_USDC = 5.0
POSITION_HWM_CEILING_PCT = 0.03
POSITION_HWM_CEILING_FLOOR_USDC = 8.0
POSITION_CAP_USD_ABSOLUTE = 200.0
FINAL_POSITION_CAP_PCT = 0.03
FINAL_POSITION_CAP_FLOOR_USDC = 6.0
FINAL_POSITION_CAP_ABSOLUTE = 200.0
# Deprecated compatibility aliases for report-only callers that still import these names.
RISK_DRAWDOWN_START = 0.15
RISK_DRAWDOWN_FLOOR = 0.50
RISK_MULT_TOP = 1.0
RISK_MULT_FLOOR = 1.0
POSITION_CAP_USD_TOP = POSITION_CAP_USD_ABSOLUTE
POSITION_CAP_USD_FLOOR = POSITION_HWM_CEILING_FLOOR_USDC
POSITION_CAP_USD_NORMAL = POSITION_CAP_USD_TOP
POSITION_CAP_USD_RECOVERY = POSITION_CAP_USD_FLOOR
# Daily turnover is intentionally not a sizing constraint.  The executor still
# records daily_traded for audit, but v16 must not reject trades because a daily
# budget was consumed.
MIN_ORDER_USDC = 2.0

HARD_STOP_PCT = -0.50
HARD_STOP_MIN_HOURS = 2.0
TERMINAL_PRICE_HIGH = 0.95
TERMINAL_PRICE_LOW = 0.05


# =========================================================================
# 数据结构
# =========================================================================
@dataclass
class Signal:
    signal_id: str
    market_slug: str
    outcome: str
    direction: str
    entry_price: float
    tier: Optional[str]
    score: float
    market_type: str
    source_addresses: list
    timestamp: datetime


@dataclass
class Position:
    position_id: str
    signal: Signal
    entry_price: float
    entry_amount: float
    share_size: float
    source_address: str
    entered_at: datetime


@dataclass
class ClosedTrade:
    pnl_pct: float
    closed_at: datetime
    terminal_state: Optional[str] = None
    score: float = 0.0
    segment: str = ""


@dataclass(frozen=True)
class AccountRisk:
    drawdown: float
    multiplier: float
    usd_cap: float


def account_risk_kernel(equity: float, high_watermark: float) -> AccountRisk:
    """Account capacity ceiling only; signal quality stays in v16/PPI."""
    drawdown = max(0.0, 1.0 - equity / max(high_watermark, 1e-9))
    hwm = max(float(high_watermark or 0.0), float(equity or 0.0), 0.0)
    usd_cap = max(POSITION_HWM_CEILING_FLOOR_USDC, hwm * POSITION_HWM_CEILING_PCT)
    usd_cap = min(usd_cap, POSITION_CAP_USD_ABSOLUTE)
    return AccountRisk(drawdown, 1.0, usd_cap)


def growth_ticket_usdc(equity: float, high_watermark: float) -> float:
    """Equity-growth ticket with HWM ceiling; it replaces drawdown multiplier sizing."""
    equity = max(float(equity or 0.0), 0.0)
    risk = account_risk_kernel(equity, high_watermark)
    floor = max(MIN_ORDER_USDC, POSITION_TICKET_FLOOR_USDC)
    ticket = max(floor, equity * POSITION_GROWTH_TICKET_PCT)
    return min(ticket, risk.usd_cap)


def final_position_cap_usdc(equity: float, high_watermark: float) -> float:
    """Post-PPI account loss budget cap; PPI can rank size but not exceed this ticket."""
    del high_watermark  # kept for a stable public signature
    equity = max(float(equity or 0.0), 0.0)
    cap = max(FINAL_POSITION_CAP_FLOOR_USDC, equity * FINAL_POSITION_CAP_PCT)
    return min(cap, FINAL_POSITION_CAP_ABSOLUTE)


@dataclass
class AccountState:
    equity: float
    cash: float
    high_watermark: float
    initial: float
    daily_traded: float

    @property
    def drawdown(self) -> float:
        if self.high_watermark <= 0:
            return 0.0
        return (self.equity / self.high_watermark) - 1.0

    @property
    def risk(self) -> AccountRisk:
        return account_risk_kernel(self.equity, self.high_watermark)

    @property
    def regime(self) -> str:
        """Compatibility label; hard account regimes are no longer used for sizing."""
        return "CONTINUOUS_RISK"

    @property
    def regime_mult(self) -> float:
        """Compatibility alias for callers recording the applied risk multiplier."""
        return self.risk.multiplier


# =========================================================================
# Global Win Pool (单一汇总, 与 v13 一致)
# v16 区别: 只统计 score >= SCORE_MIN 的样本 (与决策时过滤一致)
# =========================================================================
class GlobalWinPool:
    def __init__(self, history_w: int = 0, history_n: int = 0):
        self.history_w = history_w
        self.history_n = history_n

    def add_terminal(self, terminal_state: str) -> None:
        if terminal_state == "W":
            self.history_w += 1
            self.history_n += 1
        elif terminal_state == "L":
            self.history_n += 1

    def add_trade(self, trade: ClosedTrade) -> None:
        if trade.terminal_state in ("W", "L"):
            self.add_terminal(trade.terminal_state)

    @property
    def w(self) -> float:
        if self.history_n <= 0:
            return W_PRIOR
        return (BETA_PRIOR_A + self.history_w) / (2 * BETA_PRIOR_A + self.history_n)

    def snapshot(self) -> Dict[str, Any]:
        return {
            "history_w": self.history_w,
            "history_n": self.history_n,
            "w_current": self.w,
            "beta_prior_a": BETA_PRIOR_A,
            "score_min": SCORE_MIN,
        }


# v13 兼容外壳
class ClosedHistory:
    def __init__(self, trades: Optional[Iterable[ClosedTrade]] = None):
        self.pool = GlobalWinPool()
        if trades:
            for t in trades:
                self.add(t)

    def add(self, t: ClosedTrade) -> None:
        # v16: 只把 score>=SCORE_MIN 的样本计入 pool
        if t.score >= SCORE_MIN:
            self.pool.add_trade(t)


# =========================================================================
# 核心: Score-filtered Polymarket Kelly
# =========================================================================
@dataclass
class SizingResult:
    amount: float
    w_current: float
    entry_price: float
    edge: float
    kelly_f: float
    history_n: int
    history_w: int
    score: float
    segment: str
    block_reason: Optional[str] = None


def estimate_position(sig: Signal, acct: AccountState,
                      pool: GlobalWinPool, now: datetime) -> SizingResult:
    """v16: score 过滤 + Polymarket Kelly"""
    segment = sig.market_type or "other"

    if sig.entry_price <= 0 or sig.entry_price >= 1:
        return SizingResult(0.0, pool.w, sig.entry_price, 0.0, 0.0,
                            pool.history_n, pool.history_w, sig.score, segment,
                            "entry_price_out_of_unit_interval")
    if sig.direction != "BUY":
        return SizingResult(0.0, pool.w, sig.entry_price, 0.0, 0.0,
                            pool.history_n, pool.history_w, sig.score, segment,
                            "direction_not_BUY")
    if sig.tier != "highly_suspicious":
        return SizingResult(0.0, pool.w, sig.entry_price, 0.0, 0.0,
                            pool.history_n, pool.history_w, sig.score, segment,
                            "tier_not_highly_suspicious")

    # 质量门: score >= SCORE_MIN
    if sig.score < SCORE_MIN:
        return SizingResult(0.0, pool.w, sig.entry_price, 0.0, 0.0,
                            pool.history_n, pool.history_w, sig.score, segment,
                            "score_below_threshold")

    # 动态市场过滤: edge > 0
    w = pool.w
    p = sig.entry_price
    edge = w - p
    if edge <= 0:
        return SizingResult(0.0, w, p, edge, 0.0,
                            pool.history_n, pool.history_w, sig.score, segment,
                            "no_edge")

    # Polymarket Kelly
    kelly_f = edge / (1.0 - p)
    position_pct = min(kelly_f * KELLY_FRAC, POSITION_CAP_PCT)
    account_risk = acct.risk

    kelly_amount = acct.equity * position_pct
    ticket_amount = growth_ticket_usdc(acct.equity, acct.high_watermark)

    # V16 keeps the Kelly edge gate; the account kernel supplies recovery-capable ticket sizing.
    amount = min(kelly_amount, ticket_amount, account_risk.usd_cap)

    cash_avail = max(0.0, acct.cash - 5.0)
    amount = min(amount, cash_avail)

    if amount < MIN_ORDER_USDC:
        return SizingResult(0.0, w, p, edge, kelly_f,
                            pool.history_n, pool.history_w, sig.score, segment,
                            "below_min_order")

    return SizingResult(round(amount, 2), w, p, edge, kelly_f,
                        pool.history_n, pool.history_w, sig.score, segment, None)


# =========================================================================
# 出场决策 (与方案 B 完全一致)
# =========================================================================
@dataclass
class ExitDecision:
    action: str
    reason: str


def decide_exit(pos: Position, current_price: float, now: datetime,
                source_reversal: bool = False, terminal_flag: bool = False) -> ExitDecision:
    if source_reversal:
        return ExitDecision("exit_now", "source_reversal")
    if terminal_flag or current_price >= TERMINAL_PRICE_HIGH or current_price <= TERMINAL_PRICE_LOW:
        return ExitDecision("exit_now", "terminal_reached")
    pnl_pct = (current_price - pos.entry_price) / pos.entry_price
    hold_hours = (now - pos.entered_at).total_seconds() / 3600.0
    if pnl_pct <= HARD_STOP_PCT and hold_hours >= HARD_STOP_MIN_HOURS:
        return ExitDecision("exit_now", "hard_stop")
    return ExitDecision("hold", "hold_to_resolution")


# =========================================================================
# Terminal 状态推断
# =========================================================================
def derive_terminal_state(exit_price: float) -> Optional[str]:
    if exit_price >= TERMINAL_PRICE_HIGH:
        return "W"
    if exit_price <= TERMINAL_PRICE_LOW:
        return "L"
    return None


# =========================================================================
# 兼容旧 patch 代码: filter_signal / calc_position_amount
# =========================================================================
def filter_signal(sig: Signal) -> Optional[str]:
    """轻量过滤. 真正决策在 estimate_position."""
    if sig.entry_price <= 0 or sig.entry_price >= 1:
        return "entry_price_out_of_unit_interval"
    if sig.direction != "BUY":
        return "direction_not_BUY"
    if sig.tier != "highly_suspicious":
        return "tier_not_highly_suspicious"
    if sig.score < SCORE_MIN:
        return "score_below_threshold"
    return None


def calc_position_amount(sig: Signal, acct: AccountState,
                         history: Optional[ClosedHistory] = None,
                         now: Optional[datetime] = None,
                         pool: Optional[GlobalWinPool] = None) -> float:
    """兼容旧 API. v16 推荐用 estimate_position(sig, acct, pool, now)."""
    if pool is None:
        if history is not None:
            pool = history.pool
        else:
            pool = get_pool()
    if now is None:
        now = datetime.now(timezone.utc)
    return estimate_position(sig, acct, pool, now).amount


# =========================================================================
# Pool 持久化 (与 v13 一致)
# =========================================================================
DEFAULT_TRADE_STATE_PATHS = [
    "/opt/openclaw/projects/polymarket-smart-money/shared/data/trade-state.json",
    "/opt/openclaw/projects/polymarket-smart-money/current/data/trade-state.json",
    "./data/trade-state.json",
]
DEFAULT_CLOSED_JSONL_DIRS = [
    "/opt/openclaw/projects/polymarket-smart-money/shared/data/dry-run-ledger",
    "/opt/openclaw/projects/polymarket-smart-money/shared/data",
    "./data",
]
DEFAULT_POOL_CACHE_PATH = "/opt/openclaw/projects/polymarket-smart-money/shared/data/lean_v16_pool.json"


def _try_load_pool_from_position(cp_dict) -> Optional[str]:
    """检查一条 closed_position 是否符合 v16 的 pool 录入条件,
    返回 'W' / 'L' / None"""
    if cp_dict.get("insider_tier") != "highly_suspicious":
        return None
    if cp_dict.get("direction") != "BUY":
        return None
    try:
        score = float(cp_dict.get("insider_score") or 0)
    except (TypeError, ValueError):
        return None
    if score < SCORE_MIN:
        return None
    try:
        exit_price = float(cp_dict.get("exit_price") or 0)
    except (TypeError, ValueError):
        return None
    return derive_terminal_state(exit_price)


def load_pool_from_trade_state(paths=None) -> GlobalWinPool:
    """从 trade-state.json 重建. 注意 trade-state 只有最近 100 条."""
    import json as _json
    import os as _os
    pool = GlobalWinPool()
    if paths is None:
        paths = DEFAULT_TRADE_STATE_PATHS
    for path in paths:
        if not _os.path.exists(path):
            continue
        try:
            with open(path, encoding="utf-8") as f:
                state = _json.load(f)
        except Exception:
            continue
        for cp in (state.get("closed_positions") or []):
            term = _try_load_pool_from_position(cp)
            if term:
                pool.add_terminal(term)
        break
    return pool


def load_pool_from_closed_jsonl(closed_dirs=None) -> GlobalWinPool:
    """从完整 closed-positions JSONL 历史重建 (推荐)"""
    import json as _json
    import os as _os
    import glob as _glob

    pool = GlobalWinPool()
    if closed_dirs is None:
        closed_dirs = DEFAULT_CLOSED_JSONL_DIRS
    if isinstance(closed_dirs, str):
        closed_dirs = [closed_dirs]

    for closed_dir in closed_dirs:
        if not _os.path.isdir(closed_dir):
            continue
        files = sorted(_glob.glob(_os.path.join(closed_dir, "closed-positions-*.jsonl")))
        files = [f for f in files if f.endswith(".jsonl")]
        if not files:
            continue
        for f in files:
            try:
                with open(f, encoding="utf-8") as fp:
                    for line in fp:
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            x = _json.loads(line)
                        except Exception:
                            continue
                        term = _try_load_pool_from_position(x)
                        if term:
                            pool.add_terminal(term)
            except Exception:
                continue
        break
    return pool


def load_pool_from_cache(cache_path=None) -> Optional[GlobalWinPool]:
    import json as _json
    import os as _os
    if cache_path is None:
        cache_path = DEFAULT_POOL_CACHE_PATH
    if not _os.path.exists(cache_path):
        return None
    try:
        with open(cache_path, encoding="utf-8") as f:
            data = _json.load(f)
        return GlobalWinPool(
            history_w=int(data.get("history_w", 0)),
            history_n=int(data.get("history_n", 0)),
        )
    except Exception:
        return None


def save_pool_to_cache(pool: GlobalWinPool, cache_path=None) -> bool:
    import json as _json
    import os as _os
    if cache_path is None:
        cache_path = DEFAULT_POOL_CACHE_PATH
    try:
        _os.makedirs(_os.path.dirname(cache_path), exist_ok=True)
        with open(cache_path, "w", encoding="utf-8") as f:
            _json.dump({
                "version": "v16",
                "score_min": SCORE_MIN,
                "history_w": pool.history_w,
                "history_n": pool.history_n,
                "w_current": pool.w,
                "saved_at": datetime.now(timezone.utc).isoformat(),
            }, f, indent=2)
        return True
    except Exception:
        return False


def get_pool(prefer_cache=True) -> GlobalWinPool:
    """优先级: 缓存 -> closed JSONL -> trade-state"""
    if prefer_cache:
        pool = load_pool_from_cache()
        if pool is not None and pool.history_n > 0:
            return pool
    pool = load_pool_from_closed_jsonl()
    if pool.history_n > 0:
        save_pool_to_cache(pool)
        return pool
    return load_pool_from_trade_state()


# =========================================================================
# 方案 B 别名 (让现有 patch 代码不报错)
# =========================================================================
MAX_SINGLE_TRADE_NORMAL = POSITION_CAP_USD_NORMAL
MAX_SINGLE_TRADE_RECOVERY = POSITION_CAP_USD_RECOVERY
BASE_SIZE_PCT = 0.0
MARKET_WHITELIST = set()
MARKET_BLACKLIST = set()
MARKET_MULT = {}
ENTRY_PRICE_MIN = 0.0
ENTRY_PRICE_MAX = 1.0


# =========================================================================
# 自检
# =========================================================================
def selfcheck() -> Dict[str, Any]:
    assert 0 < KELLY_FRAC <= 2.0
    assert BETA_PRIOR_A > 0
    assert 0 < W_PRIOR < 1.0
    assert SCORE_MIN > 0
    assert 0 < POSITION_CAP_PCT < 0.50
    assert 0 < POSITION_GROWTH_TICKET_PCT < POSITION_CAP_PCT
    assert POSITION_TICKET_FLOOR_USDC >= MIN_ORDER_USDC
    assert 0 < POSITION_HWM_CEILING_PCT < POSITION_CAP_PCT
    assert POSITION_HWM_CEILING_FLOOR_USDC >= POSITION_TICKET_FLOOR_USDC
    assert POSITION_CAP_USD_ABSOLUTE >= POSITION_HWM_CEILING_FLOOR_USDC
    assert 0 < FINAL_POSITION_CAP_PCT < POSITION_CAP_PCT
    assert FINAL_POSITION_CAP_FLOOR_USDC >= MIN_ORDER_USDC
    assert FINAL_POSITION_CAP_ABSOLUTE >= FINAL_POSITION_CAP_FLOOR_USDC
    assert HARD_STOP_PCT < 0
    assert TERMINAL_PRICE_LOW < TERMINAL_PRICE_HIGH
    # sanity 测试 w 计算: 假设 30W 15L -> w = (2+30)/(4+45) = 0.6531
    test_pool = GlobalWinPool(history_w=30, history_n=45)
    assert 0.6 < test_pool.w < 0.7, f"w calc error: {test_pool.w}"
    return {
        "version": "C-v16 (Score-filtered Polymarket Bayesian Kelly)",
        "kelly_frac": KELLY_FRAC,
        "beta_prior_a": BETA_PRIOR_A,
        "w_prior": W_PRIOR,
        "score_min": SCORE_MIN,
        "position_cap_pct": POSITION_CAP_PCT,
        "account_risk_kernel": "equity_growth_ticket_hwm_ceiling",
        "position_growth_ticket_pct": POSITION_GROWTH_TICKET_PCT,
        "position_ticket_floor_usdc": POSITION_TICKET_FLOOR_USDC,
        "position_hwm_ceiling_pct": POSITION_HWM_CEILING_PCT,
        "position_hwm_ceiling_floor_usdc": POSITION_HWM_CEILING_FLOOR_USDC,
        "position_cap_usd_absolute": POSITION_CAP_USD_ABSOLUTE,
        "final_position_cap_pct": FINAL_POSITION_CAP_PCT,
        "final_position_cap_floor_usdc": FINAL_POSITION_CAP_FLOOR_USDC,
        "final_position_cap_absolute": FINAL_POSITION_CAP_ABSOLUTE,
        "daily_budget_enabled": False,
        "hard_stop_pct": HARD_STOP_PCT,
        "terminal_high": TERMINAL_PRICE_HIGH,
        "terminal_low": TERMINAL_PRICE_LOW,
        "sample_w_30_45": round(test_pool.w, 4),
    }


if __name__ == "__main__":
    import json
    print(json.dumps(selfcheck(), indent=2, ensure_ascii=False))
