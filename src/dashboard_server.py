from __future__ import annotations

import argparse
import json
import mimetypes
import os
import re
import secrets
import shlex
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.parse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Optional, Tuple

import requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

try:
    from follow_edge_model import FollowEdgeModel
except ImportError:
    class FollowEdgeModel:
        def __init__(self, *a, **kw): pass
        def score(self, *a, **kw): return {}
from pipeline_utils import flatten_recent_actions_payload, load_watchlist_rows, safe_float, safe_int, unique_addresses
from dry_run_accounting import dry_run_account_truth, is_dry_run_position
from trading_control import load_control_state, pause_trading, resume_trading, save_control_state
from account_truth_plane import AccountTruthPlane


SCHEDULED_TASKS = [
    {
        "key": "global_trades_refresh",
        "label": "Global Trades Refresh",
        "timer": "polymarket-smart-money-global-trades-refresh.timer",
        "service": "polymarket-smart-money@global-trades-refresh.service",
    },
    {
        "key": "onchain_indexer",
        "label": "On-chain OrderFilled Indexer",
        "timer": "polymarket-smart-money-onchain-indexer.timer",
        "service": "polymarket-smart-money@onchain-indexer.service",
    },
    {
        "key": "insider_scan",
        "label": "Auxiliary Detection Report",
        "timer": "polymarket-smart-money-insider-scan.timer",
        "service": "polymarket-smart-money@insider-scan.service",
    },
    {
        "key": "scheme_d_scanner",
        "label": "SchemeD Signal Scanner",
        "timer": "polymarket-smart-money-scanner.timer",
        "service": "polymarket-smart-money@scanner.service",
    },
    {
        "key": "scheme_d_scorer",
        "label": "SchemeD Insider Scoring",
        "timer": "polymarket-smart-money-scorer.timer",
        "service": "polymarket-smart-money@scorer.service",
    },
    {
        "key": "v16_decision",
        "label": "V16 + PPI Decision",
        "timer": "polymarket-smart-money-trade-decision-d.timer",
        "service": "polymarket-smart-money@trade-decision-d.service",
    },
    {
        "key": "trade_intent_execution",
        "label": "Trade Intent Execution",
        "timer": "polymarket-smart-money-trade-intent-executor.timer",
        "service": "polymarket-smart-money@trade-intent-executor.service",
    },
    {
        "key": "live_position_sentinel",
        "label": "Live Position Sentinel",
        "timer": "polymarket-smart-money-live-position-sentinel.timer",
        "service": "polymarket-smart-money@live-position-sentinel.service",
    },
    {
        "key": "account_reconciler",
        "label": "Account Reconciler",
        "timer": "polymarket-smart-money-reconciler.timer",
        "service": "polymarket-smart-money@reconciler.service",
    },
    {
        "key": "health_check",
        "label": "Health Check",
        "timer": "polymarket-smart-money-health-check.timer",
        "service": "polymarket-smart-money@health-check.service",
    },
]

TRADING_SETTINGS_DEFAULTS = {
    "POLYMARKET_DRY_RUN": "1",
    "POLYMARKET_LIVE_TRADING_ENABLED": "0",
    "POLYMARKET_DRY_RUN_PERSIST": "0",
    "POLYMARKET_DRY_RUN_INITIAL_BALANCE": "10000",
    "POLYMARKET_LIVE_INITIAL_BALANCE": "",
    "POLYMARKET_DRY_RUN_LEDGER_RETENTION_DAYS": "730",
    "POLYMARKET_ACCOUNT_RISK_STATE_ACTIVE": "1",
    "POLYMARKET_ACCOUNT_PROFIT_LOCK_RATIO": "0.50",
    "POLYMARKET_ACCOUNT_PROTECT_DRAWDOWN_PCT": "0.12",
    "POLYMARKET_ACCOUNT_RECOVERY_DRAWDOWN_PCT": "0.28",
    "POLYMARKET_ACCOUNT_ATTACK_MULTIPLIER": "1.00",
    "POLYMARKET_ACCOUNT_NORMAL_MULTIPLIER": "0.85",
    "POLYMARKET_ACCOUNT_PROTECT_MULTIPLIER": "0.60",
    "POLYMARKET_ACCOUNT_RECOVERY_MULTIPLIER": "0.35",
    "POLYMARKET_ACCOUNT_REGIME_KERNEL_ACTIVE": "1",
    "POLYMARKET_ACCOUNT_REGIME_COHORT_ATTACK_MULTIPLIER": "1.00",
    "POLYMARKET_ACCOUNT_REGIME_COHORT_NORMAL_MULTIPLIER": "0.90",
    "POLYMARKET_ACCOUNT_REGIME_COHORT_PROTECT_MULTIPLIER": "0.70",
    "POLYMARKET_ACCOUNT_REGIME_COHORT_RECOVERY_MULTIPLIER": "0.65",
    "POLYMARKET_ALPHA_ROUTER_ACTIVE": "1",
    "POLYMARKET_ALPHA_CORE_LANES": "ALPHA_MAX,CONVEX_ALPHA",
    "POLYMARKET_ALPHA_ROUTER_ALPHA_MAX_MULTIPLIER": "1.45",
    "POLYMARKET_ALPHA_ROUTER_CONVEX_MULTIPLIER": "1.60",
    "POLYMARKET_ALPHA_ROUTER_CORE_MULTIPLIER": "1.10",
    "POLYMARKET_ALPHA_ROUTER_THIN_MULTIPLIER": "0.95",
    "POLYMARKET_ALPHA_ROUTER_EXPLORE_MULTIPLIER": "0.90",
    "POLYMARKET_ALPHA_ROUTER_MAX_MULTIPLIER": "1.45",
    "POLYMARKET_CONVEX_ALPHA_PROFIT_LOCK_RATIO": "0.25",
    "POLYMARKET_CONVEX_ALPHA_RUNNER_GAP": "0.38",
    "POLYMARKET_CASH_BUDGET_CONVEX_ALPHA_PCT": "0.95",
    "POLYMARKET_STRATEGY_LEARNING_ACTIVE": "1",
    "POLYMARKET_STRATEGY_LEARNING_REFRESH_HOURS": "12",
    "POLYMARKET_STRATEGY_LEARNING_SHORT_HOURS": "72",
    "POLYMARKET_STRATEGY_LEARNING_LONG_DAYS": "7",
    "POLYMARKET_STRATEGY_LEARNING_MIN_TRADES": "8",
    "POLYMARKET_STRATEGY_LEARNING_MIN_ENTRY_USDC": "100",
    "POLYMARKET_STRATEGY_LEARNING_PROMOTE_ROI_PCT": "3",
    "POLYMARKET_STRATEGY_LEARNING_PROMOTE_PROFIT_FACTOR": "1.25",
    "POLYMARKET_STRATEGY_LEARNING_DEMOTE_ROI_PCT": "-2",
    "POLYMARKET_STRATEGY_LEARNING_DEMOTE_PROFIT_FACTOR": "0.85",
    "POLYMARKET_STRATEGY_COHORT_RECOVERY_ACTIVE": "1",
    "POLYMARKET_STRATEGY_COHORT_RECOVERY_MULTIPLIER": "0.65",
    "POLYMARKET_STRATEGY_COHORT_RECOVERY_LOOKBACK_HOURS": "72",
    "POLYMARKET_STRATEGY_COHORT_RECOVERY_SHORT_HOURS": "20",
    "POLYMARKET_STRATEGY_COHORT_RECOVERY_MIN_TRADES": "20",
    "POLYMARKET_STRATEGY_COHORT_RECOVERY_MIN_PNL_USDC": "0",
    "POLYMARKET_STRATEGY_COHORT_RECOVERY_MIN_PROFIT_FACTOR": "1.10",
    "POLYMARKET_STRATEGY_COHORT_RECOVERY_SHORT_MIN_PNL_USDC": "0",
    "POLYMARKET_STRATEGY_COHORT_RECOVERY_CACHE_SECONDS": "60",
    "POLYMARKET_WALLET_ADDRESS": "",
    "POLYMARKET_FUNDER_ADDRESS": "",
    "POLYGON_RPC_URL": "",
    "POLYMARKET_SIGNATURE_TYPE": "0",
    "POLYMARKET_MAX_SINGLE_TRADE": "1000",
    "POLYMARKET_MIN_BALANCE_USDC": "100",
    "POLYMARKET_MIN_BALANCE_MATIC": "1",
    "POLYMARKET_COLLATERAL_APPROVAL_USDC": "1000",
    "POLYMARKET_AUTO_WRAP_USDCE_TO_PUSD": "1",
    "POLYMARKET_AUTO_WRAP_BUFFER_USDC": "25",
    "POLYMARKET_AUTO_WRAP_MAX_USDC": "1000",
    "POLYMARKET_AUTO_REDEEM_RESOLVED": "1",
    "POLYMARKET_AUTO_REDEEM_MIN_SIZE": "0.000001",
    "POLYMARKET_AUTO_REDEEM_MAX_POSITIONS": "20",
    "POLYMARKET_MIN_TREND_STRENGTH": "75",
    "POLYMARKET_REQUEST_TIMEOUT": "20",
    "POLYMARKET_POLL_ATTEMPTS": "8",
    "POLYMARKET_POLL_DELAY_SECONDS": "2",
    "POLYMARKET_FOLLOW_EDGE_MIN": "0.06",
    "POLYMARKET_FOLLOW_CONFIDENCE_MIN": "65",
    "POLYMARKET_FOLLOW_REMAINING_PROFIT_MIN": "0.12",
    "POLYMARKET_FOLLOW_MIN_TOTAL_USDC": "1000",
    "POLYMARKET_OBSERVE_EDGE_MIN": "0.02",
    "POLYMARKET_OBSERVE_CONFIDENCE_MIN": "50",
    "POLYMARKET_OBSERVE_REMAINING_PROFIT_MIN": "0.08",
    "POLYMARKET_OBSERVE_MIN_TOTAL_USDC": "250",
    "POLYMARKET_COST_BUFFER": "0.035",
    "POLYMARKET_STRONG_STOP_LOSS_PCT": "0.10",
    "POLYMARKET_MEDIUM_STOP_LOSS_PCT": "0.12",
    "POLYMARKET_BASE_STOP_LOSS_PCT": "0.15",
    "POLYMARKET_NO_FRESH_PROFIT_EXIT_PCT": "0.18",
    "POLYMARKET_NO_FRESH_LOSS_EXIT_PCT": "0.08",
    "POLYMARKET_INSIDER_LOOKBACK_HOURS": "48",
    "POLYMARKET_INSIDER_MAX_TRADES": "50000",
    "POLYMARKET_INSIDER_MIN_GROUP_USDC": "100",
    "POLYMARKET_INSIDER_TOP_GROUPS": "120",
    "POLYMARKET_INSIDER_OUTPUT_LIMIT": "50",
    "POLYMARKET_INSIDER_MIN_REMAINING_MINUTES": "5",
    "POLYMARKET_INSIDER_INCLUDE_EXPIRED": "0",
    "POLYMARKET_INSIDER_GAMMA_LOOKUP": "0",
    "POLYMARKET_INSIDER_EVENT_WINDOW_HOURS": "24",
    "POLYMARKET_INSIDER_FAST_EVENT_WINDOW_MINUTES": "15",
    "POLYMARKET_INSIDER_DIRECTIONAL_CONCENTRATION_MIN": "0.65",
    "POLYMARKET_INSIDER_LOW_HISTORY_MAX_TRADES": "4",
    "POLYMARKET_INSIDER_LOW_HISTORY_MAX_MARKETS": "2",
    "POLYMARKET_INSIDER_ABNORMAL_MIN_USDC": "1000",
    "POLYMARKET_INSIDER_ABNORMAL_MEDIAN_MULTIPLIER": "8",
    "POLYMARKET_INSIDER_COORDINATION_MIN_ADDRESSES": "3",
    "POLYMARKET_INSIDER_COORDINATION_WINDOW_MINUTES": "30",
    "POLYMARKET_INSIDER_PRICE_RANGE_MIN": "0.08",
    "POLYMARKET_INSIDER_PRICE_PUSH_MIN": "0.05",
    "POLYMARKET_INSIDER_COLD_PRIOR_MAX_USDC": "500",
    "POLYMARKET_INSIDER_COLD_RECENT_MIN_USDC": "500",
    "POLYMARKET_INSIDER_AUTO_TRADE": "0",
    "POLYMARKET_INSIDER_AUTO_TRADE_MIN_SCORE": "80",
    "POLYMARKET_INSIDER_AUTO_TRADE_MIN_USDC": "1000",
    "POLYMARKET_INSIDER_AUTO_TRADE_MAX_LATEST_HOURS": "2",
    "POLYMARKET_INSIDER_POSITION_MULTIPLIER": "0.25",
    "POLYMARKET_INSIDER_AUTO_TRADE_WATCH": "0",
    "POLYMARKET_INSIDER_MAX_SLIPPAGE": "0.03",
    "POLYMARKET_INSIDER_MAX_CHASE": "0.03",
    "POLYMARKET_INSIDER_MAX_ENTRY_PRICE": "0.85",
    "POLYMARKET_INSIDER_REQUIRE_LIQUIDITY": "1",
    "POLYMARKET_INSIDER_ALLOW_SELL_SIGNALS": "0",
    "POLYMARKET_INSIDER_AUTO_TRADE_MIN_REMAINING_MINUTES": "30",
    "POLYMARKET_INSIDER_STOP_LOSS_PCT": "0.12",
    "POLYMARKET_INSIDER_TAKE_PROFIT_PCT": "0.20",
    "POLYMARKET_INSIDER_MAX_AUTO_TRADES_PER_RUN": "2",
    "POLYMARKET_INSIDER_ESPORTS_MULTIPLIER": "1.0",
    "POLYMARKET_INSIDER_MLB_MULTIPLIER": "1.0",
    "POLYMARKET_INSIDER_SOCCER_MULTIPLIER": "1.0",
    "POLYMARKET_INSIDER_NHL_MULTIPLIER": "1.0",
    "POLYMARKET_INSIDER_POLITICS_MULTIPLIER": "1.0",
    "POLYMARKET_INSIDER_NBA_MULTIPLIER": "0.35",
    "POLYMARKET_INSIDER_TENNIS_MULTIPLIER": "0.35",
    "POLYMARKET_INSIDER_OTHER_MULTIPLIER": "1.0",
    "POLYMARKET_INSIDER_RISK_MARKET_TYPES": "nba,tennis",
    "POLYMARKET_INSIDER_RISK_MARKET_MIN_SCORE": "100",
    "POLYMARKET_INSIDER_RISK_MARKET_MIN_USDC": "50000",
    "POLYMARKET_INSIDER_RISK_MARKET_MIN_ENTRY_PRICE": "0.55",
    "POLYMARKET_INSIDER_LOW_ENTRY_PRICE_THRESHOLD": "0.45",
    "POLYMARKET_INSIDER_LOW_ENTRY_SIZE_MULTIPLIER": "0.35",
    "POLYMARKET_INSIDER_LOW_ENTRY_REQUIRE_GROUP_USDC": "50000",
    "POLYMARKET_DECISION_LOW_STRUCTURE_CAP_PCT": "1.0",
    "POLYMARKET_DECISION_MEDIUM_STRUCTURE_CAP_PCT": "0.70",
    "POLYMARKET_DECISION_HIGH_STRUCTURE_CAP_PCT": "0.50",
    "POLYMARKET_DECISION_EXTREME_STRUCTURE_CAP_PCT": "0.30",
    "POLYMARKET_DECISION_ALLOW_CONFIRMATION_ADDS": "1",
    "POLYMARKET_DECISION_MIN_TOP_UP_USDC": "100",
    "POLYMARKET_DECISION_PRICE_GEOMETRY_SHADOW": "1",
    "POLYMARKET_DECISION_PRICE_GEOMETRY_ACTIVE": "0",
    "POLYMARKET_DECISION_FEEDBACK_SHADOW": "1",
    "POLYMARKET_DECISION_FEEDBACK_ACTIVE": "0",
    "POLYMARKET_DECISION_FEEDBACK_MIN_SAMPLES": "30",
    "POLYMARKET_FOLLOWABILITY_ACTIVE": "1",
    "POLYMARKET_FOLLOWABILITY_MIN_SAMPLES": "30",
    "POLYMARKET_FOLLOWABILITY_MIN_MULTIPLIER": "0.45",
    "POLYMARKET_FOLLOWABILITY_MAX_MULTIPLIER": "1.25",
    "POLYMARKET_RISK_BUDGET_ACTIVE": "1",
    "POLYMARKET_RISK_BUDGET_BASE_PCT": "0.50",
    "POLYMARKET_RISK_BUDGET_MIN_PCT": "0.20",
    "POLYMARKET_RISK_BUDGET_MAX_PCT": "0.70",
    "POLYMARKET_RISK_BUDGET_DRAWDOWN_ACTIVE": "1",
    "POLYMARKET_RISK_BUDGET_DRAWDOWN_LOOKBACK_HOURS": "30",
    "POLYMARKET_RISK_GOVERNOR_ACTIVE": "1",
    "POLYMARKET_RISK_GOVERNOR_LOOKBACK_HOURS": "24",
    "POLYMARKET_RISK_GOVERNOR_MIN_SAMPLES": "8",
    "POLYMARKET_RISK_GOVERNOR_MIN_FACTOR": "0.55",
    "POLYMARKET_LIFECYCLE_GATE_MODE": "auto",
    "POLYMARKET_LIFECYCLE_GATE_LOOKBACK_HOURS": "72",
    "POLYMARKET_LIFECYCLE_GATE_MIN_TRADES": "30",
    "POLYMARKET_LIFECYCLE_GATE_MIN_NET_PNL_USDC": "0",
    "POLYMARKET_LIFECYCLE_GATE_MAX_SINGLE_LOSS_USDC": "1000",
    "POLYMARKET_LIFECYCLE_GATE_MAX_TOP10_LOSS_SHARE": "0.55",
    "POLYMARKET_LIFECYCLE_GATE_CHECK_FALSE_STOP_RECOVERY": "0",
    "POLYMARKET_LIFECYCLE_GATE_MIN_FALSE_STOP_RECOVERY": "0.35",
    "POLYMARKET_LIFECYCLE_GATE_RECOVERY_HOURS": "6",
    "POLYMARKET_LIFECYCLE_GATE_CACHE_SECONDS": "600",
    "POLYMARKET_TOPOLOGY_LOSS_BUDGET_ACTIVE": "1",
    "POLYMARKET_TOPOLOGY_LOSS_BUDGET_PCT": "0.50",
    "POLYMARKET_TOPOLOGY_UNKNOWN_LOSS_BUDGET_PCT": "0.55",
}
TRADING_BOOL_KEYS = {
    "POLYMARKET_DRY_RUN",
    "POLYMARKET_LIVE_TRADING_ENABLED",
    "POLYMARKET_DRY_RUN_PERSIST",
    "POLYMARKET_ACCOUNT_RISK_STATE_ACTIVE",
    "POLYMARKET_ACCOUNT_REGIME_KERNEL_ACTIVE",
    "POLYMARKET_ALPHA_ROUTER_ACTIVE",
    "POLYMARKET_STRATEGY_LEARNING_ACTIVE",
    "POLYMARKET_INSIDER_INCLUDE_EXPIRED",
    "POLYMARKET_INSIDER_GAMMA_LOOKUP",
    "POLYMARKET_INSIDER_AUTO_TRADE",
    "POLYMARKET_INSIDER_AUTO_TRADE_WATCH",
    "POLYMARKET_INSIDER_REQUIRE_LIQUIDITY",
    "POLYMARKET_INSIDER_ALLOW_SELL_SIGNALS",
    "POLYMARKET_DECISION_ALLOW_CONFIRMATION_ADDS",
    "POLYMARKET_DECISION_PRICE_GEOMETRY_SHADOW",
    "POLYMARKET_DECISION_PRICE_GEOMETRY_ACTIVE",
    "POLYMARKET_DECISION_FEEDBACK_SHADOW",
    "POLYMARKET_DECISION_FEEDBACK_ACTIVE",
    "POLYMARKET_FOLLOWABILITY_ACTIVE",
    "POLYMARKET_RISK_BUDGET_ACTIVE",
    "POLYMARKET_RISK_BUDGET_DRAWDOWN_ACTIVE",
    "POLYMARKET_RISK_GOVERNOR_ACTIVE",
    "POLYMARKET_STRATEGY_COHORT_RECOVERY_ACTIVE",
    "POLYMARKET_LIFECYCLE_GATE_CHECK_FALSE_STOP_RECOVERY",
    "POLYMARKET_TOPOLOGY_LOSS_BUDGET_ACTIVE",
}
TRADING_INT_KEYS = {
    "POLYMARKET_SIGNATURE_TYPE",
    "POLYMARKET_REQUEST_TIMEOUT",
    "POLYMARKET_POLL_ATTEMPTS",
    "POLYMARKET_POLL_DELAY_SECONDS",
    "POLYMARKET_DRY_RUN_LEDGER_RETENTION_DAYS",
    "POLYMARKET_INSIDER_LOOKBACK_HOURS",
    "POLYMARKET_INSIDER_MAX_TRADES",
    "POLYMARKET_INSIDER_TOP_GROUPS",
    "POLYMARKET_INSIDER_OUTPUT_LIMIT",
    "POLYMARKET_INSIDER_MIN_REMAINING_MINUTES",
    "POLYMARKET_INSIDER_FAST_EVENT_WINDOW_MINUTES",
    "POLYMARKET_INSIDER_LOW_HISTORY_MAX_TRADES",
    "POLYMARKET_INSIDER_LOW_HISTORY_MAX_MARKETS",
    "POLYMARKET_INSIDER_COORDINATION_MIN_ADDRESSES",
    "POLYMARKET_INSIDER_COORDINATION_WINDOW_MINUTES",
    "POLYMARKET_INSIDER_AUTO_TRADE_MIN_SCORE",
    "POLYMARKET_INSIDER_AUTO_TRADE_MIN_REMAINING_MINUTES",
    "POLYMARKET_INSIDER_MAX_AUTO_TRADES_PER_RUN",
    "POLYMARKET_INSIDER_RISK_MARKET_MIN_SCORE",
    "POLYMARKET_DECISION_FEEDBACK_MIN_SAMPLES",
    "POLYMARKET_FOLLOWABILITY_MIN_SAMPLES",
    "POLYMARKET_RISK_BUDGET_DRAWDOWN_LOOKBACK_HOURS",
    "POLYMARKET_RISK_GOVERNOR_MIN_SAMPLES",
    "POLYMARKET_STRATEGY_COHORT_RECOVERY_MIN_TRADES",
    "POLYMARKET_STRATEGY_LEARNING_MIN_TRADES",
    "POLYMARKET_STRATEGY_COHORT_RECOVERY_CACHE_SECONDS",
    "POLYMARKET_LIFECYCLE_GATE_MIN_TRADES",
    "POLYMARKET_LIFECYCLE_GATE_CACHE_SECONDS",
}
TRADING_FLOAT_KEYS = {
    "POLYMARKET_MAX_SINGLE_TRADE",
    "POLYMARKET_DRY_RUN_INITIAL_BALANCE",
    "POLYMARKET_LIVE_INITIAL_BALANCE",
    "POLYMARKET_ACCOUNT_PROFIT_LOCK_RATIO",
    "POLYMARKET_ACCOUNT_PROTECT_DRAWDOWN_PCT",
    "POLYMARKET_ACCOUNT_RECOVERY_DRAWDOWN_PCT",
    "POLYMARKET_ACCOUNT_ATTACK_MULTIPLIER",
    "POLYMARKET_ACCOUNT_NORMAL_MULTIPLIER",
    "POLYMARKET_ACCOUNT_PROTECT_MULTIPLIER",
    "POLYMARKET_ACCOUNT_RECOVERY_MULTIPLIER",
    "POLYMARKET_ACCOUNT_REGIME_COHORT_ATTACK_MULTIPLIER",
    "POLYMARKET_ACCOUNT_REGIME_COHORT_NORMAL_MULTIPLIER",
    "POLYMARKET_ACCOUNT_REGIME_COHORT_PROTECT_MULTIPLIER",
    "POLYMARKET_ACCOUNT_REGIME_COHORT_RECOVERY_MULTIPLIER",
    "POLYMARKET_ALPHA_ROUTER_ALPHA_MAX_MULTIPLIER",
    "POLYMARKET_ALPHA_ROUTER_CONVEX_MULTIPLIER",
    "POLYMARKET_ALPHA_ROUTER_CORE_MULTIPLIER",
    "POLYMARKET_ALPHA_ROUTER_THIN_MULTIPLIER",
    "POLYMARKET_ALPHA_ROUTER_EXPLORE_MULTIPLIER",
    "POLYMARKET_ALPHA_ROUTER_MAX_MULTIPLIER",
    "POLYMARKET_CONVEX_ALPHA_PROFIT_LOCK_RATIO",
    "POLYMARKET_CONVEX_ALPHA_RUNNER_GAP",
    "POLYMARKET_CASH_BUDGET_CONVEX_ALPHA_PCT",
    "POLYMARKET_STRATEGY_LEARNING_REFRESH_HOURS",
    "POLYMARKET_STRATEGY_LEARNING_SHORT_HOURS",
    "POLYMARKET_STRATEGY_LEARNING_LONG_DAYS",
    "POLYMARKET_STRATEGY_LEARNING_MIN_ENTRY_USDC",
    "POLYMARKET_STRATEGY_LEARNING_PROMOTE_ROI_PCT",
    "POLYMARKET_STRATEGY_LEARNING_PROMOTE_PROFIT_FACTOR",
    "POLYMARKET_STRATEGY_LEARNING_DEMOTE_ROI_PCT",
    "POLYMARKET_STRATEGY_LEARNING_DEMOTE_PROFIT_FACTOR",
    "POLYMARKET_STRATEGY_COHORT_RECOVERY_MULTIPLIER",
    "POLYMARKET_STRATEGY_COHORT_RECOVERY_LOOKBACK_HOURS",
    "POLYMARKET_STRATEGY_COHORT_RECOVERY_SHORT_HOURS",
    "POLYMARKET_STRATEGY_COHORT_RECOVERY_MIN_PNL_USDC",
    "POLYMARKET_STRATEGY_COHORT_RECOVERY_MIN_PROFIT_FACTOR",
    "POLYMARKET_STRATEGY_COHORT_RECOVERY_SHORT_MIN_PNL_USDC",
    "POLYMARKET_MIN_BALANCE_USDC",
    "POLYMARKET_MIN_BALANCE_MATIC",
    "POLYMARKET_COLLATERAL_APPROVAL_USDC",
    "POLYMARKET_AUTO_WRAP_BUFFER_USDC",
    "POLYMARKET_AUTO_WRAP_MAX_USDC",
    "POLYMARKET_AUTO_REDEEM_MIN_SIZE",
    "POLYMARKET_MIN_TREND_STRENGTH",
    "POLYMARKET_FOLLOW_EDGE_MIN",
    "POLYMARKET_FOLLOW_CONFIDENCE_MIN",
    "POLYMARKET_FOLLOW_REMAINING_PROFIT_MIN",
    "POLYMARKET_FOLLOW_MIN_TOTAL_USDC",
    "POLYMARKET_OBSERVE_EDGE_MIN",
    "POLYMARKET_OBSERVE_CONFIDENCE_MIN",
    "POLYMARKET_OBSERVE_REMAINING_PROFIT_MIN",
    "POLYMARKET_OBSERVE_MIN_TOTAL_USDC",
    "POLYMARKET_COST_BUFFER",
    "POLYMARKET_INSIDER_MIN_GROUP_USDC",
    "POLYMARKET_INSIDER_EVENT_WINDOW_HOURS",
    "POLYMARKET_INSIDER_ABNORMAL_MIN_USDC",
    "POLYMARKET_INSIDER_ABNORMAL_MEDIAN_MULTIPLIER",
    "POLYMARKET_INSIDER_COLD_PRIOR_MAX_USDC",
    "POLYMARKET_INSIDER_COLD_RECENT_MIN_USDC",
    "POLYMARKET_INSIDER_AUTO_TRADE_MIN_USDC",
    "POLYMARKET_INSIDER_AUTO_TRADE_MAX_LATEST_HOURS",
    "POLYMARKET_INSIDER_POSITION_MULTIPLIER",
    "POLYMARKET_INSIDER_MAX_SLIPPAGE",
    "POLYMARKET_INSIDER_MAX_CHASE",
    "POLYMARKET_INSIDER_MAX_ENTRY_PRICE",
    "POLYMARKET_INSIDER_STOP_LOSS_PCT",
    "POLYMARKET_INSIDER_TAKE_PROFIT_PCT",
    "POLYMARKET_INSIDER_ESPORTS_MULTIPLIER",
    "POLYMARKET_INSIDER_MLB_MULTIPLIER",
    "POLYMARKET_INSIDER_SOCCER_MULTIPLIER",
    "POLYMARKET_INSIDER_NHL_MULTIPLIER",
    "POLYMARKET_INSIDER_POLITICS_MULTIPLIER",
    "POLYMARKET_INSIDER_NBA_MULTIPLIER",
    "POLYMARKET_INSIDER_TENNIS_MULTIPLIER",
    "POLYMARKET_INSIDER_OTHER_MULTIPLIER",
    "POLYMARKET_INSIDER_RISK_MARKET_MIN_USDC",
    "POLYMARKET_INSIDER_RISK_MARKET_MIN_ENTRY_PRICE",
    "POLYMARKET_INSIDER_LOW_ENTRY_PRICE_THRESHOLD",
    "POLYMARKET_INSIDER_LOW_ENTRY_SIZE_MULTIPLIER",
    "POLYMARKET_INSIDER_LOW_ENTRY_REQUIRE_GROUP_USDC",
    "POLYMARKET_DECISION_LOW_STRUCTURE_CAP_PCT",
    "POLYMARKET_DECISION_MEDIUM_STRUCTURE_CAP_PCT",
    "POLYMARKET_DECISION_HIGH_STRUCTURE_CAP_PCT",
    "POLYMARKET_DECISION_EXTREME_STRUCTURE_CAP_PCT",
    "POLYMARKET_DECISION_MIN_TOP_UP_USDC",
    "POLYMARKET_FOLLOWABILITY_MIN_MULTIPLIER",
    "POLYMARKET_FOLLOWABILITY_MAX_MULTIPLIER",
    "POLYMARKET_RISK_BUDGET_BASE_PCT",
    "POLYMARKET_RISK_BUDGET_MIN_PCT",
    "POLYMARKET_RISK_BUDGET_MAX_PCT",
    "POLYMARKET_RISK_GOVERNOR_LOOKBACK_HOURS",
    "POLYMARKET_RISK_GOVERNOR_MIN_FACTOR",
    "POLYMARKET_LIFECYCLE_GATE_LOOKBACK_HOURS",
    "POLYMARKET_LIFECYCLE_GATE_MIN_NET_PNL_USDC",
    "POLYMARKET_LIFECYCLE_GATE_MAX_SINGLE_LOSS_USDC",
    "POLYMARKET_LIFECYCLE_GATE_RECOVERY_HOURS",
    "POLYMARKET_TOPOLOGY_LOSS_BUDGET_PCT",
    "POLYMARKET_TOPOLOGY_UNKNOWN_LOSS_BUDGET_PCT",
}
TRADING_RATIO_KEYS = {
    "POLYMARKET_FOLLOW_EDGE_MIN",
    "POLYMARKET_FOLLOW_REMAINING_PROFIT_MIN",
    "POLYMARKET_OBSERVE_EDGE_MIN",
    "POLYMARKET_OBSERVE_REMAINING_PROFIT_MIN",
    "POLYMARKET_COST_BUFFER",
    "POLYMARKET_ACCOUNT_PROFIT_LOCK_RATIO",
    "POLYMARKET_ACCOUNT_PROTECT_DRAWDOWN_PCT",
    "POLYMARKET_ACCOUNT_RECOVERY_DRAWDOWN_PCT",
    "POLYMARKET_ACCOUNT_ATTACK_MULTIPLIER",
    "POLYMARKET_ACCOUNT_NORMAL_MULTIPLIER",
    "POLYMARKET_ACCOUNT_PROTECT_MULTIPLIER",
    "POLYMARKET_ACCOUNT_RECOVERY_MULTIPLIER",
    "POLYMARKET_ACCOUNT_REGIME_COHORT_ATTACK_MULTIPLIER",
    "POLYMARKET_ACCOUNT_REGIME_COHORT_NORMAL_MULTIPLIER",
    "POLYMARKET_ACCOUNT_REGIME_COHORT_PROTECT_MULTIPLIER",
    "POLYMARKET_ACCOUNT_REGIME_COHORT_RECOVERY_MULTIPLIER",
    "POLYMARKET_CONVEX_ALPHA_PROFIT_LOCK_RATIO",
    "POLYMARKET_CONVEX_ALPHA_RUNNER_GAP",
    "POLYMARKET_CASH_BUDGET_CONVEX_ALPHA_PCT",
    "POLYMARKET_STRATEGY_LEARNING_REFRESH_HOURS",
    "POLYMARKET_STRATEGY_LEARNING_SHORT_HOURS",
    "POLYMARKET_STRATEGY_LEARNING_LONG_DAYS",
    "POLYMARKET_STRATEGY_COHORT_RECOVERY_MULTIPLIER",
    "POLYMARKET_STRONG_STOP_LOSS_PCT",
    "POLYMARKET_MEDIUM_STOP_LOSS_PCT",
    "POLYMARKET_BASE_STOP_LOSS_PCT",
    "POLYMARKET_NO_FRESH_PROFIT_EXIT_PCT",
    "POLYMARKET_NO_FRESH_LOSS_EXIT_PCT",
    "POLYMARKET_INSIDER_DIRECTIONAL_CONCENTRATION_MIN",
    "POLYMARKET_INSIDER_PRICE_RANGE_MIN",
    "POLYMARKET_INSIDER_PRICE_PUSH_MIN",
    "POLYMARKET_INSIDER_POSITION_MULTIPLIER",
    "POLYMARKET_INSIDER_MAX_SLIPPAGE",
    "POLYMARKET_INSIDER_MAX_CHASE",
    "POLYMARKET_INSIDER_STOP_LOSS_PCT",
    "POLYMARKET_INSIDER_TAKE_PROFIT_PCT",
    "POLYMARKET_INSIDER_ESPORTS_MULTIPLIER",
    "POLYMARKET_INSIDER_MLB_MULTIPLIER",
    "POLYMARKET_INSIDER_SOCCER_MULTIPLIER",
    "POLYMARKET_INSIDER_NHL_MULTIPLIER",
    "POLYMARKET_INSIDER_POLITICS_MULTIPLIER",
    "POLYMARKET_INSIDER_NBA_MULTIPLIER",
    "POLYMARKET_INSIDER_TENNIS_MULTIPLIER",
    "POLYMARKET_INSIDER_OTHER_MULTIPLIER",
    "POLYMARKET_INSIDER_LOW_ENTRY_SIZE_MULTIPLIER",
    "POLYMARKET_DECISION_LOW_STRUCTURE_CAP_PCT",
    "POLYMARKET_DECISION_MEDIUM_STRUCTURE_CAP_PCT",
    "POLYMARKET_DECISION_HIGH_STRUCTURE_CAP_PCT",
    "POLYMARKET_DECISION_EXTREME_STRUCTURE_CAP_PCT",
    "POLYMARKET_FOLLOWABILITY_MIN_MULTIPLIER",
    "POLYMARKET_FOLLOWABILITY_MAX_MULTIPLIER",
    "POLYMARKET_RISK_BUDGET_BASE_PCT",
    "POLYMARKET_RISK_BUDGET_MIN_PCT",
    "POLYMARKET_RISK_BUDGET_MAX_PCT",
    "POLYMARKET_RISK_GOVERNOR_MIN_FACTOR",
    "POLYMARKET_LIFECYCLE_GATE_MAX_TOP10_LOSS_SHARE",
    "POLYMARKET_LIFECYCLE_GATE_MIN_FALSE_STOP_RECOVERY",
    "POLYMARKET_TOPOLOGY_LOSS_BUDGET_PCT",
    "POLYMARKET_TOPOLOGY_UNKNOWN_LOSS_BUDGET_PCT",
}
TRADING_SCORE_KEYS = {
    "POLYMARKET_FOLLOW_CONFIDENCE_MIN",
    "POLYMARKET_OBSERVE_CONFIDENCE_MIN",
    "POLYMARKET_MIN_TREND_STRENGTH",
}
TRADING_SECRET_KEYS = {
    "POLYMARKET_WALLET_MNEMONIC",
    "POLYMARKET_CLOB_API_KEY",
    "POLYMARKET_CLOB_API_SECRET",
    "POLYMARKET_CLOB_API_PASSPHRASE",
}
TRADING_MANAGED_KEYS = list(TRADING_SETTINGS_DEFAULTS.keys()) + sorted(TRADING_SECRET_KEYS)
LIVE_REQUIRED_KEYS = ["POLYMARKET_WALLET_ADDRESS", "POLYMARKET_FUNDER_ADDRESS", "POLYGON_RPC_URL"]
LIVE_CONFIRMATION_PHRASE = "ENABLE LIVE TRADING"
LIVE_LIQUIDATION_PHRASE = "LIQUIDATE LIVE POSITIONS"
DATA_API = "https://data-api.polymarket.com"


def decode_env_value(value: str) -> str:
    value = value.strip()
    if not value:
        return ""
    try:
        parts = shlex.split(value, comments=False, posix=True)
        if len(parts) == 1:
            return parts[0]
    except ValueError:
        pass
    return value


def encode_env_value(value: str) -> str:
    value = str(value)
    if value == "":
        return ""
    if re.search(r"\s|#|'|\"|\\", value):
        return "'" + value.replace("'", "'\"'\"'") + "'"
    return value


def parse_env_lines(lines: List[str]) -> Dict[str, str]:
    values: Dict[str, str] = {}
    for line in lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        values[key.strip()] = decode_env_value(value)
    return values


def normalize_secret_phrase(value: str) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    words: List[str] = []
    for token in re.split(r"\s+", text):
        cleaned = re.sub(r"^[\"']?\d+[\.\):�G-]*", "", token).strip("\"'.,:;()[]{} ")
        if cleaned:
            words.append(cleaned)
    return " ".join(words)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def latest_glob(data_dir: str, prefix: str, suffix: str) -> Optional[str]:
    if not os.path.isdir(data_dir):
        return None
    matches = []
    for name in os.listdir(data_dir):
        if name.startswith(prefix) and name.endswith(suffix):
            matches.append(os.path.join(data_dir, name))
    if not matches:
        return None
    matches.sort(key=os.path.getmtime, reverse=True)
    return matches[0]


def load_json_if_exists(path: Optional[str]) -> Optional[Dict]:
    if not path or not os.path.exists(path):
        return None
    last_error: Optional[Exception] = None
    for attempt in range(3):
        try:
            with open(path, "r", encoding="utf-8") as handle:
                return json.load(handle)
        except json.JSONDecodeError as exc:
            last_error = exc
            time.sleep(0.05 * (attempt + 1))
    raise last_error or RuntimeError(f"failed to load json: {path}")


def load_text_if_exists(path: Optional[str]) -> str:
    if not path or not os.path.exists(path):
        return ""
    with open(path, "r", encoding="utf-8") as handle:
        return handle.read()


def short_path(path: Optional[str], project_root: str) -> str:
    if not path:
        return ""
    try:
        return os.path.relpath(path, project_root).replace("\\", "/")
    except ValueError:
        return path


def shutil_which(name: str) -> Optional[str]:
    for folder in os.environ.get("PATH", "").split(os.pathsep):
        candidate = os.path.join(folder, name)
        if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    return None


class DashboardDataLoader:
    def __init__(self, project_root: str):
        self.project_root = project_root
        self.data_dir = os.path.join(project_root, "data")
        self.logs_dir = os.path.join(self.data_dir, "logs")
        self.env_path = self._env_path()
        self.follow_edge_model = FollowEdgeModel()
        self._live_positions_cache: Optional[Dict] = None
        self._live_positions_cache_at = 0.0
        self._live_positions_lock = threading.Lock()

    def _artifact_info(self, path: Optional[str]) -> Dict:
        if not path or not os.path.exists(path):
            return {
                "name": "",
                "path": "",
                "exists": False,
                "modified_at": "",
                "age_minutes": None,
                "size_bytes": 0,
                "download_url": "",
            }

        modified_ts = os.path.getmtime(path)
        modified_at = datetime.fromtimestamp(modified_ts, tz=timezone.utc).isoformat()
        age_minutes = round((datetime.now(timezone.utc).timestamp() - modified_ts) / 60.0, 2)
        basename = os.path.basename(path)
        return {
            "name": basename,
            "path": short_path(path, self.project_root),
            "exists": True,
            "modified_at": modified_at,
            "age_minutes": age_minutes,
            "size_bytes": os.path.getsize(path),
            "download_url": f"/artifacts/{urllib.parse.quote(basename)}",
        }

    def _cache_freshness(self) -> Dict:
        cache_path = os.getenv(
            "POLYMARKET_CACHE_DB",
            os.path.join(self.data_dir, "cache", "polymarket_cache.sqlite"),
        )
        if not os.path.exists(cache_path):
            return {"exists": False, "path": short_path(cache_path, self.project_root), "tables": {}}

        modified_ts = os.path.getmtime(cache_path)
        return {
            "exists": True,
            "path": short_path(cache_path, self.project_root),
            "size_bytes": os.path.getsize(cache_path),
            "modified_at": datetime.fromtimestamp(modified_ts, tz=timezone.utc).isoformat(),
            "age_minutes": round((time.time() - modified_ts) / 60.0, 2),
            "tables": {},
            "note": "interactive status uses file freshness; table statistics are omitted to avoid scanning the live cache",
        }

    @staticmethod
    def _format_score(value) -> float:
        return round(safe_float(value), 2)

    @staticmethod
    def _format_age_seconds(value) -> str:
        seconds = safe_int(value)
        if seconds <= 0:
            return ""
        if seconds < 60:
            return f"{seconds}s"
        if seconds < 3600:
            return f"{round(seconds / 60)}m"
        return f"{seconds / 3600:.1f}h"

    def _candidate_rows(self, payload: Optional[Dict]) -> List[Dict]:
        return list(payload.get("candidates", [])) if payload else []

    def _watchlist_rows(self, payload: Optional[Dict]) -> List[Dict]:
        return load_watchlist_rows(payload)

    def _summarize_themes(self, watchlist_rows: List[Dict]) -> List[Dict]:
        counts = Counter()
        for row in watchlist_rows:
            theme = (
                row.get("primary_theme")
                or row.get("style_profile", {}).get("primary_theme")
                or "General"
            )
            counts[theme] += 1
        return [{"theme": theme, "count": count} for theme, count in counts.most_common()]

    def _summarize_active_markets(self, actions: List[Dict]) -> List[Dict]:
        buckets: Dict[str, Dict] = {}
        for action in actions:
            market = action.get("market") or "Unknown market"
            bucket = buckets.setdefault(
                market,
                {
                    "market": market,
                    "theme": action.get("market_theme") or action.get("primary_theme") or "General",
                    "actions": 0,
                    "total_usdc": 0.0,
                    "buy_actions": 0,
                    "sell_actions": 0,
                },
            )
            bucket["actions"] += 1
            bucket["total_usdc"] = round(bucket["total_usdc"] + safe_float(action.get("usdc_size")), 2)
            side = (action.get("side") or action.get("direction") or "UNKNOWN").upper()
            if side == "BUY":
                bucket["buy_actions"] += 1
            if side == "SELL":
                bucket["sell_actions"] += 1
        rows = list(buckets.values())
        rows.sort(key=lambda item: (item["actions"], item["total_usdc"]), reverse=True)
        return rows[:8]

    def _summarize_watchlist(self, watchlist_rows: List[Dict]) -> List[Dict]:
        rows = []
        for row in watchlist_rows:
            stats = row.get("stats", {})
            style = row.get("style_profile", {})
            address = row.get("address", "")
            rows.append(
                {
                    "rank": safe_int(row.get("watch_rank") or row.get("rank")),
                    "address": address,
                    "address_short": f"{address[:10]}...{address[-6:]}" if address else "n/a",
                    "primary_theme": row.get("primary_theme") or style.get("primary_theme") or "General",
                    "style_tags": row.get("style_tags") or style.get("style_tags", []),
                    "tracking_priority": self._format_score(row.get("tracking_priority")),
                    "total_score": self._format_score(row.get("total_score")),
                    "quality_score": self._format_score(row.get("quality_score")),
                    "confidence_score": self._format_score(row.get("confidence_score")),
                    "tier": row.get("tier", ""),
                    "total_trades": safe_int(stats.get("total_trades")),
                    "unique_markets": safe_int(stats.get("unique_markets")),
                    "recent_trade_count_7d": safe_int(stats.get("recent_trade_count_7d")),
                    "pnl_rate": self._format_score(stats.get("pnl_rate")),
                    "top_markets": stats.get("top_markets", [])[:3],
                }
            )
        rows.sort(key=lambda item: item["rank"] or 9999)
        return rows

    def _summarize_actions(self, actions: List[Dict]) -> List[Dict]:
        rows = []
        for action in actions[:180]:
            rows.append(
                {
                    "address_short": action.get("address_short") or "n/a",
                    "watch_rank": safe_int(action.get("watch_rank")),
                    "primary_theme": action.get("primary_theme") or "General",
                    "market_theme": action.get("market_theme") or "General",
                    "market": action.get("market") or "Unknown market",
                    "outcome": str(action.get("outcome") or ""),
                    "side": (action.get("side") or action.get("direction") or "UNKNOWN").upper(),
                    "price": self._format_score(action.get("price")),
                    "usdc_size": self._format_score(action.get("usdc_size")),
                    "hours_ago": self._format_score(action.get("hours_ago")),
                    "timestamp_text": action.get("timestamp_text") or "",
                    "action_strength": self._format_score(action.get("action_strength")),
                }
            )
        return rows

    def _parse_trend_report(self, report_text: str, path: Optional[str]) -> Dict:
        signals = []
        if report_text:
            lines = report_text.splitlines()
            in_signals = False
            current = None
            collecting_actions = False
            for line in lines:
                if line.startswith("## Signals"):
                    in_signals = True
                    continue
                if in_signals and line.startswith("## Open Position Monitoring"):
                    if current:
                        signals.append(current)
                    break
                if not in_signals:
                    continue
                if line.startswith("### "):
                    if current:
                        signals.append(current)
                    title = line[4:].strip()
                    market, decision = title.rsplit(" | ", 1) if " | " in title else (title, "unknown")
                    market = self._strip_report_index(market)
                    current = {"title": title, "market": market, "decision": decision, "facts": {}, "recent_actions": []}
                    collecting_actions = False
                    continue
                if not current:
                    continue
                if line.strip() == "Recent actions:":
                    collecting_actions = True
                    continue
                if collecting_actions:
                    if line.startswith("- "):
                        current["recent_actions"].append(line[2:].strip())
                    continue
                if line.startswith("- ") and ": " in line:
                    key, value = line[2:].split(": ", 1)
                    current["facts"][key.strip()] = value.strip()
            if current and (not signals or signals[-1] is not current):
                signals.append(current)
        return {
            "artifact": self._artifact_info(path),
            "signals": signals,
            "raw_excerpt": report_text.splitlines()[:80],
        }

    def _parse_rule_review_report(self, report_text: str, path: Optional[str]) -> Dict:
        candidates = []
        if report_text:
            lines = report_text.splitlines()
            current = None
            for line in lines:
                if line.startswith("## "):
                    if current:
                        candidates.append(current)
                    title = line[3:].strip()
                    label, decision = title.rsplit(" | ", 1) if " | " in title else (title, "unknown")
                    label = self._strip_report_index(label)
                    current = {"title": title, "label": label, "decision": decision, "facts": {}}
                    continue
                if current and line.startswith("- ") and ": " in line:
                    key, value = line[2:].split(": ", 1)
                    current["facts"][key.strip()] = value.strip()
            if current:
                candidates.append(current)
        return {
            "artifact": self._artifact_info(path),
            "candidates": candidates,
            "raw_excerpt": report_text.splitlines()[:80],
        }

    @staticmethod
    def _run_systemctl(unit: str, properties: List[str]) -> Dict[str, str]:
        if not shutil_which("systemctl"):
            return {"available": "false"}
        proc = subprocess.run(
            ["systemctl", "show", unit, "--no-pager", "--property", ",".join(properties)],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            return {"available": "false", "error": proc.stderr.strip() or proc.stdout.strip()}
        values = {}
        for line in proc.stdout.splitlines():
            if "=" not in line:
                continue
            key, value = line.split("=", 1)
            values[key] = value
        values["available"] = "true"
        return values

    @staticmethod
    def _run_systemctl_many(units: List[str], properties: List[str]) -> Dict[str, Dict[str, str]]:
        if not shutil_which("systemctl") or not units:
            return {}
        proc = subprocess.run(
            ["systemctl", "show", *units, "--no-pager", "--property", ",".join(["Id", *properties])],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            return {}
        values_by_unit: Dict[str, Dict[str, str]] = {}
        values: Dict[str, str] = {}
        for line in [*proc.stdout.splitlines(), ""]:
            if not line:
                unit_id = values.get("Id")
                if unit_id:
                    values["available"] = "true"
                    values_by_unit[unit_id] = values
                values = {}
                continue
            if "=" in line:
                key, value = line.split("=", 1)
                values[key] = value
        return values_by_unit

    def _scheduler_rows(self) -> List[Dict]:
        unit_rows = self._run_systemctl_many(
            [unit for task in SCHEDULED_TASKS for unit in (task["timer"], task["service"])],
            ["ActiveState", "SubState", "Result", "NextElapseUSecRealtime", "LastTriggerUSec", "ExecMainStatus", "StateChangeTimestamp"],
        )
        rows = []
        for task in SCHEDULED_TASKS:
            timer_info = unit_rows.get(task["timer"], {"available": "false"})
            service_info = unit_rows.get(task["service"], {"available": "false"})
            rows.append(
                {
                    "key": task["key"],
                    "label": task["label"],
                    "timer": task["timer"],
                    "service": task["service"],
                    "timer_state": timer_info.get("ActiveState", "unknown"),
                    "next_run": timer_info.get("NextElapseUSecRealtime", ""),
                    "last_trigger": timer_info.get("LastTriggerUSec", ""),
                    "service_state": service_info.get("ActiveState", "unknown"),
                    "service_result": service_info.get("Result", "unknown"),
                    "exit_status": service_info.get("ExecMainStatus", ""),
                }
            )
        return rows

    def _env_path(self) -> str:
        candidates = [
            os.path.join(os.path.dirname(self.project_root), "shared", "polymarket-smart-money.env"),
            os.path.join(os.path.dirname(os.path.dirname(self.project_root)), "shared", "polymarket-smart-money.env"),
        ]
        for path in candidates:
            if os.path.exists(path):
                return path
        return candidates[0]

    def _read_env_config(self) -> Tuple[List[str], Dict[str, str]]:
        try:
            with open(self.env_path, "r", encoding="utf-8") as handle:
                lines = handle.read().splitlines()
        except FileNotFoundError:
            lines = []
        return lines, parse_env_lines(lines)

    def _write_env_updates(self, updates: Dict[str, str], remove_keys: Optional[set] = None) -> None:
        remove_keys = remove_keys or set()
        lines, _ = self._read_env_config()
        written = set()
        output_lines: List[str] = []
        for line in lines:
            stripped = line.strip()
            if not stripped or stripped.startswith("#") or "=" not in stripped:
                output_lines.append(line)
                continue
            key = stripped.split("=", 1)[0].strip()
            if key in remove_keys:
                output_lines.append(f"# {key}=<cleared by dashboard>")
                written.add(key)
                continue
            if key in updates:
                output_lines.append(f"{key}={encode_env_value(updates[key])}")
                written.add(key)
            else:
                output_lines.append(line)
        for key in TRADING_MANAGED_KEYS:
            if key in updates and key not in written:
                output_lines.append(f"{key}={encode_env_value(updates[key])}")

        os.makedirs(os.path.dirname(self.env_path), exist_ok=True)
        tmp_path = self.env_path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as handle:
            handle.write("\n".join(output_lines).rstrip() + "\n")
        os.chmod(tmp_path, 0o600)
        os.replace(tmp_path, self.env_path)

        for key, value in updates.items():
            os.environ[key] = value
        for key in remove_keys:
            os.environ.pop(key, None)

    def _live_blockers(self, values: Dict[str, str]) -> List[str]:
        blockers = []
        if values.get("POLYMARKET_DRY_RUN", "1") != "0":
            return blockers
        for key in LIVE_REQUIRED_KEYS:
            if not values.get(key, "").strip():
                blockers.append(f"{key} is required for live trading")
        if not values.get("POLYMARKET_WALLET_MNEMONIC", "").strip():
            blockers.append("POLYMARKET_WALLET_MNEMONIC is required for live trading")
        clob_keys = [
            "POLYMARKET_CLOB_API_KEY",
            "POLYMARKET_CLOB_API_SECRET",
            "POLYMARKET_CLOB_API_PASSPHRASE",
        ]
        configured_clob_keys = [key for key in clob_keys if values.get(key, "").strip()]
        if configured_clob_keys and len(configured_clob_keys) != len(clob_keys):
            blockers.append("CLOB API credentials must be configured as key, secret, and passphrase together")
        if not configured_clob_keys:
            blockers.append("CLOB API credentials are required for live trading on this VPS")
        try:
            max_single = float(values.get("POLYMARKET_MAX_SINGLE_TRADE", "0") or 0)
            if max_single <= 0:
                blockers.append("single-trade cap must be greater than zero")
        except ValueError:
            blockers.append("single-trade cap must be numeric")
        return blockers

    def load_system_control(self) -> Dict:
        state = load_control_state(self.project_root, "data")
        trade_state = load_json_if_exists(os.path.join(self.data_dir, "trade-state.json")) or {}
        settings = self.load_trading_settings()
        position_container = "open_positions" if settings.get("mode") == "live" else "simulation_open_positions"
        open_positions = [
            item for item in trade_state.get(position_container, [])
            if isinstance(item, dict) and str(item.get("status") or "open").lower() == "open"
        ]
        state["open_positions"] = len(open_positions)
        state["can_resume"] = bool(state.get("paused"))
        state["can_pause"] = not bool(state.get("paused"))
        return state

    def _run_systemctl_action(self, args: List[str], timeout_seconds: int = 180) -> Dict:
        if not shutil_which("systemctl"):
            return {"success": False, "command": args, "error": "systemctl unavailable"}
        proc = subprocess.run(
            ["systemctl", *args],
            capture_output=True,
            text=True,
            timeout=timeout_seconds,
            check=False,
        )
        return {
            "success": proc.returncode == 0,
            "command": ["systemctl", *args],
            "returncode": proc.returncode,
            "stdout": proc.stdout.strip(),
            "stderr": proc.stderr.strip(),
        }

    def _enable_runtime_timers(self) -> List[Dict]:
        timers = [
            "polymarket-smart-money-global-trades-refresh.timer",
            "polymarket-smart-money-onchain-indexer.timer",
            "polymarket-smart-money-insider-scan.timer",
            "polymarket-smart-money-health-check.timer",
            "polymarket-smart-money-cache-maintenance.timer",
            "polymarket-smart-money-log-cleanup.timer",
        ]
        return [self._run_systemctl_action(["enable", "--now", timer], timeout_seconds=60) for timer in timers]

    def _resume_catchup(self) -> List[Dict]:
        jobs = [
            "polymarket-smart-money@global-trades-refresh.service",
            "polymarket-smart-money@onchain-indexer.service",
            "polymarket-smart-money@insider-scan.service",
        ]
        results = []
        for job in jobs:
            results.append(self._run_systemctl_action(["start", job], timeout_seconds=300))
        return results

    def update_system_control(self, payload: Dict, client_host: str, admin_token: str = "") -> Dict:
        allowed, reason = self._client_can_write_settings(client_host, admin_token)
        if not allowed:
            return {"success": False, "error": reason}

        action = str(payload.get("action") or "").strip().lower()
        settings = self.load_trading_settings()
        if settings.get("mode") == "live":
            return {
                "success": False,
                "error": "simulation control is unavailable while live trading is enabled; disable live trading first",
                "control": self.load_system_control(),
            }
        if action == "pause":
            pause_reason = str(payload.get("reason") or "operator pause from dashboard").strip()
            state = pause_trading(self.project_root, "data", pause_reason, "dashboard")
            close_results: List[Dict] = []
            try:
                from trade_executor import TradeConfig, TradeExecutor

                executor = TradeExecutor(TradeConfig.from_env(data_dir="data"))
                close_results = executor.force_close_all_open_positions(pause_reason)
            except Exception as exc:
                close_results = [{"success": False, "error": str(exc)}]
            live_results: List[Dict] = []
            try:
                if 'executor' in locals() and not executor.config.dry_run:
                    ledger_tokens = {
                        str(position.get("token_id") or "")
                        for position in executor.get_open_positions()
                        if str(position.get("token_id") or "")
                    }
                    wallet_address = executor.wallet_address.lower()
                    live_rows, live_error = self._data_api_list(
                        "positions",
                        {"user": wallet_address, "limit": 100, "offset": 0, "sizeThreshold": 0},
                        100,
                    )
                    if live_error:
                        live_results.append({"success": False, "error": f"live positions fetch failed: {live_error}"})
                    for row in live_rows:
                        live_position = self._normalize_live_open_row(row)
                        token_id = str(live_position.get("token_id") or live_position.get("position_id") or "")
                        if token_id and token_id in ledger_tokens:
                            continue
                        live_position.update({"token_id": token_id, "execution_mode": "live-external"})
                        live_results.append(
                            executor.execute_exit(live_position, pause_reason, {"force_exit": True, "operator_pause": True})
                        )
            except Exception as exc:
                live_results.append({"success": False, "error": str(exc)})

            all_results = close_results + live_results
            result = {
                "closed_attempted": len(all_results),
                "closed_success": sum(1 for item in all_results if item.get("success")),
                "closed_failed": sum(1 for item in all_results if not item.get("success")),
                "ledger_results": close_results,
                "live_external_results": live_results,
                "results": all_results,
            }
            state = save_control_state(self.project_root, "data", {"paused": True, "last_pause_result": result})
            return {"success": True, "action": "pause", "control": state, "pause_result": result}

        if action == "resume":
            save_control_state(
                self.project_root,
                "data",
                {"paused": True, "reason": "resume requested; refreshing data before trading", "updated_by": "dashboard"},
            )
            timer_results = self._enable_runtime_timers()
            catchup_results = self._resume_catchup()
            failures = [item for item in [*timer_results, *catchup_results] if not item.get("success")]
            result = {"timer_results": timer_results, "catchup_results": catchup_results}
            if failures:
                state = save_control_state(
                    self.project_root,
                    "data",
                    {
                        "paused": True,
                        "reason": "resume catch-up failed; trading remains paused",
                        "updated_by": "dashboard",
                        "last_resume_result": result,
                    },
                )
                return {"success": False, "error": "resume catch-up failed", "control": state, "resume_result": result}
            state = resume_trading(self.project_root, "data", "dashboard", result)
            return {"success": True, "action": "resume", "control": state, "resume_result": result}

        return {"success": False, "error": "action must be pause or resume"}

    def update_live_control(self, payload: Dict, client_host: str, admin_token: str = "") -> Dict:
        allowed, reason = self._client_can_write_settings(client_host, admin_token)
        if not allowed:
            return {"success": False, "error": reason}

        action = str(payload.get("action") or "").strip().lower()
        _, current = self._read_env_config()
        candidate = dict(TRADING_SETTINGS_DEFAULTS)
        candidate.update(current)

        if action == "enable":
            if str(payload.get("confirm_live", "")).strip() != LIVE_CONFIRMATION_PHRASE:
                return {
                    "success": False,
                    "error": f"type {LIVE_CONFIRMATION_PHRASE!r} to enable live trading",
                    "trading_settings": self.load_trading_settings(),
                }
            candidate["POLYMARKET_DRY_RUN"] = "0"
            candidate["POLYMARKET_LIVE_TRADING_ENABLED"] = "1"
            blockers = self._live_blockers(candidate)
            if blockers:
                return {
                    "success": False,
                    "error": "live trading prerequisites are incomplete",
                    "live_blockers": blockers,
                    "trading_settings": self.load_trading_settings(),
                }
            resume_result = None
            if load_control_state(self.project_root, "data").get("paused"):
                save_control_state(
                    self.project_root,
                    "data",
                    {"paused": True, "reason": "live enable requested; refreshing data before trading", "updated_by": "dashboard"},
                )
                timer_results = self._enable_runtime_timers()
                catchup_results = self._resume_catchup()
                failures = [item for item in [*timer_results, *catchup_results] if not item.get("success")]
                resume_result = {"timer_results": timer_results, "catchup_results": catchup_results}
                if failures:
                    save_control_state(
                        self.project_root,
                        "data",
                        {
                            "paused": True,
                            "reason": "live enable catch-up failed; trading remains paused",
                            "updated_by": "dashboard",
                            "last_live_enable_result": resume_result,
                        },
                    )
                    return {
                        "success": False,
                        "error": "live enable catch-up failed",
                        "resume_result": resume_result,
                        "trading_settings": self.load_trading_settings(),
                    }
                resume_trading(self.project_root, "data", "dashboard-live-enable", resume_result)
            self._write_env_updates({"POLYMARKET_DRY_RUN": "0", "POLYMARKET_LIVE_TRADING_ENABLED": "1"})
            settings = self.load_trading_settings()
            return {
                "success": True,
                "message": "live trading enabled; scheduled jobs will use live execution on the next run",
                "mode": settings.get("mode"),
                "resume_result": resume_result,
                "trading_settings": settings,
            }

        if action == "disable":
            self._write_env_updates({"POLYMARKET_DRY_RUN": "1", "POLYMARKET_LIVE_TRADING_ENABLED": "0"})
            settings = self.load_trading_settings()
            return {
                "success": True,
                "message": "live trading disabled; scheduled jobs will use dry-run execution on the next run",
                "mode": settings.get("mode"),
                "trading_settings": settings,
            }

        return {"success": False, "error": "action must be enable or disable", "trading_settings": self.load_trading_settings()}

    def update_live_liquidation(self, payload: Dict, client_host: str, admin_token: str = "") -> Dict:
        allowed, reason = self._client_can_write_settings(client_host, admin_token)
        if not allowed:
            return {"success": False, "error": reason}
        if str(payload.get("confirm_liquidate", "")).strip() != LIVE_LIQUIDATION_PHRASE:
            return {"success": False, "error": f"type {LIVE_LIQUIDATION_PHRASE!r} to liquidate live positions"}

        settings = self.load_trading_settings()
        values = dict(settings.get("settings") or {})
        for key in TRADING_SECRET_KEYS:
            values[key] = os.getenv(key, "")
        blockers = self._live_blockers({**values, "POLYMARKET_DRY_RUN": "0"})
        if blockers:
            return {"success": False, "error": "live liquidation prerequisites are incomplete", "live_blockers": blockers}

        wallet = self._wallet_summary(settings, include_balances=False)
        address = str(wallet.get("address") or "").strip().lower()
        if not address:
            return {"success": False, "error": "wallet address is missing"}

        rows, error = self._data_api_list(
            "positions",
            {"user": address, "limit": 100, "offset": 0, "sizeThreshold": 0},
            100,
        )
        if error:
            return {"success": False, "error": f"live positions fetch failed: {error}"}

        live_positions = [self._normalize_live_open_row(row) for row in rows]
        if not live_positions:
            return {
                "success": True,
                "message": "no live positions to liquidate",
                "attempted": 0,
                "closed_success": 0,
                "closed_failed": 0,
                "results": [],
            }

        try:
            from trade_executor import TradeConfig, TradeExecutor

            config = TradeConfig.from_env(data_dir="data")
            config.dry_run = False
            executor = TradeExecutor(config)
        except Exception as exc:
            return {"success": False, "error": f"live executor initialization failed: {exc}"}

        results: List[Dict] = []
        for position in live_positions:
            result = executor.execute_exit(
                position,
                "operator live liquidation",
                {"force_exit": True, "operator_live_liquidation": True},
            )
            results.append(
                {
                    "success": bool(result.get("success")),
                    "position_id": result.get("position_id") or position.get("position_id"),
                    "market": position.get("market"),
                    "outcome": position.get("outcome"),
                    "share_size": position.get("share_size"),
                    "order_id": result.get("order_id"),
                    "tx_hash": result.get("tx_hash"),
                    "execution_price": result.get("execution_price"),
                    "execution_price_source": result.get("execution_price_source"),
                    "error": result.get("error", ""),
                }
            )

        closed_success = sum(1 for item in results if item.get("success"))
        closed_failed = len(results) - closed_success
        return {
            "success": closed_failed == 0,
            "message": "live liquidation completed" if closed_failed == 0 else "live liquidation completed with failures",
            "attempted": len(results),
            "closed_success": closed_success,
            "closed_failed": closed_failed,
            "results": results,
        }

    def load_trading_settings(self) -> Dict:
        _, raw_values = self._read_env_config()
        values = dict(TRADING_SETTINGS_DEFAULTS)
        values.update({key: raw_values.get(key, values.get(key, "")) for key in TRADING_SETTINGS_DEFAULTS})
        for key in TRADING_SECRET_KEYS:
            values[key] = raw_values.get(key, "")
        return {
            "env_path": self.env_path,
            "settings": {key: values.get(key, "") for key in TRADING_SETTINGS_DEFAULTS},
            "secret_status": {
                key: bool(values.get(key, "").strip()) for key in sorted(TRADING_SECRET_KEYS)
            },
            "mode": "live" if values.get("POLYMARKET_DRY_RUN") == "0" else "dry-run",
            "live_blockers": self._live_blockers(values),
            "live_readiness_blockers": self._live_blockers({**values, "POLYMARKET_DRY_RUN": "0"}),
            "write_policy": {
                "localhost_without_token": True,
                "remote_requires_admin_token": True,
                "admin_token_configured": bool(os.getenv("POLYMARKET_DASHBOARD_ADMIN_TOKEN", "").strip()),
            },
            "user_configurable": [
                "dry-run mode",
                "wallet/funder address",
                "Polygon RPC URL",
                "signature type",
                "wallet mnemonic (write-only)",
                "single-trade cap, wallet allowances, and minimum balances",
                "request timeout and fill polling",
                "auxiliary detection report scan range and sensitivity (does not control V16 orders)",
                "V16/PPI production decision chain is displayed read-only",
            ],
            "operator_only": [
                "network/firewall exposure",
                "Dashboard admin token",
                "external alerting channel",
                "Polymarket approval and wallet funding",
            ],
        }

    def _client_can_write_settings(self, client_host: str, admin_token: str) -> Tuple[bool, str]:
        configured_token = os.getenv("POLYMARKET_DASHBOARD_ADMIN_TOKEN", "").strip()
        if configured_token:
            if admin_token and secrets.compare_digest(admin_token, configured_token):
                return True, "admin token accepted"
            return False, "invalid or missing Dashboard admin token"
        if client_host in {"127.0.0.1", "::1", "localhost"}:
            return True, "localhost write allowed"
        allowed_ips = {
            item.strip()
            for item in os.getenv("POLYMARKET_DASHBOARD_ALLOWED_CONFIG_IPS", "").split(",")
            if item.strip()
        }
        if client_host in allowed_ips:
            return True, "client IP allowlisted"
        return False, "remote config writes require POLYMARKET_DASHBOARD_ADMIN_TOKEN"

    def _normalize_setting(self, key: str, value: Any) -> str:
        if key in TRADING_BOOL_KEYS:
            if isinstance(value, bool):
                return "1" if value else "0"
            return "1" if str(value).strip().lower() in {"1", "true", "yes", "on"} else "0"
        if key in TRADING_INT_KEYS:
            parsed = int(float(str(value).strip() or "0"))
            if key == "POLYMARKET_SIGNATURE_TYPE" and parsed not in {0, 1, 2, 3}:
                raise ValueError("POLYMARKET_SIGNATURE_TYPE must be 0, 1, 2, or 3")
            if key != "POLYMARKET_SIGNATURE_TYPE" and parsed <= 0:
                raise ValueError(f"{key} must be greater than zero")
            return str(parsed)
        if key in TRADING_RATIO_KEYS:
            parsed = float(str(value).strip() or "0")
            if parsed > 1:
                parsed = parsed / 100.0
            if parsed <= 0 or parsed > 1:
                raise ValueError(f"{key} must be between 0 and 1 inclusive, or between 0 and 100 as a percent")
            return str(parsed).rstrip("0").rstrip(".") if "." in str(parsed) else str(parsed)
        if key in TRADING_FLOAT_KEYS:
            if key == "POLYMARKET_LIVE_INITIAL_BALANCE" and str(value or "").strip() == "":
                return ""
            parsed = float(str(value).strip() or "0")
            if key == "POLYMARKET_LIFECYCLE_GATE_MIN_NET_PNL_USDC":
                return str(parsed).rstrip("0").rstrip(".") if "." in str(parsed) else str(parsed)
            if parsed <= 0:
                raise ValueError(f"{key} must be greater than zero")
            if key in TRADING_SCORE_KEYS and parsed > 100:
                raise ValueError(f"{key} must be between 0 and 100")
            return str(parsed).rstrip("0").rstrip(".") if "." in str(parsed) else str(parsed)
        return re.sub(r"\s+", " ", str(value or "").strip())

    def update_trading_settings(self, payload: Dict, client_host: str, admin_token: str = "") -> Dict:
        allowed, reason = self._client_can_write_settings(client_host, admin_token)
        if not allowed:
            return {"success": False, "error": reason}

        incoming = payload.get("settings", payload)
        clear_secret = bool(payload.get("clear_wallet_mnemonic"))
        clear_clob_creds = bool(payload.get("clear_clob_credentials"))
        updates: Dict[str, str] = {}
        for key in TRADING_SETTINGS_DEFAULTS:
            if key in incoming:
                updates[key] = self._normalize_setting(key, incoming[key])
        mnemonic = normalize_secret_phrase(str(incoming.get("POLYMARKET_WALLET_MNEMONIC", "") or ""))
        if mnemonic:
            updates["POLYMARKET_WALLET_MNEMONIC"] = mnemonic
        for key in ("POLYMARKET_CLOB_API_KEY", "POLYMARKET_CLOB_API_SECRET", "POLYMARKET_CLOB_API_PASSPHRASE"):
            raw_secret = str(incoming.get(key, "") or "").strip()
            if raw_secret:
                updates[key] = raw_secret

        lines, current = self._read_env_config()
        candidate = dict(TRADING_SETTINGS_DEFAULTS)
        candidate.update(current)
        candidate.update(updates)
        if clear_secret:
            candidate.pop("POLYMARKET_WALLET_MNEMONIC", None)
        if clear_clob_creds:
            for key in ("POLYMARKET_CLOB_API_KEY", "POLYMARKET_CLOB_API_SECRET", "POLYMARKET_CLOB_API_PASSPHRASE"):
                candidate.pop(key, None)

        blockers = self._live_blockers(candidate)
        if candidate.get("POLYMARKET_DRY_RUN", "1") == "0":
            if str(payload.get("confirm_live", "")).strip() != LIVE_CONFIRMATION_PHRASE:
                return {
                    "success": False,
                    "error": f"type {LIVE_CONFIRMATION_PHRASE!r} to disable dry-run",
                    "live_blockers": blockers,
                }
            if blockers:
                return {"success": False, "error": "live trading prerequisites are incomplete", "live_blockers": blockers}

        remove_keys = {"POLYMARKET_WALLET_MNEMONIC"} if clear_secret else set()
        if clear_clob_creds:
            remove_keys.update(
                {"POLYMARKET_CLOB_API_KEY", "POLYMARKET_CLOB_API_SECRET", "POLYMARKET_CLOB_API_PASSPHRASE"}
            )
        self._write_env_updates(updates, remove_keys)

        result = self.load_trading_settings()
        result["success"] = True
        result["message"] = "settings saved; dashboard uses the new values immediately, scheduled jobs use them on next run"
        return result

    def test_wallet_settings(self, payload: Dict, client_host: str, admin_token: str = "") -> Dict:
        allowed, reason = self._client_can_write_settings(client_host, admin_token)
        if not allowed:
            return {"success": False, "error": reason}

        incoming = payload.get("settings", payload)
        _, current = self._read_env_config()
        values = dict(TRADING_SETTINGS_DEFAULTS)
        values.update(current)
        for key in TRADING_SETTINGS_DEFAULTS:
            if key in incoming:
                values[key] = self._normalize_setting(key, incoming[key])
        if str(incoming.get("POLYMARKET_WALLET_MNEMONIC", "") or "").strip():
            values["POLYMARKET_WALLET_MNEMONIC"] = normalize_secret_phrase(str(incoming["POLYMARKET_WALLET_MNEMONIC"]))
        for key in ("POLYMARKET_CLOB_API_KEY", "POLYMARKET_CLOB_API_SECRET", "POLYMARKET_CLOB_API_PASSPHRASE"):
            if str(incoming.get(key, "") or "").strip():
                values[key] = str(incoming.get(key) or "").strip()

        result = {
            "success": True,
            "checked_at": utc_now_iso(),
            "checks": [],
            "wallet": {
                "address_configured": bool(values.get("POLYMARKET_WALLET_ADDRESS", "").strip()),
                "mnemonic_configured": bool(values.get("POLYMARKET_WALLET_MNEMONIC", "").strip()),
                "derived_address": "",
                "address_match": None,
            },
            "rpc": {
                "url_configured": bool(values.get("POLYGON_RPC_URL", "").strip()),
                "connected": False,
                "url_used": "",
                "chain_id": None,
            },
            "balances": {
                "matic": None,
                "usdc": None,
            },
            "allowances": {},
            "clob": {
                "api_key_configured": bool(values.get("POLYMARKET_CLOB_API_KEY", "").strip()),
                "api_secret_configured": bool(values.get("POLYMARKET_CLOB_API_SECRET", "").strip()),
                "api_passphrase_configured": bool(values.get("POLYMARKET_CLOB_API_PASSPHRASE", "").strip()),
                "ready": False,
            },
        }

        def add_check(name: str, ok: bool, detail: str) -> None:
            result["checks"].append({"name": name, "ok": ok, "detail": detail})

        wallet_address = values.get("POLYMARKET_WALLET_ADDRESS", "").strip()
        mnemonic = values.get("POLYMARKET_WALLET_MNEMONIC", "").strip()
        if wallet_address and not re.match(r"^0x[a-fA-F0-9]{40}$", wallet_address):
            add_check("wallet_address_format", False, "wallet address must be a 0x address with 40 hex chars")
        elif wallet_address:
            add_check("wallet_address_format", True, "wallet address format is valid")
        else:
            add_check("wallet_address_format", False, "wallet address is missing")

        if mnemonic:
            try:
                from eth_account import Account

                Account.enable_unaudited_hdwallet_features()
                account = Account.from_mnemonic(mnemonic)
                result["wallet"]["derived_address"] = account.address
                match = bool(wallet_address) and account.address.lower() == wallet_address.lower()
                result["wallet"]["address_match"] = match
                add_check(
                    "mnemonic_address_match",
                    match,
                    "mnemonic derives the configured wallet address" if match else "mnemonic-derived address does not match wallet address",
                )
            except Exception as exc:
                add_check("mnemonic_address_match", False, f"mnemonic could not be loaded: {exc}")
        else:
            add_check("mnemonic_address_match", False, "wallet mnemonic is missing")

        rpc_candidates = [
            values.get("POLYGON_RPC_URL", "").strip(),
            "https://polygon.publicnode.com",
            "https://polygon.drpc.org",
        ]
        web3_client = None
        for rpc_url in [item for item in rpc_candidates if item]:
            try:
                from web3 import Web3

                candidate_client = Web3(Web3.HTTPProvider(rpc_url, request_kwargs={"timeout": 12}))
                if candidate_client.is_connected():
                    web3_client = candidate_client
                    result["rpc"]["connected"] = True
                    result["rpc"]["url_used"] = rpc_url
                    result["rpc"]["chain_id"] = candidate_client.eth.chain_id
                    add_check("polygon_rpc", result["rpc"]["chain_id"] == 137, f"connected to chain {result['rpc']['chain_id']}")
                    break
            except Exception as exc:
                last_rpc_error = str(exc)
        else:
            add_check("polygon_rpc", False, locals().get("last_rpc_error", "no RPC endpoint connected"))

        if web3_client and wallet_address and re.match(r"^0x[a-fA-F0-9]{40}$", wallet_address):
            try:
                from trade_executor import USDC_ABI, USDC_APPROVAL_SPENDERS, USDC_CONTRACT, USDCE_CONTRACT

                checksum = web3_client.to_checksum_address(wallet_address)
                matic_balance = web3_client.from_wei(web3_client.eth.get_balance(checksum), "ether")
                usdc = web3_client.eth.contract(address=USDC_CONTRACT, abi=USDC_ABI)
                usdce = web3_client.eth.contract(address=USDCE_CONTRACT, abi=USDC_ABI)
                usdc_balance = usdc.functions.balanceOf(checksum).call() / 10**6
                usdce_balance = usdce.functions.balanceOf(checksum).call() / 10**6
                result["balances"]["matic"] = float(matic_balance)
                result["balances"]["usdc"] = float(usdc_balance)
                result["balances"]["pusd"] = float(usdc_balance)
                result["balances"]["usdce"] = float(usdce_balance)
                for spender in USDC_APPROVAL_SPENDERS:
                    result["allowances"][spender] = float(usdc.functions.allowance(checksum, spender).call() / 10**6)
                add_check("wallet_balances", True, f"pUSD={usdc_balance:.2f}, USDC.e={usdce_balance:.2f}, MATIC/POL={float(matic_balance):.4f}")
                allowance_floor = safe_float(values.get("POLYMARKET_MAX_SINGLE_TRADE"), 0.0)
                has_trade_allowance = bool(result["allowances"]) and all(
                    safe_float(amount) >= allowance_floor for amount in result["allowances"].values()
                )
                add_check(
                    "usdc_allowances",
                    True,
                    "pUSD allowances are ready"
                    if has_trade_allowance
                    else "pUSD allowances are not ready; first live order will need approval transactions",
                )
            except Exception as exc:
                add_check("wallet_balances", False, f"balance read failed: {exc}")
        else:
            add_check("wallet_balances", False, "skipped because wallet address or RPC is invalid")

        clob_complete = all(
            values.get(key, "").strip()
            for key in ("POLYMARKET_CLOB_API_KEY", "POLYMARKET_CLOB_API_SECRET", "POLYMARKET_CLOB_API_PASSPHRASE")
        )
        result["clob"]["ready"] = clob_complete
        add_check(
            "clob_api_credentials",
            clob_complete,
            "CLOB API credentials are configured"
            if clob_complete
            else "CLOB API credentials are missing; VPS CLOB auth derivation may be blocked by Cloudflare",
        )

        result["success"] = all(item["ok"] for item in result["checks"])
        return result

    @staticmethod
    def _market_url(slug: str) -> str:
        return f"https://polymarket.com/event/{urllib.parse.quote(slug)}" if slug else "https://polymarket.com"

    @staticmethod
    def _short_address(address: str) -> str:
        text = str(address or "").strip()
        if len(text) < 14:
            return text
        return f"{text[:10]}...{text[-6:]}"

    @staticmethod
    def _market_payload_is_tradable(market: Dict) -> bool:
        if not market:
            return False
        if market.get("closed") or market.get("archived"):
            return False
        if market.get("active") is False:
            return False
        accepting = market.get("acceptingOrders")
        if accepting is None:
            accepting = market.get("accepting_orders")
        if accepting is False:
            return False
        end_value = market.get("endDate") or market.get("end_date_iso") or market.get("endDateIso")
        if end_value:
            try:
                end_dt = datetime.fromisoformat(str(end_value).replace("Z", "+00:00"))
                if end_dt.tzinfo is None:
                    end_dt = end_dt.replace(tzinfo=timezone.utc)
                if end_dt.astimezone(timezone.utc) <= datetime.now(timezone.utc):
                    return False
            except (TypeError, ValueError):
                pass
        return True

    @staticmethod
    def _fetch_market_readiness(slugs: set) -> Dict[str, bool]:
        """Check which slugs correspond to active, unexpired, tradable markets."""
        if not slugs:
            return {}

        result = {}
        try:
            import http.client

            conn = http.client.HTTPSConnection("gamma-api.polymarket.com", timeout=10)
            headers = {"User-Agent": "Mozilla/5.0"}
            for slug in slugs:
                if not slug:
                    continue
                try:
                    conn.request("GET", f"/markets?slug={urllib.parse.quote(slug)}", headers=headers)
                    resp = conn.getresponse()
                    if resp.status == 200:
                        data = json.loads(resp.read().decode())
                        if data and isinstance(data, list):
                            result[slug] = DashboardDataLoader._market_payload_is_tradable(data[0])
                        else:
                            result[slug] = False
                    else:
                        resp.read()
                        result[slug] = True
                except Exception:
                    result[slug] = True
            conn.close()
        except Exception:
            for slug in slugs:
                result[slug] = True
        return result

    @staticmethod
    def _profile_url(address: str) -> str:
        return f"https://polymarket.com/profile/{address}" if address else ""

    @staticmethod
    def _polygonscan_url(address: str) -> str:
        return f"https://polygonscan.com/address/{address}" if address else ""

    @staticmethod
    def _tx_url(tx_hash: str) -> str:
        return f"https://polygonscan.com/tx/{tx_hash}" if tx_hash else ""

    @staticmethod
    def _decision_bucket(decision: str) -> str:
        text = str(decision or "").lower()
        if "follow" in text or "enter" in text:
            return "follow"
        if "observe" in text:
            return "observe"
        return "skip"

    @staticmethod
    def _strip_report_index(value: str) -> str:
        return re.sub(r"^\s*\d+\.\s+", "", str(value or "").strip())

    @staticmethod
    def _normalize_lookup_text(value: str) -> str:
        text = DashboardDataLoader._strip_report_index(value).lower()
        text = re.sub(r"[^a-z0-9]+", " ", text)
        return re.sub(r"\s+", " ", text).strip()

    @staticmethod
    def _split_direction(value: str) -> Tuple[str, str]:
        text = str(value or "").strip()
        if not text:
            return "", ""
        parts = text.split(" ", 1)
        side = parts[0].upper()
        if side not in {"BUY", "SELL"}:
            return "", text
        return side, parts[1].strip() if len(parts) > 1 else ""

    @classmethod
    def _opportunity_lookup_key(cls, market: str, outcome: str = "", side: str = "") -> str:
        parts = [cls._normalize_lookup_text(market)]
        side_text = str(side or "").upper().strip()
        outcome_text = cls._normalize_lookup_text(outcome)
        if side_text:
            parts.append(side_text)
        if outcome_text:
            parts.append(outcome_text)
        return "|".join(parts)

    @staticmethod
    def _fact_float(value: str) -> float:
        match = re.search(r"-?\d+(?:\.\d+)?", str(value or "").replace(",", ""))
        return float(match.group(0)) if match else 0.0

    def _wallet_summary(self, settings_payload: Dict, include_balances: bool = False) -> Dict:
        settings = settings_payload.get("settings", {})
        wallet_address = str(settings.get("POLYMARKET_WALLET_ADDRESS") or "").strip()
        funder_address = str(settings.get("POLYMARKET_FUNDER_ADDRESS") or "").strip()
        trading_address = funder_address or wallet_address
        rpc_url = str(settings.get("POLYGON_RPC_URL") or "").strip()
        summary = {
            "mode": settings_payload.get("mode", "dry-run"),
            "address": wallet_address,
            "address_short": f"{wallet_address[:8]}...{wallet_address[-6:]}" if wallet_address else "",
            "funder_address": funder_address,
            "funder_short": f"{funder_address[:8]}...{funder_address[-6:]}" if funder_address else "",
            "trading_address": trading_address,
            "trading_address_short": f"{trading_address[:8]}...{trading_address[-6:]}" if trading_address else "",
            "wallet_configured": bool(wallet_address),
            "mnemonic_configured": bool(settings_payload.get("secret_status", {}).get("POLYMARKET_WALLET_MNEMONIC")),
            "rpc_url": rpc_url,
            "rpc_connected": False,
            "chain_id": None,
            "usdc": None,
            "pusd": None,
            "usdce": None,
            "matic": None,
            "error": "",
        }
        if not wallet_address or not re.match(r"^0x[a-fA-F0-9]{40}$", wallet_address):
            summary["error"] = "wallet address is not configured"
            return summary
        if not include_balances:
            return summary
        try:
            from web3 import Web3
            from trade_executor import USDC_ABI, USDC_CONTRACT, USDCE_CONTRACT

            candidates = [rpc_url, "https://polygon.publicnode.com", "https://polygon.drpc.org"]
            client = None
            for candidate_url in [item for item in candidates if item]:
                test_client = Web3(Web3.HTTPProvider(candidate_url, request_kwargs={"timeout": 3}))
                if test_client.is_connected():
                    client = test_client
                    summary["rpc_url"] = candidate_url
                    summary["rpc_connected"] = True
                    summary["chain_id"] = test_client.eth.chain_id
                    break
            if not client:
                summary["error"] = "Polygon RPC is not connected"
                return summary
            checksum = client.to_checksum_address(wallet_address)
            trading_checksum = client.to_checksum_address(trading_address)
            summary["matic"] = float(client.from_wei(client.eth.get_balance(checksum), "ether"))
            usdc = client.eth.contract(address=USDC_CONTRACT, abi=USDC_ABI)
            usdce = client.eth.contract(address=USDCE_CONTRACT, abi=USDC_ABI)
            summary["usdc"] = float(usdc.functions.balanceOf(trading_checksum).call() / 10**6)
            summary["pusd"] = summary["usdc"]
            summary["usdce"] = float(usdce.functions.balanceOf(checksum).call() / 10**6)
            summary["signer_pusd"] = float(usdc.functions.balanceOf(checksum).call() / 10**6)
            summary["signer_usdce"] = summary["usdce"]
        except Exception as exc:
            summary["error"] = str(exc)
        return summary

    def _load_closed_position_ledger(self) -> List[Dict]:
        ledger_dir = os.path.join(self.data_dir, "dry-run-ledger")
        if not os.path.isdir(ledger_dir):
            return []
        by_id: Dict[str, Dict] = {}
        anonymous_rows: List[Dict] = []
        files = [
            os.path.join(ledger_dir, name)
            for name in os.listdir(ledger_dir)
            if name.startswith("closed-positions-") and name.endswith(".jsonl")
        ]
        for path in sorted(files):
            try:
                with open(path, "r", encoding="utf-8") as handle:
                    for line in handle:
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            row = json.loads(line)
                        except json.JSONDecodeError:
                            continue
                        if not isinstance(row, dict):
                            continue
                        row["status"] = "closed"
                        position_id = str(row.get("position_id") or "")
                        if position_id:
                            by_id[position_id] = row
                        else:
                            anonymous_rows.append(row)
            except FileNotFoundError:
                continue
        rows = list(by_id.values()) + anonymous_rows
        rows.sort(key=lambda item: str(item.get("closed_at") or item.get("entered_at") or ""))
        return rows

    def _closed_position_summary(self, positions: List[Dict]) -> Dict:
        realized_total = 0.0
        win_count = 0
        loss_count = 0
        flat_count = 0
        for position in positions:
            if str(position.get("status") or "closed").lower() != "closed":
                continue
            entry_price = safe_float(position.get("entry_price"))
            raw_exit_price = position.get("exit_price")
            exit_price = safe_float(raw_exit_price) if raw_exit_price is not None else None
            entry_amount = safe_float(position.get("entry_amount"))
            share_size = safe_float(position.get("share_size"))
            realized_pct_raw = position.get("realized_pnl_pct")
            realized_pct = safe_float(realized_pct_raw) if realized_pct_raw is not None else None
            recorded_realized = position.get("realized_pnl_usdc")
            if recorded_realized is not None:
                realized_usdc = round(safe_float(recorded_realized), 2)
                if realized_pct is None and entry_amount > 0:
                    realized_pct = round(realized_usdc / entry_amount, 4)
            elif realized_pct is None and share_size > 0 and entry_price > 0 and exit_price is not None and exit_price >= 0:
                realized_usdc = round((exit_price - entry_price) * share_size, 2)
                if entry_amount > 0:
                    realized_pct = round(realized_usdc / entry_amount, 4)
            elif realized_pct is not None:
                realized_usdc = round(entry_amount * realized_pct, 2) if entry_amount > 0 else 0.0
            else:
                realized_usdc = 0.0
            realized_total += safe_float(realized_usdc)
            if realized_pct is not None:
                if realized_pct > 0:
                    win_count += 1
                elif realized_pct < 0:
                    loss_count += 1
                else:
                    flat_count += 1
            else:
                flat_count += 1
        closed_count = win_count + loss_count + flat_count
        return {
            "closed_count": closed_count,
            "win_count": win_count,
            "loss_count": loss_count,
            "flat_count": flat_count,
            "win_rate": round((win_count / closed_count) * 100, 2) if closed_count else 0.0,
            "realized_pnl_usdc": round(realized_total, 2),
        }

    def _ledger_artifact_info(self) -> Dict:
        ledger_dir = os.path.join(self.data_dir, "dry-run-ledger")
        files = []
        total_size = 0
        if os.path.isdir(ledger_dir):
            for name in os.listdir(ledger_dir):
                if name.startswith("closed-positions-") and name.endswith(".jsonl"):
                    path = os.path.join(ledger_dir, name)
                    try:
                        total_size += os.path.getsize(path)
                        files.append(name)
                    except FileNotFoundError:
                        continue
        return {
            "path": short_path(ledger_dir, self.project_root),
            "exists": os.path.isdir(ledger_dir),
            "file_count": len(files),
            "size_bytes": total_size,
            "files": sorted(files)[-6:],
        }

    def _position_rows(
        self,
        trade_state: Dict,
        ledger_closed_positions: Optional[List[Dict]] = None,
    ) -> Tuple[List[Dict], List[Dict], List[Dict], List[Dict], Dict]:
        positions: List[Dict] = []
        seen_ids = set()
        for source_key in ("open_positions", "closed_positions"):
            for raw_position in list(trade_state.get(source_key, []) or []):
                if not isinstance(raw_position, dict):
                    continue
                position = dict(raw_position)
                position_id = str(position.get("position_id") or "")
                dedupe_key = position_id or json.dumps(position, sort_keys=True, ensure_ascii=False)
                if dedupe_key in seen_ids:
                    continue
                seen_ids.add(dedupe_key)
                positions.append(position)

        rows: List[Dict] = []
        current_rows: List[Dict] = []
        closed_rows: List[Dict] = []
        stale_rows: List[Dict] = []
        snapshot_map: Dict[str, Dict] = {}
        executor_error = ""

        open_positions = [
            position for position in positions
            if str(position.get("status") or "open").lower() == "open"
        ]
        if open_positions:
            try:
                from data_cache import PolymarketDataCache
                from price_resolver import PriceResolver

                resolver = PriceResolver(cache=PolymarketDataCache.default(), request_timeout=5)
                for position in open_positions:
                    position_id = str(position.get("position_id") or "")
                    try:
                        snapshot = resolver.resolve_position(
                            position,
                            allow_clob=False,
                            allow_gamma=False,
                            allow_cache=True,
                        )
                        current_price = safe_float(snapshot.price)
                        snapshot_map[position_id] = {
                            "current_price": current_price,
                            "market_active": True,
                            "price_source": snapshot.source or "recent_trade_cache",
                            "price_quality": snapshot.quality or snapshot.source or "recent_trade_cache",
                            "price_age_seconds": snapshot.age_seconds,
                            "price_fallback": bool(snapshot.fallback),
                            "error": snapshot.error if snapshot.fallback else "",
                        }
                    except Exception as exc:
                        snapshot_map[position_id] = {
                            "current_price": None,
                            "market_active": True,
                            "stale_open": False,
                            "price_source": "",
                            "price_quality": "",
                            "price_age_seconds": None,
                            "price_fallback": False,
                            "error": str(exc),
                        }
            except Exception as exc:
                executor_error = str(exc)

        realized_total = 0.0
        unrealized_total = 0.0
        closed_count = 0
        active_open_count = 0
        win_count = 0
        loss_count = 0
        flat_count = 0
        stale_open_count = 0

        for position in positions:
            position_id = str(position.get("position_id") or "")
            status = str(position.get("status") or "open").lower()
            entry_price = safe_float(position.get("entry_price"))
            raw_exit_price = position.get("exit_price")
            exit_price = safe_float(raw_exit_price) if raw_exit_price is not None else None
            entry_amount = safe_float(position.get("entry_amount"))
            share_size = safe_float(position.get("share_size"))
            realized_pct_raw = position.get("realized_pnl_pct")
            realized_pct = safe_float(realized_pct_raw) if realized_pct_raw is not None else None
            current_snapshot = snapshot_map.get(position_id, {})
            current_price = current_snapshot.get("current_price")
            stale_open = bool(current_snapshot.get("stale_open"))
            raw_market_error = current_snapshot.get("error") or (executor_error if status == "open" else "")
            price_source = str(
                current_snapshot.get("price_source")
                or (position.get("exit_price_source") if status == "closed" else "")
                or ""
            )
            price_quality = str(
                current_snapshot.get("price_quality")
                or (position.get("exit_price_quality") if status == "closed" else "")
                or ""
            )
            price_age_seconds = current_snapshot.get("price_age_seconds")
            if price_age_seconds is None and status == "closed":
                price_age_seconds = position.get("exit_price_age_seconds")
            price_fallback = bool(
                current_snapshot.get("price_fallback")
                or (position.get("exit_price_fallback") if status == "closed" else False)
            )
            price_status_note = ""
            if status == "open" and current_price is not None:
                if price_fallback:
                    age_note = self._format_age_seconds(price_age_seconds)
                    source_note = price_source or price_quality or "cache"
                    price_status_note = f"Live price unavailable; using {source_note}"
                    if age_note:
                        price_status_note += f" ({age_note} old)"
                elif price_source:
                    price_status_note = f"Live price: {price_source}"
            elif status == "open" and raw_market_error:
                price_status_note = "Price unavailable; live and fallback sources failed"
            elif status == "closed" and position.get("exit_price_priced") is False:
                price_status_note = "Exit price unavailable; realized PnL is not priced"
            elif status == "closed" and not price_source and realized_pct == 0 and raw_exit_price is not None and entry_price == exit_price:
                price_status_note = "Legacy flat close; exit price source unavailable"
            market_error = price_status_note or raw_market_error

            realized_usdc = None
            if status == "closed":
                recorded_realized = position.get("realized_pnl_usdc")
                if recorded_realized is not None:
                    realized_usdc = round(safe_float(recorded_realized), 2)
                    if realized_pct is None and entry_amount > 0:
                        realized_pct = round(realized_usdc / entry_amount, 4)
                elif realized_pct is None and share_size > 0 and entry_price > 0 and exit_price is not None and exit_price > 0:
                    realized_usdc = round((exit_price - entry_price) * share_size, 2)
                    if entry_amount > 0:
                        realized_pct = round(realized_usdc / entry_amount, 4)
                elif realized_pct is not None:
                    if entry_amount > 0:
                        realized_usdc = round(entry_amount * realized_pct, 2)
                    elif share_size > 0 and entry_price > 0 and exit_price is not None and exit_price > 0:
                        realized_usdc = round((exit_price - entry_price) * share_size, 2)
                    else:
                        realized_usdc = 0.0
                else:
                    realized_usdc = 0.0
                realized_total += safe_float(realized_usdc)
                closed_count += 1
                if realized_pct is not None:
                    if realized_pct > 0:
                        win_count += 1
                    elif realized_pct < 0:
                        loss_count += 1
                    else:
                        flat_count += 1
                else:
                    flat_count += 1

            unrealized_pct = None
            unrealized_usdc = None
            market_value_usdc = None
            market_value_estimated = False
            if status == "open":
                if current_price is not None and share_size > 0:
                    market_value_usdc = round(current_price * share_size, 2)
                elif current_price is not None and entry_price > 0 and entry_amount > 0:
                    market_value_usdc = round(entry_amount * (current_price / entry_price), 2)
                elif entry_amount > 0:
                    market_value_usdc = round(entry_amount, 2)
                    market_value_estimated = True

                if current_price is not None and entry_price > 0:
                    unrealized_pct = round((current_price - entry_price) / entry_price, 4)
                    if market_value_usdc is not None:
                        unrealized_usdc = round(market_value_usdc - entry_amount, 2)
                    elif share_size > 0:
                        unrealized_usdc = round((current_price - entry_price) * share_size, 2)
                    elif entry_amount > 0:
                        unrealized_usdc = round(entry_amount * unrealized_pct, 2)
                    else:
                        unrealized_usdc = 0.0
                    unrealized_total += safe_float(unrealized_usdc)

                if stale_open:
                    stale_open_count += 1
                else:
                    active_open_count += 1

            pnl_bucket = "flat"
            pnl_pct = unrealized_pct if status == "open" else realized_pct
            if pnl_pct is not None:
                if pnl_pct > 0:
                    pnl_bucket = "profit"
                elif pnl_pct < 0:
                    pnl_bucket = "loss"

            closed_at = position.get("closed_at") or ""
            entered_at = position.get("entered_at") or position.get("opened_at") or position.get("timestamp") or ""
            slug = str(position.get("market_slug") or "")
            row = {
                "position_id": position_id,
                "market": position.get("market_title") or position.get("market") or "Unknown market",
                "market_slug": slug,
                "market_url": self._market_url(slug),
                "source_address": str(position.get("source_address") or ""),
                "source_address_short": self._short_address(position.get("source_address") or ""),
                "outcome": position.get("outcome") or "",
                "direction": position.get("direction") or "BUY",
                "status": status,
                "status_label": "STALE OPEN" if status == "open" and stale_open else status.upper(),
                "status_bucket": "stale" if status == "open" and stale_open else status,
                "entry_price": self._format_score(entry_price),
                "current_price": self._format_score(current_price) if current_price is not None else None,
                "exit_price": self._format_score(exit_price) if exit_price is not None and exit_price > 0 else None,
                "share_size": self._format_score(share_size),
                "entry_amount": self._format_score(entry_amount),
                "market_value_usdc": market_value_usdc,
                "market_value_estimated": market_value_estimated,
                "price_source": price_source,
                "price_quality": price_quality,
                "price_age_seconds": price_age_seconds,
                "price_fallback": price_fallback,
                "exit_price_source": position.get("exit_price_source") or "",
                "exit_price_quality": position.get("exit_price_quality") or "",
                "exit_price_priced": position.get("exit_price_priced"),
                "realized_pnl_pct": round(realized_pct * 100, 2) if realized_pct is not None else None,
                "realized_pnl_usdc": realized_usdc,
                "unrealized_pnl_pct": round(unrealized_pct * 100, 2) if unrealized_pct is not None else None,
                "unrealized_pnl_usdc": unrealized_usdc,
                "pnl_bucket": pnl_bucket,
                "entered_at": entered_at,
                "closed_at": closed_at,
                "date": closed_at or entered_at,
                "execution_mode": position.get("execution_mode") or "",
                "exit_reason": position.get("exit_reason") or market_error,
                "market_error": market_error,
                "price_status_note": price_status_note,
                "price_error_detail": raw_market_error,
                "is_stale_open": stale_open,
            }
            rows.append(row)
            if status == "closed":
                closed_rows.append(row)
            elif stale_open:
                stale_rows.append(row)
            else:
                current_rows.append(row)

        rows.sort(key=lambda item: item.get("date") or "", reverse=True)
        current_rows.sort(key=lambda item: item.get("date") or "", reverse=True)
        closed_rows.sort(key=lambda item: item.get("date") or "", reverse=True)
        stale_rows.sort(key=lambda item: item.get("date") or "", reverse=True)
        summary = {
            "total_positions": len(rows),
            "open_count": active_open_count,
            "active_open_count": active_open_count,
            "current_count": len(current_rows),
            "closed_count": closed_count,
            "stale_open_count": stale_open_count,
            "win_count": win_count,
            "loss_count": loss_count,
            "flat_count": flat_count,
            "win_rate": round((win_count / closed_count) * 100, 2) if closed_count else 0.0,
            "realized_pnl_usdc": round(realized_total, 2),
            "unrealized_pnl_usdc": round(unrealized_total, 2),
            "closed_display_count": len(closed_rows),
            "history_source": "trade-state",
        }
        if ledger_closed_positions:
            ledger_summary = self._closed_position_summary(ledger_closed_positions)
            summary.update(ledger_summary)
            summary["total_positions"] = (
                active_open_count + stale_open_count + safe_int(ledger_summary.get("closed_count"))
            )
            summary["history_source"] = "dry-run-ledger"
            summary["ledger_closed_count"] = ledger_summary.get("closed_count", 0)
        return rows, current_rows, closed_rows, stale_rows, summary

    def _dry_run_account_summary(
        self,
        settings_payload: Dict,
        wallet_summary: Dict,
        trade_state: Dict,
        closed_positions: Optional[List[Dict]] = None,
        current_positions: Optional[List[Dict]] = None,
    ) -> Dict:
        settings = settings_payload.get("settings", {}) or {}
        starting_balance = safe_float(settings.get("POLYMARKET_DRY_RUN_INITIAL_BALANCE"), 10000.0)
        return dry_run_account_truth(
            trade_state,
            os.path.join(self.data_dir, "dry-run-ledger"),
            starting_balance,
            closed_positions,
            current_positions,
        )

    def _data_api_list(self, path: str, params: Dict[str, Any], limit: int = 100) -> Tuple[List[Dict], str]:
        try:
            timeout = max(3, safe_int(os.getenv("POLYMARKET_DATA_API_TIMEOUT_SECONDS", "8"), 8))
            response = requests.get(
                f"{DATA_API}/{path.lstrip('/')}",
                params=params,
                timeout=timeout,
                headers={"Accept": "application/json", "User-Agent": "polymarket-smart-money-dashboard/1.0"},
            )
            response.raise_for_status()
            payload = response.json()
            if isinstance(payload, list):
                return [item for item in payload[:limit] if isinstance(item, dict)], ""
            return [], "unexpected Data API payload"
        except Exception as exc:
            return [], str(exc)

    @staticmethod
    def _first_present(row: Dict, keys: List[str], default: Any = None) -> Any:
        for key in keys:
            value = row.get(key)
            if value is not None and value != "":
                return value
        return default

    @staticmethod
    def _percent_points(value: Any, *, already_percent: bool = False) -> Optional[float]:
        if value is None or value == "":
            return None
        num = safe_float(value)
        if already_percent:
            return round(num, 2)
        return round(num * 100, 2) if abs(num) <= 2 else round(num, 2)

    @staticmethod
    def _live_position_asset(row: Dict) -> str:
        return str(row.get("asset") or row.get("tokenId") or row.get("token_id") or row.get("conditionId") or "").strip()

    @staticmethod
    def _api_bool(value: Any) -> bool:
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)):
            return bool(value)
        return str(value or "").strip().lower() in {"1", "true", "yes", "y"}

    @staticmethod
    def _live_position_size(row: Dict) -> float:
        return safe_float(row.get("size") or row.get("balance") or row.get("shares") or row.get("amount"))

    @staticmethod
    def _live_position_value(row: Dict) -> float:
        value = safe_float(row.get("currentValue") or row.get("value") or row.get("marketValue"))
        if value <= 0:
            size = DashboardDataLoader._live_position_size(row)
            price = safe_float(row.get("curPrice") or row.get("currentPrice") or row.get("price"))
            if size > 0 and price > 0:
                value = size * price
        return max(0.0, value)

    @staticmethod
    def _live_cost_basis(row: Dict, *, closed: bool = False) -> Dict[str, float | str]:
        """Normalize Polymarket Data API share/cost fields.

        Data API rows are not consistent across endpoints: `totalBought` is
        shares on closed rows, while `initialValue`/`entryAmount` are USDC cost
        when present. Keep UI/account math on USDC cost and expose shares
        separately.
        """
        entry_price = safe_float(row.get("avgPrice") or row.get("averagePrice") or row.get("entryPrice"))
        if entry_price <= 0 and not closed:
            entry_price = safe_float(row.get("price"))

        size = safe_float(row.get("size") or row.get("balance") or row.get("shares") or row.get("amount"))
        total_bought = safe_float(row.get("totalBought"))
        if size <= 0 and total_bought > 0:
            size = total_bought

        cost = safe_float(row.get("initialValue") or row.get("entryAmount") or row.get("costBasis"))
        source = "polymarket_data_api"
        if cost <= 0 and entry_price > 0 and size > 0:
            cost = entry_price * size
            source = "avg_price_x_shares"
        if entry_price <= 0 and cost > 0 and size > 0:
            entry_price = cost / size
            source = "cost_div_shares"

        return {
            "share_size": round(size, 6),
            "entry_price": round(entry_price, 6),
            "entry_amount": round(cost, 6),
            "cost_basis_source": source,
        }

    @classmethod
    def _live_position_is_terminal_zero_value(cls, row: Dict) -> bool:
        if not isinstance(row, dict):
            return False
        if cls._live_position_size(row) <= 0:
            return False
        current_value = safe_float(row.get("currentValue") or row.get("value") or row.get("marketValue"))
        current_price = safe_float(row.get("curPrice") or row.get("currentPrice") or row.get("price"))
        dust_value = max(0.05, safe_float(os.getenv("POLYMARKET_CLOB_MIN_ORDER_USDC"), 0.01) * 5.0)
        if current_value > dust_value or current_price > 0.001:
            return False

        percent_pnl = safe_float(row.get("percentPnl"), None)
        percent_realized = safe_float(row.get("percentRealizedPnl"), None)
        cash_pnl = safe_float(row.get("cashPnl") if row.get("cashPnl") is not None else row.get("pnl"), None)
        initial_value = safe_float(row.get("initialValue") or row.get("entryAmount") or row.get("costBasis"))
        terminal_authority = cls._api_bool(row.get("redeemable")) or (
            percent_realized is not None and percent_realized <= -99.0
        )
        loss_authority = (
            (percent_pnl is not None and percent_pnl <= -99.0)
            or (percent_realized is not None and percent_realized <= -99.0)
            or (initial_value > 0 and cash_pnl is not None and cash_pnl <= -0.95 * initial_value)
        )
        return terminal_authority and loss_authority

    @staticmethod
    def _live_position_slug_outcome(row: Dict) -> tuple:
        slug = str(row.get("slug") or row.get("eventSlug") or row.get("marketSlug") or row.get("market") or "").strip()
        outcome = str(row.get("outcome") or row.get("outcomeName") or row.get("title") or "").strip().lower()
        return slug, outcome

    @staticmethod
    def _live_audit_market_key(row: Dict) -> tuple:
        slug = str(row.get("market_slug") or row.get("slug") or row.get("eventSlug") or row.get("marketSlug") or "").strip().lower()
        outcome = str(row.get("outcome") or row.get("outcomeName") or "").strip().lower()
        return slug, outcome

    @staticmethod
    def _iso_timestamp_value(value: Any) -> float:
        if value is None or value == "":
            return 0.0
        if isinstance(value, (int, float)):
            return float(value)
        try:
            return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
        except (TypeError, ValueError):
            return 0.0

    def _live_position_audit_indexes(self) -> Dict[str, Dict]:
        """Index local execution metadata for the live account position view."""
        indexes: Dict[str, Dict] = {
            "open_by_token": {},
            "open_by_market": {},
            "closed_by_token": {},
            "closed_by_market": {},
        }
        trade_state = load_json_if_exists(os.path.join(self.data_dir, "trade-state.json")) or {}
        ledger_closed = self._load_closed_position_ledger()

        def is_live_position(row: Dict) -> bool:
            return str(row.get("execution_mode") or "").strip().lower() == "live"

        def add_candidate(token_index: Dict, market_index: Dict, row: Dict) -> None:
            if not isinstance(row, dict) or not is_live_position(row):
                return
            copied = dict(row)
            token_values = [
                str(copied.get("token_id") or "").strip(),
                str(copied.get("asset") or "").strip(),
                str(copied.get("position_id") or "").strip(),
            ]
            for token in token_values:
                if token and token.isdigit():
                    token_index.setdefault(token, []).append(copied)
            market_key = self._live_audit_market_key(copied)
            if market_key[0] and market_key[1]:
                market_index.setdefault(market_key, []).append(copied)

        for row in trade_state.get("open_positions", []) or []:
            if str((row or {}).get("status") or "open").lower() == "open":
                add_candidate(indexes["open_by_token"], indexes["open_by_market"], row)
        for row in trade_state.get("closed_positions", []) or []:
            add_candidate(indexes["closed_by_token"], indexes["closed_by_market"], row)
        for row in ledger_closed:
            add_candidate(indexes["closed_by_token"], indexes["closed_by_market"], row)

        def sort_key(item: Dict) -> float:
            return max(
                self._iso_timestamp_value(item.get("closed_at")),
                self._iso_timestamp_value(item.get("entered_at")),
                self._iso_timestamp_value(item.get("date")),
            )

        for index in indexes.values():
            for candidates in index.values():
                candidates.sort(key=sort_key, reverse=True)
        return indexes

    def _live_residual_tokens(self) -> set:
        trade_state = load_json_if_exists(os.path.join(self.data_dir, "trade-state.json")) or {}
        tokens = set()
        for row in trade_state.get("live_residual_positions", []) or []:
            if not isinstance(row, dict):
                continue
            token = str(row.get("token_id") or row.get("asset") or row.get("position_id") or "").strip()
            if token:
                tokens.add(token)
        return tokens

    def _live_residual_by_token(self) -> Dict[str, Dict]:
        trade_state = load_json_if_exists(os.path.join(self.data_dir, "trade-state.json")) or {}
        rows: Dict[str, Dict] = {}
        for row in trade_state.get("live_residual_positions", []) or []:
            if not isinstance(row, dict):
                continue
            token = str(row.get("token_id") or row.get("asset") or row.get("position_id") or "").strip()
            if token:
                rows[token] = row
        return rows

    def _load_account_adjustments(self, max_rows: int = 200) -> List[Dict]:
        adjustment_dir = os.path.join(self.data_dir, "account-adjustments")
        if not os.path.isdir(adjustment_dir):
            return []
        files = [
            os.path.join(adjustment_dir, name)
            for name in os.listdir(adjustment_dir)
            if name.startswith("account-adjustments-") and name.endswith(".jsonl")
        ]
        rows: List[Dict] = []
        for path in sorted(files)[-3:]:
            try:
                with open(path, "r", encoding="utf-8") as handle:
                    for line in handle:
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            row = json.loads(line)
                        except json.JSONDecodeError:
                            continue
                        if isinstance(row, dict):
                            rows.append(row)
            except FileNotFoundError:
                continue
        rows.sort(key=lambda item: str(item.get("ledger_recorded_at") or item.get("generated_at") or ""))
        return rows[-max_rows:]

    def _account_adjustment_summary(self) -> Dict:
        rows = self._load_account_adjustments(max_rows=500)
        cutoff = datetime.now(timezone.utc).timestamp() - 24 * 3600
        rows_24h: List[Dict] = []
        for row in rows:
            ts = self._iso_timestamp_value(row.get("ledger_recorded_at") or row.get("generated_at"))
            if ts >= cutoff:
                rows_24h.append(row)
        return {
            "count_24h": len(rows_24h),
            "equity_delta_24h_usdc": round(sum(safe_float(row.get("equity_delta_usdc")) for row in rows_24h), 2),
            "position_value_delta_24h_usdc": round(sum(safe_float(row.get("position_value_delta_usdc")) for row in rows_24h), 2),
            "cash_delta_24h_usdc": round(sum(safe_float(row.get("cash_delta_usdc")) for row in rows_24h), 2),
            "latest": rows[-20:],
        }

    def _live_execution_ledger_summary(self) -> Dict:
        trade_state = load_json_if_exists(os.path.join(self.data_dir, "trade-state.json")) or {}
        open_rows = [
            row
            for row in trade_state.get("open_positions", []) or []
            if isinstance(row, dict)
            and str(row.get("status") or "open").lower() == "open"
            and str(row.get("execution_mode") or "").lower() == "live"
        ]

        closed_by_id: Dict[str, Dict] = {}
        for source_rows in (
            trade_state.get("closed_positions", []) or [],
            self._load_closed_position_ledger(),
        ):
            for row in source_rows:
                if not isinstance(row, dict):
                    continue
                if str(row.get("execution_mode") or "").lower() != "live":
                    continue
                token_id = str(row.get("token_id") or "").strip()
                terminal = (
                    bool(row.get("terminal_zero_value"))
                    or str(row.get("position_lifecycle_state") or "").upper() == "TERMINAL_LOSS"
                    or str(row.get("exit_price_source") or "") == "polymarket_account_terminal_zero"
                )
                position_id = f"terminal:{token_id}" if terminal and token_id else str(row.get("position_id") or row.get("token_id") or "")
                if not position_id:
                    position_id = json.dumps(row, sort_keys=True, ensure_ascii=False)
                closed_by_id[position_id] = row

        realized_total = 0.0
        win_count = 0
        loss_count = 0
        flat_count = 0
        for row in closed_by_id.values():
            realized = row.get("realized_pnl_usdc")
            if realized is None:
                entry_amount = safe_float(row.get("entry_amount"))
                realized_pct = row.get("realized_pnl_pct")
                if realized_pct is not None and entry_amount > 0:
                    realized = entry_amount * safe_float(realized_pct)
                else:
                    entry_price = safe_float(row.get("entry_price"))
                    exit_price = safe_float(row.get("exit_price"))
                    share_size = safe_float(row.get("share_size"))
                    realized = (exit_price - entry_price) * share_size if share_size > 0 else 0.0
            realized_value = safe_float(realized)
            realized_total += realized_value
            if realized_value > 0.005:
                win_count += 1
            elif realized_value < -0.005:
                loss_count += 1
            else:
                flat_count += 1

        closed_count = len(closed_by_id)
        return {
            "source": "local-live-execution-ledger",
            "current_count": len(open_rows),
            "closed_count": closed_count,
            "win_count": win_count,
            "loss_count": loss_count,
            "flat_count": flat_count,
            "win_rate": round((win_count / closed_count) * 100, 2) if closed_count else 0.0,
            "realized_pnl_usdc": round(realized_total, 2),
            "residual_count": len(trade_state.get("live_residual_positions", []) or []),
        }

    def _best_live_audit_match(self, row: Dict, indexes: Dict[str, Dict], *, closed: bool) -> Dict:
        prefix = "closed" if closed else "open"
        token = str(row.get("token_id") or row.get("position_id") or "").strip()
        market_key = self._live_audit_market_key(row)
        candidates: List[Dict] = []
        if token:
            candidates.extend(indexes.get(f"{prefix}_by_token", {}).get(token, []))
        if not candidates and market_key[0] and market_key[1]:
            candidates.extend(indexes.get(f"{prefix}_by_market", {}).get(market_key, []))
        if not candidates:
            return {}
        row_ts = max(
            self._iso_timestamp_value(row.get("closed_at")),
            self._iso_timestamp_value(row.get("entered_at")),
            self._iso_timestamp_value(row.get("date")),
        )
        if row_ts:
            return min(
                candidates,
                key=lambda item: abs(
                    row_ts
                    - max(
                        self._iso_timestamp_value(item.get("closed_at")),
                        self._iso_timestamp_value(item.get("entered_at")),
                        self._iso_timestamp_value(item.get("date")),
                    )
                ),
            )
        return candidates[0]

    def _enrich_live_position_audit(self, row: Dict, indexes: Dict[str, Dict], *, closed: bool) -> Dict:
        audit = self._best_live_audit_match(row, indexes, closed=closed)
        if not audit:
            return row
        enriched = dict(row)
        for key in (
            "source_address",
            "signal_source",
            "execution_mode",
            "lifecycle_state",
            "position_lifecycle_state",
            "intent_id",
            "intent_key",
        ):
            if not enriched.get(key) and audit.get(key):
                enriched[key] = audit.get(key)
        source_address = str(enriched.get("source_address") or "")
        enriched["source_address_short"] = self._short_address(source_address)

        if audit.get("entered_at"):
            enriched["entered_at"] = audit.get("entered_at")
            if not closed:
                enriched["date"] = audit.get("entered_at")
        if closed:
            if audit.get("closed_at"):
                enriched["closed_at"] = audit.get("closed_at")
                enriched["date"] = audit.get("closed_at")
            if audit.get("exit_reason"):
                enriched["exit_reason"] = audit.get("exit_reason")
            if audit.get("exit_price") is not None and enriched.get("exit_price") is None:
                enriched["exit_price"] = self._format_score(safe_float(audit.get("exit_price")))

        signal_source = str(enriched.get("signal_source") or "").strip()
        lifecycle_state = str(enriched.get("lifecycle_state") or "").strip()
        position_lifecycle_state = str(enriched.get("position_lifecycle_state") or "").strip()
        note_parts = []
        if signal_source:
            note_parts.append(signal_source.replace("_", " "))
        if lifecycle_state:
            note_parts.append(f"lifecycle: {lifecycle_state}")
        if position_lifecycle_state:
            note_parts.append(f"account: {position_lifecycle_state}")
        if not source_address and signal_source:
            note_parts.append("source wallet unavailable in local ledger")
        if note_parts and not enriched.get("note"):
            enriched["note"] = " / ".join(note_parts)
        return enriched

    def _attach_live_entry_timestamps(self, positions: List[Dict], activity_rows: List[Dict]) -> List[Dict]:
        """Fill open-position entry times from recent Polymarket activity.

        The Data API positions endpoint returns exact timestamps for closed rows,
        but open rows often only carry a date. The activity endpoint contains the
        actual BUY/SELL timestamps, so derive the current open stretch without
        changing trading logic.
        """
        if not positions or not activity_rows:
            return positions

        def ts_value(row: Dict) -> int:
            try:
                return int(float(row.get("timestamp") or 0))
            except (TypeError, ValueError):
                return 0

        asset_lots: Dict[str, List[Dict[str, float]]] = {}
        slug_lots: Dict[tuple, List[Dict[str, float]]] = {}

        def add_lot(store: Dict[Any, List[Dict[str, float]]], key: Any, ts: int, size: float) -> None:
            if not key or size <= 0:
                return
            store.setdefault(key, []).append({"ts": float(ts), "size": float(size)})

        def consume_lot(store: Dict[Any, List[Dict[str, float]]], key: Any, size: float) -> None:
            if not key or size <= 0:
                return
            lots = store.get(key) or []
            remaining = float(size)
            while lots and remaining > 0:
                lot_size = safe_float(lots[0].get("size"))
                if lot_size <= remaining + 1e-9:
                    remaining -= lot_size
                    lots.pop(0)
                else:
                    lots[0]["size"] = lot_size - remaining
                    remaining = 0.0
            if lots:
                store[key] = lots
            else:
                store.pop(key, None)

        def entry_from_lots(store: Dict[Any, List[Dict[str, float]]], key: Any) -> int:
            lots = store.get(key) or []
            for lot in lots:
                if safe_float(lot.get("size")) > 1e-9:
                    return int(safe_float(lot.get("ts")))
            return 0

        for row in sorted(activity_rows, key=ts_value):
            ts = ts_value(row)
            if ts <= 0:
                continue
            side = str(row.get("side") or row.get("action") or "").upper()
            activity_type = str(row.get("type") or "").upper()
            if activity_type and activity_type not in {"TRADE", "ORDER"}:
                continue
            asset = self._live_position_asset(row)
            slug_key = self._live_position_slug_outcome(row)
            if not asset and not (slug_key[0] and slug_key[1]):
                continue
            size = safe_float(row.get("size") or row.get("amount") or row.get("balance"))
            if side == "BUY":
                add_lot(asset_lots, asset, ts, size)
                if slug_key[0] and slug_key[1]:
                    add_lot(slug_lots, slug_key, ts, size)
            elif side == "SELL":
                consume_lot(asset_lots, asset, size)
                if slug_key[0] and slug_key[1]:
                    consume_lot(slug_lots, slug_key, size)

        enriched: List[Dict] = []
        for row in positions:
            current_ts = ts_value(row)
            if current_ts > 0:
                enriched.append(row)
                continue
            entry_ts = 0
            asset = self._live_position_asset(row)
            if asset:
                entry_ts = entry_from_lots(asset_lots, asset)
            if not entry_ts:
                slug_key = self._live_position_slug_outcome(row)
                if slug_key[0] and slug_key[1]:
                    entry_ts = entry_from_lots(slug_lots, slug_key)
            if entry_ts:
                copied = dict(row)
                copied["timestamp"] = entry_ts
                copied["entryTimeSource"] = "polymarket_activity"
                enriched.append(copied)
            else:
                enriched.append(row)
        return enriched

    def _normalize_live_open_row(self, row: Dict) -> Dict:
        slug = str(self._first_present(row, ["slug", "eventSlug", "marketSlug"], ""))
        market = self._first_present(row, ["title", "market", "question"], "Unknown market")
        basis = self._live_cost_basis(row, closed=False)
        size = safe_float(basis.get("share_size"))
        entry_price = safe_float(basis.get("entry_price"))
        current_price = safe_float(self._first_present(row, ["curPrice", "currentPrice", "price"], 0.0))
        entry_amount = safe_float(basis.get("entry_amount"))
        market_value = safe_float(self._first_present(row, ["currentValue", "value", "marketValue"], 0.0))
        if market_value <= 0 and current_price > 0 and size > 0:
            market_value = round(current_price * size, 2)
        pnl_value = self._first_present(row, ["cashPnl", "unrealizedPnl", "pnl"], None)
        unrealized_usdc = safe_float(pnl_value) if pnl_value is not None else round(market_value - entry_amount, 2)
        pnl_pct = self._percent_points(
            self._first_present(row, ["percentPnl", "unrealizedPnlPct", "pnlPct"], None),
            already_percent=True,
        )
        if pnl_pct is None and entry_amount > 0:
            pnl_pct = round((unrealized_usdc / entry_amount) * 100, 2)
        ts = self._first_present(row, ["timestamp", "createdAt", "updatedAt"], "")
        if isinstance(ts, (int, float)) and ts > 0:
            ts = datetime.fromtimestamp(int(ts), tz=timezone.utc).isoformat()
        token_id = str(self._first_present(row, ["asset", "tokenId", "token_id"], ""))
        return {
            "position_id": str(self._first_present(row, ["asset", "tokenId", "conditionId"], "")),
            "token_id": token_id,
            "market": market,
            "market_slug": slug,
            "market_url": self._market_url(slug),
            "outcome": str(self._first_present(row, ["outcome", "outcomeName"], "")),
            "direction": "BUY",
            "status": "open",
            "status_label": "OPEN",
            "status_bucket": "open",
            "entry_price": self._format_score(entry_price),
            "current_price": self._format_score(current_price) if current_price > 0 else None,
            "share_size": self._format_score(size),
            "entry_amount": self._format_score(entry_amount),
            "cost_basis_source": basis.get("cost_basis_source") or "",
            "market_value_usdc": round(market_value, 2),
            "unrealized_pnl_pct": pnl_pct,
            "unrealized_pnl_usdc": round(unrealized_usdc, 2),
            "date": str(ts or ""),
            "entered_at": str(ts or ""),
            "source": "polymarket-data-api",
        }

    def _normalize_live_closed_row(self, row: Dict) -> Dict:
        slug = str(self._first_present(row, ["slug", "eventSlug", "marketSlug"], ""))
        market = self._first_present(row, ["title", "market", "question"], "Unknown market")
        basis = self._live_cost_basis(row, closed=True)
        size = safe_float(basis.get("share_size"))
        entry_amount = safe_float(basis.get("entry_amount"))
        entry_price = safe_float(basis.get("entry_price"))
        realized_pnl = safe_float(self._first_present(row, ["realizedPnl", "cashPnl", "pnl"], 0.0))
        realized_pct = round((realized_pnl / entry_amount) * 100, 2) if entry_amount > 0 else None
        ts = self._first_present(row, ["timestamp", "closedAt", "updatedAt"], "")
        if isinstance(ts, (int, float)) and ts > 0:
            ts = datetime.fromtimestamp(int(ts), tz=timezone.utc).isoformat()
        return {
            "position_id": str(self._first_present(row, ["asset", "tokenId", "conditionId"], "")),
            "market": market,
            "market_slug": slug,
            "token_id": str(self._first_present(row, ["asset", "tokenId", "token_id"], "")),
            "market_url": self._market_url(slug),
            "outcome": str(self._first_present(row, ["outcome", "outcomeName"], "")),
            "direction": "BUY",
            "status": "closed",
            "status_label": "CLOSED",
            "status_bucket": "closed",
            "entry_price": self._format_score(entry_price),
            "exit_price": None,
            "share_size": self._format_score(size),
            "entry_amount": self._format_score(entry_amount),
            "cost_basis_source": basis.get("cost_basis_source") or "",
            "realized_pnl_pct": realized_pct,
            "realized_pnl_usdc": round(realized_pnl, 2),
            "date": str(ts or ""),
            "closed_at": str(ts or ""),
            "exit_reason": "Polymarket closed position",
            "source": "polymarket-data-api",
        }

    @staticmethod
    def _v16_account_risk_summary(equity: Optional[float], high_watermark: float) -> Dict:
        if equity is None or high_watermark <= 0:
            return {}
        try:
            import lean_strategy as v16_strategy

            risk = v16_strategy.account_risk_kernel(float(equity), float(high_watermark))
        except Exception:
            return {}
        return {
            "active": True,
            "state": "CONTINUOUS_RISK",
            "kernel_type": "equity_growth_ticket_hwm_ceiling",
            "position_multiplier": round(risk.multiplier, 4),
            "position_cap_usdc": round(risk.usd_cap, 2),
            "growth_ticket_usdc": round(v16_strategy.growth_ticket_usdc(float(equity), float(high_watermark)), 2),
            "final_position_cap_usdc": round(v16_strategy.final_position_cap_usdc(float(equity), float(high_watermark)), 2),
            "cap_scope": "pre_ppi_base_amount",
            "drawdown_pct": round(risk.drawdown * 100.0, 2),
            "equity_usdc": round(float(equity), 2),
            "high_watermark_usdc": round(float(high_watermark), 2),
            "reason": "V16 equity growth ticket with HWM ceiling; final post-PPI ticket cap protects drawdown accounts.",
            "sizing_owner": "scheme_d_v16_ppi",
        }

    def load_live_positions_payload(self, publish_account_truth: bool = False) -> Dict:
        if publish_account_truth:
            return self._build_live_positions_payload(publish_account_truth=True)
        ttl = max(5, safe_int(os.getenv("POLYMARKET_DASHBOARD_LIVE_CACHE_SECONDS", "30"), 30))
        now = time.monotonic()
        if self._live_positions_cache is not None:
            if now - self._live_positions_cache_at >= ttl:
                self.prewarm_live_positions()
            return self._live_positions_cache
        with self._live_positions_lock:
            if self._live_positions_cache is not None:
                return self._live_positions_cache
            payload = self._build_live_positions_payload()
            self._live_positions_cache = payload
            self._live_positions_cache_at = time.monotonic()
            return payload

    def prewarm_live_positions(self) -> None:
        def refresh() -> None:
            if not self._live_positions_lock.acquire(blocking=False):
                return
            try:
                payload = self._build_live_positions_payload()
                self._live_positions_cache = payload
                self._live_positions_cache_at = time.monotonic()
            except Exception as exc:
                print(f"[dashboard] live positions refresh failed: {exc}")
            finally:
                self._live_positions_lock.release()

        threading.Thread(target=refresh, name="live-positions-refresh", daemon=True).start()

    def _build_live_positions_payload(self, publish_account_truth: bool = False) -> Dict:
        settings = self.load_trading_settings()
        wallet = self._wallet_summary(settings, include_balances=False)
        published_truth = load_json_if_exists(
            os.path.join(self.data_dir, "account-truth", "latest.json")
        ) or {}
        published_at = str(published_truth.get("generated_at") or "")
        published_age = None
        if published_at:
            published_ts = self._iso_timestamp_value(published_at)
            if published_ts > 0:
                published_age = max(0.0, datetime.now(timezone.utc).timestamp() - published_ts)
        published_account = (
            published_truth.get("account")
            if isinstance(published_truth.get("account"), dict)
            else {}
        )
        if published_age is not None and published_age <= 300 and published_account.get("cash_usdc") is not None:
            wallet["usdc"] = safe_float(published_account.get("cash_usdc"))
            wallet["pusd"] = wallet["usdc"]
            wallet["balance_source"] = "account_truth_snapshot"
            wallet["balance_snapshot_at"] = published_at
        else:
            wallet = self._wallet_summary(settings, include_balances=True)
        address = str(wallet.get("trading_address") or wallet.get("address") or "").strip().lower()
        errors: List[str] = []
        positions: List[Dict] = []
        open_rows: List[Dict] = []
        closed_rows: List[Dict] = []
        residual_rows: List[Dict] = []
        activity_rows: List[Dict] = []
        if address:
            requests_to_make = {
                "positions": (
                    "positions",
                    {"user": address, "limit": 100, "offset": 0, "sizeThreshold": 0},
                ),
                "closed-positions": (
                    "closed-positions",
                    {
                        "user": address,
                        "limit": 100,
                        "offset": 0,
                        "sortBy": "TIMESTAMP",
                        "sortDirection": "DESC",
                    },
                ),
                "activity": (
                    "activity",
                    {
                        "user": address,
                        "limit": 100,
                        "offset": 0,
                        "sortBy": "TIMESTAMP",
                        "sortDirection": "DESC",
                    },
                ),
            }
            with ThreadPoolExecutor(max_workers=len(requests_to_make)) as pool:
                futures = {
                    name: pool.submit(self._data_api_list, path, params, 100)
                    for name, (path, params) in requests_to_make.items()
                }
                positions, positions_error = futures["positions"].result()
                closed, closed_error = futures["closed-positions"].result()
                activity_rows, activity_error = futures["activity"].result()
            error = positions_error
            if error:
                errors.append(f"positions: {error}")
            error = closed_error
            if error:
                errors.append(f"closed-positions: {error}")
            error = activity_error
            if error:
                errors.append(f"activity: {error}")
            positions = self._attach_live_entry_timestamps(positions, activity_rows)
            audit_indexes = self._live_position_audit_indexes()
            residual_tokens = self._live_residual_tokens()
            residual_by_token = self._live_residual_by_token()
            for raw_row in positions:
                row = self._enrich_live_position_audit(
                    self._normalize_live_open_row(raw_row), audit_indexes, closed=False
                )
                token = str(row.get("token_id") or row.get("position_id") or "").strip()
                terminal_zero = self._live_position_is_terminal_zero_value(raw_row)
                if (token and token in residual_tokens) or terminal_zero:
                    copied = dict(row)
                    residual_record = residual_by_token.get(token) if token else {}
                    if isinstance(residual_record, dict):
                        for key in (
                            "residual_status",
                            "residual_reason",
                            "position_lifecycle_state",
                            "position_lifecycle_reason",
                            "position_lifecycle_updated_at",
                            "redeem_error",
                            "next_redeem_after",
                        ):
                            if residual_record.get(key) is not None:
                                copied[key] = residual_record.get(key)
                    copied["status"] = "residual"
                    copied["status_label"] = "RESIDUAL"
                    copied["status_bucket"] = "residual"
                    if terminal_zero:
                        copied["residual_reason"] = "terminal zero-value loser"
                        copied["terminal_zero_value"] = True
                        copied["note"] = copied.get("note") or "terminal zero-value account position"
                    else:
                        copied["note"] = copied.get("note") or "live account residual; waiting for redeem/reconcile"
                    residual_rows.append(copied)
                else:
                    open_rows.append(row)
            closed_rows = [
                self._enrich_live_position_audit(self._normalize_live_closed_row(row), audit_indexes, closed=True)
                for row in closed
            ]

        market_value = round(sum(safe_float(row.get("market_value_usdc")) for row in open_rows), 2)
        unrealized = round(sum(safe_float(row.get("unrealized_pnl_usdc")) for row in open_rows), 2)
        realized = round(sum(safe_float(row.get("realized_pnl_usdc")) for row in closed_rows), 2)
        execution_summary = self._live_execution_ledger_summary()
        usdc = wallet.get("usdc")
        configured_live_start = safe_float(
            (settings.get("settings") or {}).get("POLYMARKET_LIVE_INITIAL_BALANCE"),
            0.0,
        )
        trade_state = load_json_if_exists(os.path.join(self.data_dir, "trade-state.json")) or {}
        stored_truth = trade_state.get("live_account_truth") if isinstance(trade_state.get("live_account_truth"), dict) else {}
        residual_tokens = self._live_residual_tokens()
        residual_by_token = self._live_residual_by_token()
        active_value = 0.0
        redeemable_value = 0.0
        residual_value = 0.0
        total_position_value = 0.0
        terminal_zero_count = 0
        redeemable_count = 0
        residual_count = 0
        active_count = 0
        unpriced_count = 0
        no_orderbook_count = 0
        for raw_row in positions:
            if not isinstance(raw_row, dict):
                continue
            size = self._live_position_size(raw_row)
            if size <= 0:
                continue
            token = self._live_position_asset(raw_row)
            value = self._live_position_value(raw_row)
            price = safe_float(raw_row.get("curPrice") or raw_row.get("currentPrice") or raw_row.get("price"))
            if value <= 0 and price <= 0:
                unpriced_count += 1
            residual_record = residual_by_token.get(token, {}) if token else {}
            residual_status = str((residual_record or {}).get("residual_status") or "").lower()
            terminal_zero = self._live_position_is_terminal_zero_value(raw_row) or residual_status == "terminal_loss"
            if terminal_zero:
                terminal_zero_count += 1
                residual_count += 1
                continue
            total_position_value += value
            redeemable = self._api_bool(raw_row.get("redeemable")) or residual_status in {
                "pending_redeem",
                "no_orderbook_pending_settlement",
            }
            if token and token in residual_tokens:
                residual_count += 1
                residual_value += value
                if residual_status == "no_orderbook_pending_settlement":
                    no_orderbook_count += 1
                if redeemable:
                    redeemable_count += 1
                    redeemable_value += value
                continue
            if redeemable:
                redeemable_count += 1
                redeemable_value += value
                continue
            active_count += 1
            active_value += value

        truth_equity = round(safe_float(usdc) + total_position_value, 2) if usdc is not None else None
        equity = truth_equity
        if equity is not None and equity > 0:
            for row in open_rows:
                entry_exposure_pct = round((safe_float(row.get("entry_amount")) / equity) * 100.0, 2)
                value_exposure_pct = round((safe_float(row.get("market_value_usdc")) / equity) * 100.0, 2)
                row["entry_exposure_pct_of_equity"] = entry_exposure_pct
                row["market_value_pct_of_equity"] = value_exposure_pct
                row["is_large_relative_to_equity"] = entry_exposure_pct >= 25.0
                if row["is_large_relative_to_equity"]:
                    exposure_note = f"large exposure: {entry_exposure_pct:.2f}% of equity"
                    row["note"] = " / ".join([item for item in (row.get("note"), exposure_note) if item])
        truth_generated_at = utc_now_iso()
        stored_truth_at = str(stored_truth.get("generated_at") or "")
        snapshot_age_seconds = None
        if stored_truth_at:
            ts = self._iso_timestamp_value(stored_truth_at)
            if ts > 0:
                snapshot_age_seconds = round(datetime.now(timezone.utc).timestamp() - ts, 1)
        account_truth = {
            "source": "dashboard_live_account_cash_plus_positions",
            "generated_at": truth_generated_at,
            "stored_snapshot_at": stored_truth_at,
            "snapshot_age_seconds": snapshot_age_seconds,
            "cash_balance_usdc": usdc,
            "active_market_value_usdc": round(active_value, 2),
            "redeemable_value_usdc": round(redeemable_value, 2),
            "residual_value_usdc": round(residual_value, 2),
            "position_value_usdc": round(total_position_value, 2),
            "total_equity_usdc": truth_equity,
            "active_count": active_count,
            "residual_count": residual_count,
            "terminal_zero_count": terminal_zero_count,
            "redeemable_count": redeemable_count,
            "unpriced_count": unpriced_count,
            "no_orderbook_pending_count": no_orderbook_count,
            "stored_total_equity_usdc": stored_truth.get("total_equity_usdc"),
        }
        account_adjustments = self._account_adjustment_summary()
        account_risk_state = trade_state.get("account_risk_state") if isinstance(trade_state.get("account_risk_state"), dict) else {}
        if isinstance(account_risk_state, dict):
            account_risk_state = dict(account_risk_state)
            if equity is not None:
                account_risk_state["equity_usdc"] = equity
                initial = safe_float(account_risk_state.get("initial_balance_usdc") or configured_live_start)
                high_watermark = safe_float(account_risk_state.get("high_watermark_usdc"))
                if high_watermark > 0:
                    account_risk_state["drawdown_pct"] = round(max(0.0, (high_watermark - equity) / high_watermark) * 100.0, 2)
                if initial > 0:
                    account_risk_state["pnl_pct"] = round(((equity - initial) / initial) * 100.0, 2)
                account_risk_state["equity_source"] = "live_account_cash_plus_mark_to_market"
        high_watermark = safe_float(
            account_risk_state.get("high_watermark_usdc")
            or trade_state.get("live_equity_high_watermark_usdc")
        )
        v16_risk_state = self._v16_account_risk_summary(equity, high_watermark)
        if v16_risk_state:
            v16_risk_state["initial_balance_usdc"] = safe_float(
                account_risk_state.get("initial_balance_usdc") or configured_live_start
            )
            if v16_risk_state["initial_balance_usdc"] > 0 and equity is not None:
                v16_risk_state["pnl_pct"] = round(
                    ((equity - v16_risk_state["initial_balance_usdc"]) / v16_risk_state["initial_balance_usdc"]) * 100.0,
                    2,
                )
            v16_risk_state["equity_source"] = "live_account_cash_plus_mark_to_market"
            account_risk_state = v16_risk_state
        pending_lifecycle = [
            item for item in trade_state.get("pending_lifecycle_events", []) or []
            if isinstance(item, dict) and str(item.get("status") or "pending").lower() in {"pending", "unconfirmed"}
        ]
        quarantined_count = sum(
            1
            for item in trade_state.get("open_positions", []) or []
            if isinstance(item, dict)
            and str(item.get("execution_mode") or "").lower() == "live"
            and (
                str(item.get("position_lifecycle_state") or "").upper() == "QUARANTINED"
                or bool(item.get("quarantined"))
            )
        )
        total_return_pct = None
        total_pnl_usdc = None
        if configured_live_start > 0 and equity is not None:
            total_pnl_usdc = round(equity - configured_live_start, 2)
            total_return_pct = round((total_pnl_usdc / configured_live_start) * 100, 2)
        account_truth_plane: Dict[str, Any] = {}
        account_truth_output: Dict[str, Any] = {}
        try:
            truth_plane = AccountTruthPlane(
                os.path.join(self.data_dir, "cache", "polymarket_cache.sqlite")
            )
            account_truth_plane = truth_plane.build(
                current_positions=open_rows,
                residual_positions=residual_rows,
                managed_positions=trade_state.get("open_positions", []) or [],
                quarantined_positions=trade_state.get("quarantined_positions", []) or [],
                equity=equity,
                account_truth=account_truth,
                account_risk_state=account_risk_state,
            )
            open_rows = account_truth_plane.get("current_positions", open_rows)
            residual_rows = account_truth_plane.get("residual_positions", residual_rows)
            truth_output_dir = os.path.join(self.data_dir, "account-truth")
            if publish_account_truth:
                position_fetch_failed = any(str(error).startswith("positions:") for error in errors)
                if address and usdc is not None and not position_fetch_failed and not account_truth_plane.get("errors"):
                    account_truth_output = truth_plane.publish(
                        account_truth_plane,
                        output_dir=truth_output_dir,
                        account_truth=account_truth,
                    )
                else:
                    account_truth_output = truth_plane.load_published_status(truth_output_dir)
                    account_truth_output["published"] = False
                    account_truth_output["publish_reason"] = "live position or cash truth is unavailable"
            else:
                account_truth_output = truth_plane.load_published_status(truth_output_dir)
                account_truth_output["published_by_dashboard"] = False
                account_truth_output["publish_reason"] = "dedicated account-truth publisher owns writes"
        except Exception as exc:
            errors.append(f"account-truth-plane: {exc}")
        return {
            "generated_at": utc_now_iso(),
            "mode": settings.get("mode"),
            "read_only": settings.get("mode") != "live",
            "wallet": wallet,
            "live_account": {
                "starting_balance_usdc": round(configured_live_start, 2) if configured_live_start > 0 else None,
                "cash_balance_usdc": usdc,
                "market_value_usdc": round(total_position_value, 2),
                "active_market_value_usdc": market_value,
                "redeemable_value_usdc": round(redeemable_value, 2),
                "residual_value_usdc": round(residual_value, 2),
                "total_equity_usdc": equity,
                "total_pnl_usdc": total_pnl_usdc,
                "total_return_pct": total_return_pct,
                "account_risk_state": account_risk_state,
                "account_truth": account_truth,
                "account_adjustments": account_adjustments,
                "realized_pnl_usdc": realized,
                "unrealized_pnl_usdc": unrealized,
            },
            "summary": {
                "current_count": len(open_rows),
                "closed_count": len(closed_rows),
                "activity_count": len(activity_rows),
                "realized_pnl_usdc": realized,
                "unrealized_pnl_usdc": unrealized,
                "data_errors": errors,
                "residual_count": len(residual_rows),
                "ledger_closed_count": execution_summary.get("closed_count", 0),
                "ledger_win_rate": execution_summary.get("win_rate", 0.0),
                "pending_lifecycle_count": len(pending_lifecycle),
                "quarantined_count": quarantined_count,
            },
            "execution_summary": execution_summary,
            "account_truth_plane": account_truth_plane,
            "account_truth_output": account_truth_output,
            "pending_lifecycle_events": pending_lifecycle[-50:],
            "current_positions": open_rows,
            "closed_positions": closed_rows,
            "residual_positions": residual_rows,
            "state_only_positions": account_truth_plane.get("state_only_positions", []),
            "dry_run_legacy_positions": account_truth_plane.get("dry_run_legacy_positions", []),
            "historical_stale_positions": account_truth_plane.get("historical_stale_positions", []),
            "runtime_boundary_violations": account_truth_plane.get("runtime_boundary_violations", []),
            "recent_activity": activity_rows,
        }

    def _trend_lookup(self, trend_report: Dict) -> Dict[str, Dict]:
        lookup = {}
        for signal in trend_report.get("signals", []):
            market = signal.get("market") or ""
            if not market:
                continue
            facts = signal.get("facts", {}) or {}
            side, outcome = self._split_direction(facts.get("Direction", ""))
            lookup[self._opportunity_lookup_key(market, outcome, side)] = signal
            lookup.setdefault(self._opportunity_lookup_key(market), signal)
        return lookup


    def _opportunity_rows(self, actions: List[Dict], trend_report: Dict, watchlist_rows: List[Dict]) -> List[Dict]:
        watchlist_by_address = {str(row.get("address", "")).lower(): row for row in watchlist_rows}
        groups: Dict[tuple, Dict] = {}
        for action in actions:
            market = action.get("market") or "Unknown market"
            slug = action.get("market_slug") or ""
            side = (action.get("side") or action.get("direction") or "UNKNOWN").upper()
            outcome = str(action.get("outcome") or "")
            key = (slug or market, outcome, side)
            group = groups.setdefault(
                key,
                {
                    "id": re.sub(r"[^a-zA-Z0-9_-]+", "-", "|".join(key)).strip("-")[:160],
                    "market": market,
                    "market_slug": slug,
                    "market_url": self._market_url(slug),
                    "outcome": outcome,
                    "side": side,
                    "direction_label": f"{side} {outcome}".strip(),
                    "market_theme": action.get("market_theme") or action.get("primary_theme") or "General",
                    "total_usdc": 0.0,
                    "weighted_price_sum": 0.0,
                    "action_count": 0,
                    "latest_hours_ago": 9999.0,
                    "addresses": {},
                    "actions": [],
                },
            )
            size = safe_float(action.get("usdc_size"))
            price = safe_float(action.get("price"))
            group["total_usdc"] += size
            group["weighted_price_sum"] += size * price
            group["action_count"] += 1
            group["latest_hours_ago"] = min(group["latest_hours_ago"], safe_float(action.get("hours_ago"), 9999.0))
            address = action.get("address") or ""
            row = group["addresses"].setdefault(
                address,
                {
                    "address": address,
                    "address_short": action.get("address_short") or (f"{address[:10]}...{address[-6:]}" if address else "n/a"),
                    "profile_url": self._profile_url(address),
                    "polygonscan_url": self._polygonscan_url(address),
                    "watch_rank": safe_int(action.get("watch_rank")),
                    "quality_score": self._format_score(action.get("quality_score")),
                    "tracking_priority": self._format_score(action.get("tracking_priority")),
                    "total_usdc": 0.0,
                    "action_count": 0,
                    "latest_hours_ago": 9999.0,
                },
            )
            row["total_usdc"] = round(row["total_usdc"] + size, 2)
            row["action_count"] += 1
            row["latest_hours_ago"] = min(row["latest_hours_ago"], safe_float(action.get("hours_ago"), 9999.0))
            group["actions"].append(
                {
                    "address": address,
                    "address_short": row["address_short"],
                    "profile_url": row["profile_url"],
                    "polygonscan_url": row["polygonscan_url"],
                    "transaction_hash": action.get("transaction_hash") or "",
                    "transaction_url": self._tx_url(action.get("transaction_hash") or ""),
                    "watch_rank": row["watch_rank"],
                    "quality_score": row["quality_score"],
                    "side": side,
                    "outcome": outcome,
                    "price": price,
                    "usdc_size": round(size, 2),
                    "hours_ago": self._format_score(action.get("hours_ago")),
                    "timestamp_text": action.get("timestamp_text") or "",
                }
            )

        trend_by_market = self._trend_lookup(trend_report)

        # Keep the UI path fast. Tradeability is enforced by the pipeline and
        # executor; optional dashboard lookups are only for manual diagnostics.
        slugs = set(g["market_slug"] for g in groups.values() if g["market_slug"])
        if os.getenv("POLYMARKET_DASHBOARD_MARKET_READINESS_LOOKUP", "0") == "1":
            tradeable_slugs = self._fetch_market_readiness(slugs)
        else:
            tradeable_slugs = {slug: True for slug in slugs}

        rows = []
        now_ts = int(datetime.now(timezone.utc).timestamp())
        for group in groups.values():
            # Filter out markets that are not ready/funded on Polymarket
            if group["market_slug"] and not tradeable_slugs.get(group["market_slug"]):
                continue
            avg_price = group["weighted_price_sum"] / group["total_usdc"] if group["total_usdc"] else 0.0
            signal = trend_by_market.get(self._opportunity_lookup_key(group["market"], group["outcome"], group["side"]))
            if not signal and not group["outcome"]:
                signal = trend_by_market.get(self._opportunity_lookup_key(group["market"]))
            signal = signal or {}
            facts = signal.get("facts", {}) if signal else {}
            report_current_price = self._fact_float(facts.get("Current price", ""))
            if signal and report_current_price and avg_price and abs(report_current_price - avg_price) > 0.18:
                signal = {}
                facts = {}
            addresses = list(group["addresses"].values())
            addresses.sort(key=lambda item: item["total_usdc"], reverse=True)
            group["actions"].sort(key=lambda item: (item["hours_ago"], -item["usdc_size"]))
            distinct_addresses = len(addresses)
            model_rows = [
                watchlist_by_address.get(str(address).lower(), {})
                for address in unique_addresses(group["actions"])
            ]
            edge = self.follow_edge_model.evaluate(
                group["actions"],
                [row for row in model_rows if row],
                str(facts.get("Signal tier") or "recent_flow").split(" ", 1)[0],
            )
            report_bucket = self._decision_bucket(signal.get("decision")) if signal else ""
            bucket = report_bucket or edge.decision
            decision = signal.get("decision") or bucket
            if edge.decision == "follow" and not signal:
                bucket = "observe"
                decision = "observe"
                edge.reason = edge.reason + " | not present in latest trend report; keep as observe until the next trend filter confirms it"
            if signal:
                reason_suffix = ""
                if edge.decision != bucket and bucket == "follow":
                    reason_suffix = " | confirmed by latest trend report"
                edge.reason = edge.reason + reason_suffix
            score = (
                {"follow": 100, "observe": 60, "skip": 15}.get(bucket, 20)
                + min(group["total_usdc"] / 1000.0, 25)
                + min(distinct_addresses * 8, 25)
                + max(0.0, 20.0 - group["latest_hours_ago"])
                + max(edge.net_edge * 100.0, -20.0)
            )
            reason = edge.reason
            rows.append(
                {
                    "id": group["id"],
                    "market": group["market"],
                    "market_slug": group["market_slug"],
                    "market_url": group["market_url"],
                    "outcome": group["outcome"],
                    "side": group["side"],
                    "direction_label": group["direction_label"],
                    "market_theme": group["market_theme"],
                    "decision": bucket,
                    "raw_decision": decision,
                    "signal_tier": facts.get("Signal tier") or "recent_flow",
                    "strength": self._fact_float(facts.get("Strength", "")),
                    "report_decision": signal.get("decision") or "",
                    "rule_review_decision": facts.get("Rule review decision") or "",
                    "execution_error": facts.get("Execution error") or "",
                    "executed_amount": facts.get("Executed amount") or "",
                    "execution_ref": facts.get("Execution ref") or "",
                    "execution_mode": facts.get("Execution mode") or "",
                    "follow_edge": edge.net_edge,
                    "estimated_win_prob": edge.estimated_win_prob,
                    "current_price": edge.current_price,
                    "smart_avg_price": edge.smart_avg_price,
                    "remaining_profit": edge.remaining_profit,
                    "follow_confidence": edge.confidence,
                    "cost_buffer": edge.cost_buffer,
                    "edge_components": edge.components,
                    "edge_blockers": edge.blockers,
                    "edge_positives": edge.positives,
                    "total_usdc": round(group["total_usdc"], 2),
                    "avg_price": round(avg_price, 4),
                    "latest_hours_ago": round(group["latest_hours_ago"], 2),
                    "action_count": group["action_count"],
                    "distinct_addresses": distinct_addresses,
                    "entry_guidance": facts.get("Entry guidance") or edge.reason,
                    "suggested_size": facts.get("Suggested size") or (f"${edge.recommended_size:,.0f}" if edge.recommended_size else ""),
                    "stop_loss": facts.get("Stop loss") or f"{edge.stop_loss_price:.2f}",
                    "take_profit": facts.get("Take profit") or f"{edge.take_profit_price:.2f}",
                    "risk_note": facts.get("Risk note") or "; ".join(edge.blockers[:3]),
                    "reason": reason,
                    "addresses": addresses[:8],
                    "actions": group["actions"][:20],
                    "score": round(score, 2),
                }
            )
        rows.sort(key=lambda item: ({"follow": 3, "observe": 2, "skip": 1}.get(item["decision"], 0), item["score"]), reverse=True)
        return rows[:30]

    def _v16_decision_rows(self, limit: int = 50) -> List[Dict]:
        """Expose the actual production decision chain without re-scoring it."""
        cache_path = os.getenv(
            "POLYMARKET_CACHE_DB",
            os.path.join(self.data_dir, "cache", "polymarket_cache.sqlite"),
        )
        if not os.path.exists(cache_path):
            return []

        try:
            with sqlite3.connect(cache_path, timeout=10) as conn:
                conn.row_factory = sqlite3.Row
                audit_columns = {
                    row[1] for row in conn.execute("PRAGMA table_info(decision_queue)").fetchall()
                }

                def audit_expr(name: str) -> str:
                    return f"d.{name}" if name in audit_columns else "NULL"

                rows = conn.execute(
                    f"""
                    SELECT
                        d.decision_id, d.market_slug, d.market_title, d.outcome,
                        d.direction, d.entry_price, d.insider_score, d.insider_tier,
                        d.candidate_addresses, d.scored_at, d.processed,
                        {audit_expr("v16_action")} AS v16_action,
                        {audit_expr("v16_reason")} AS v16_reason,
                        COALESCE(t.base_amount_usdc, {audit_expr("v16_base_amount_usdc")}) AS base_amount_usdc,
                        COALESCE(t.amount_usdc, {audit_expr("v16_final_amount_usdc")}) AS amount_usdc,
                        COALESCE(t.w_current, {audit_expr("v16_w_current")}) AS w_current,
                        COALESCE(t.edge, {audit_expr("v16_edge")}) AS edge,
                        COALESCE(t.kelly_f, {audit_expr("v16_kelly_f")}) AS kelly_f,
                        COALESCE(t.ppi, {audit_expr("v16_ppi")}) AS ppi,
                        COALESCE(t.ppi_size_mult, {audit_expr("v16_ppi_size_mult")}) AS ppi_size_mult,
                        COALESCE(t.ppi_action, {audit_expr("v16_ppi_action")}) AS ppi_action,
                        COALESCE(t.ppi_reason, {audit_expr("v16_ppi_reason")}) AS ppi_reason,
                        t.intent_id, t.status AS intent_status, t.status_reason,
                        t.execution_mode, t.confirmed_at
                    FROM decision_queue d
                    LEFT JOIN trade_intent t ON t.intent_id = (
                        SELECT MAX(t2.intent_id)
                        FROM trade_intent t2
                        WHERE t2.decision_id = d.decision_id
                    )
                    ORDER BY d.scored_at DESC, d.decision_id DESC
                    LIMIT ?
                    """,
                    (limit,),
                ).fetchall()
        except Exception as exc:
            print(f"v16 decision dashboard query failed: {exc}")
            return []

        now_ts = int(time.time())
        result = []
        for row in rows:
            addresses = []
            try:
                addresses = json.loads(row["candidate_addresses"] or "[]")
            except Exception:
                addresses = []

            intent_status = str(row["intent_status"] or "").upper()
            v16_action = str(row["v16_action"] or "").lower()
            if intent_status:
                decision_status = intent_status
                decision_reason = row["status_reason"] or row["v16_reason"] or "V16/PPI 已生成执行意图"
            elif v16_action == "skip":
                decision_status = "V16_BLOCKED"
                decision_reason = row["v16_reason"] or "V16 已拒绝该候选"
            elif safe_int(row["processed"]):
                decision_status = "HISTORICAL_NO_AUDIT"
                decision_reason = "历史 V16 决策生成于审计启用前，未保存具体拒绝原因"
            else:
                decision_status = "WAITING_V16"
                decision_reason = "等待 V16 评估"

            scored_at = safe_int(row["scored_at"])
            result.append(
                {
                    "id": f"v16:{row['decision_id']}",
                    "decision_id": row["decision_id"],
                    "market": row["market_title"] or row["market_slug"] or "--",
                    "market_slug": row["market_slug"] or "",
                    "market_url": (
                        f"https://polymarket.com/event/{row['market_slug']}"
                        if row["market_slug"] else ""
                    ),
                    "outcome": row["outcome"] or "",
                    "side": row["direction"] or "",
                    "entry_price": row["entry_price"],
                    "tier": row["insider_tier"] or "",
                    "score": row["insider_score"],
                    "distinct_addresses": len(addresses),
                    "addresses": addresses[:8],
                    "latest_hours_ago": round(max(0, now_ts - scored_at) / 3600.0, 2) if scored_at else None,
                    "scored_at": datetime.fromtimestamp(scored_at, timezone.utc).isoformat() if scored_at else None,
                    "decision_status": decision_status,
                    "decision_reason": decision_reason,
                    "intent_id": row["intent_id"],
                    "base_amount_usdc": row["base_amount_usdc"],
                    "amount_usdc": row["amount_usdc"],
                    "w_current": row["w_current"],
                    "edge": row["edge"],
                    "kelly_f": row["kelly_f"],
                    "ppi": row["ppi"],
                    "ppi_size_mult": row["ppi_size_mult"],
                    "ppi_action": row["ppi_action"] or "",
                    "ppi_reason": row["ppi_reason"] or "",
                    "source_pipeline": "scheme_d_v16_ppi",
                }
            )
        return result

    def load_insider_payload(self) -> Dict:
        insider_path = latest_glob(self.data_dir, "insider-signals-", ".json")
        insider_md_path = latest_glob(self.data_dir, "insider-signals-", ".md")
        legacy_payload = load_json_if_exists(insider_path) or {}
        rows = self._v16_decision_rows()
        confirmed_statuses = {"CONFIRMED", "CLOSED"}
        blocked_statuses = {"V16_BLOCKED", "SKIPPED", "DUPLICATE_SUPPRESSED", "FAILED_FINAL"}
        payload = {
            "success": True,
            "generated_at": utc_now_iso(),
            "pipeline": "SchemeD scanner -> V16 score/tier/edge -> PPI sizing overlay -> executor",
            "summary": {
                "total_signals": len(rows),
                "highly_suspicious": sum(1 for row in rows if row["tier"] == "highly_suspicious"),
                "intents_created": sum(1 for row in rows if row["intent_id"] is not None),
                "confirmed": sum(1 for row in rows if row["decision_status"] in confirmed_statuses),
                "blocked_or_skipped": sum(1 for row in rows if row["decision_status"] in blocked_statuses),
            },
            "signals": rows,
            "auxiliary_detection_report": {
                "summary": legacy_payload.get("summary", {}),
                "note": "Auxiliary detector artifact only; it does not represent current V16/PPI order decisions.",
            },
        }
        payload["artifacts"] = {
            "insider_json": self._artifact_info(insider_path),
            "insider_report": self._artifact_info(insider_md_path),
        }
        return payload

    def load_opportunities_payload(self) -> Dict:
        """Compatibility payload for account/position UI state.

        The smart-money opportunity board has been retired. This endpoint stays
        because the dashboard bootstrap and position pages use it for trading
        settings, system-control state, and local ledger rows.
        """
        trade_state_path = os.path.join(self.data_dir, "trade-state.json")
        insider_path = latest_glob(self.data_dir, "insider-signals-", ".json")
        trade_state = load_json_if_exists(trade_state_path) or {
            "open_positions": [],
            "closed_positions": [],
            "daily_traded": 0.0,
        }
        settings = self.load_trading_settings()
        wallet = self._wallet_summary(settings)
        ledger_closed_positions = self._load_closed_position_ledger()
        trade_state = dict(trade_state)
        trade_state["open_positions"] = [
            row
            for row in trade_state.get("simulation_open_positions", []) or []
            if isinstance(row, dict) and is_dry_run_position(row)
        ]
        trade_state["closed_positions"] = [
            row
            for row in trade_state.get("closed_positions", []) or []
            if isinstance(row, dict) and is_dry_run_position(row)
        ]
        ledger_closed_positions = [
            row
            for row in ledger_closed_positions
            if isinstance(row, dict) and is_dry_run_position(row)
        ]
        positions, current_positions, closed_positions, stale_positions, position_summary = self._position_rows(
            trade_state,
            ledger_closed_positions,
        )
        dry_run_account = self._dry_run_account_summary(
            settings,
            wallet,
            trade_state,
            ledger_closed_positions,
            current_positions,
        )
        return {
            "generated_at": utc_now_iso(),
            "summary": {
                "follow_count": 0,
                "observe_count": 0,
                "total_opportunities": 0,
                "tracked_actions": 0,
                "open_positions": position_summary.get("open_count", 0),
                "closed_positions": position_summary.get("closed_count", 0),
                "daily_traded": self._format_score(trade_state.get("daily_traded")),
                "has_actionable": False,
            },
            "wallet": wallet,
            "system_control": self.load_system_control(),
            "trading_settings": settings,
            "dry_run_account": dry_run_account,
            "position_summary": position_summary,
            "positions": positions,
            "current_positions": current_positions,
            "closed_positions": closed_positions,
            "stale_positions": stale_positions,
            "opportunities": [],
            "artifacts": {
                "insider_signals": self._artifact_info(insider_path),
                "trade_state": self._artifact_info(trade_state_path),
                "dry_run_ledger": self._ledger_artifact_info(),
            },
        }

    def load_dashboard_payload(self) -> Dict:
        insider_path = latest_glob(self.data_dir, "insider-signals-", ".json")
        insider_report_path = latest_glob(self.data_dir, "insider-signals-", ".md")
        trade_state_path = os.path.join(self.data_dir, "trade-state.json")
        latest_log_path = latest_glob(self.logs_dir, "run-", ".log") if os.path.isdir(self.logs_dir) else None

        insider_payload = load_json_if_exists(insider_path) or {}
        trade_state = load_json_if_exists(trade_state_path) or {
            "open_positions": [],
            "closed_positions": [],
            "daily_traded": 0.0,
        }

        signals = insider_payload.get("signals", []) if isinstance(insider_payload, dict) else []
        ledger_closed_positions = self._load_closed_position_ledger()
        settings = self.load_trading_settings()
        # The status endpoint reports scheduler/freshness and must not wait on
        # live RPC wallet balance calls. Live account truth has its own endpoint.
        wallet = {"mode": settings.get("mode", "dry-run")}
        trade_state = dict(trade_state)
        trade_state["open_positions"] = [
            row
            for row in trade_state.get("simulation_open_positions", []) or []
            if isinstance(row, dict) and is_dry_run_position(row)
        ]
        trade_state["closed_positions"] = [
            row
            for row in trade_state.get("closed_positions", []) or []
            if isinstance(row, dict) and is_dry_run_position(row)
        ]
        ledger_closed_positions = [
            row
            for row in ledger_closed_positions
            if isinstance(row, dict) and is_dry_run_position(row)
        ]
        # Status is observability-only: do not invoke live pricing or rebuild
        # account valuation just to render scheduler/data freshness.
        current_positions = trade_state.get("open_positions", []) or []
        closed_positions = ledger_closed_positions[-10:]
        stale_positions: List[Dict] = []
        position_summary = {
            "open_count": len(current_positions),
            "current_count": len(current_positions),
            "closed_count": len(ledger_closed_positions),
        }
        dry_run_account: Dict = {}

        return {
            "generated_at": utc_now_iso(),
            "project_root": self.project_root,
            "notifications_mode": "disabled",
            "system_control": self.load_system_control(),
            "overview": {
                "insider_signals": safe_int(insider_payload.get("summary", {}).get("total_signals", len(signals))),
                "insider_highly_suspicious": safe_int(insider_payload.get("summary", {}).get("highly_suspicious")),
                "insider_watch": safe_int(insider_payload.get("summary", {}).get("watch")),
                "open_positions": position_summary.get("open_count", 0),
                "closed_positions": position_summary.get("closed_count", 0),
                "daily_traded": self._format_score(trade_state.get("daily_traded")),
            },
            "themes": [],
            "hot_markets": [],
            "artifacts": {
                "insider_signals": self._artifact_info(insider_path),
                "insider_report": self._artifact_info(insider_report_path),
                "trade_state": self._artifact_info(trade_state_path),
                "dry_run_ledger": self._ledger_artifact_info(),
                "latest_log": self._artifact_info(latest_log_path),
            },
            "cache_freshness": self._cache_freshness(),
            "watchlist": [],
            "recent_actions": [],
            "top_candidates": [],
            "trend_report": {},
            "rule_review_report": {},
            "trade_state": {
                "open_positions": current_positions,
                "closed_positions": closed_positions[-10:],
                "stale_positions": stale_positions,
            },
            "dry_run_account": dry_run_account,
            "position_summary": position_summary,
            "scheduler": self._scheduler_rows(),
            "trading_settings": settings,
        }


def make_handler(loader: DashboardDataLoader, static_root: str):
    class DashboardHandler(BaseHTTPRequestHandler):
        server_version = "PolymarketDashboard/1.0"

        def _send_json(self, payload: Dict, status: HTTPStatus = HTTPStatus.OK):
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                return

        def _send_bytes(self, content: bytes, content_type: str, status: HTTPStatus = HTTPStatus.OK):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            try:
                self.wfile.write(content)
            except (BrokenPipeError, ConnectionResetError):
                return

        def _serve_static(self, relative_path: str):
            safe_path = os.path.normpath(relative_path).lstrip("/\\")
            if safe_path.startswith(".."):
                self.send_error(HTTPStatus.NOT_FOUND)
                return
            abs_path = os.path.join(static_root, safe_path)
            if not os.path.isfile(abs_path):
                self.send_error(HTTPStatus.NOT_FOUND)
                return
            with open(abs_path, "rb") as handle:
                data = handle.read()
            mime = mimetypes.guess_type(abs_path)[0] or "application/octet-stream"
            self._send_bytes(data, mime)

        def _serve_artifact(self, basename: str):
            safe_name = os.path.basename(basename)
            abs_path = os.path.join(loader.data_dir, safe_name)
            if not os.path.isfile(abs_path):
                self.send_error(HTTPStatus.NOT_FOUND)
                return
            with open(abs_path, "rb") as handle:
                data = handle.read()
            mime = mimetypes.guess_type(abs_path)[0] or "application/octet-stream"
            self._send_bytes(data, mime)

        def _read_json_body(self) -> Dict:
            length = int(self.headers.get("Content-Length", "0") or "0")
            if length <= 0:
                return {}
            if length > 65536:
                raise ValueError("request body is too large")
            return json.loads(self.rfile.read(length).decode("utf-8"))

        def do_GET(self):
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            if path == "/":
                self._serve_static("index.html")
                return
            if path in {"/settings", "/settings.html"}:
                self._serve_static("settings.html")
                return
            if path.startswith("/assets/"):
                self._serve_static(path.lstrip("/"))
                return
            if path == "/api/dashboard":
                self._send_json(loader.load_dashboard_payload())
                return
            if path == "/api/opportunities":
                self._send_json(loader.load_opportunities_payload())
                return
            if path == "/api/insider-signals":
                self._send_json(loader.load_insider_payload())
                return
            if path == "/api/live-positions":
                self._send_json(loader.load_live_positions_payload())
                return
            if path == "/api/trading-settings":
                self._send_json(loader.load_trading_settings())
                return
            if path == "/api/system-control":
                self._send_json(loader.load_system_control())
                return
            if path == "/healthz":
                self._send_json({"ok": True, "generated_at": utc_now_iso()})
                return
            if path.startswith("/artifacts/"):
                self._serve_artifact(urllib.parse.unquote(path.split("/", 2)[-1]))
                return
            self.send_error(HTTPStatus.NOT_FOUND)

        def do_POST(self):
            parsed = urllib.parse.urlparse(self.path)
            if parsed.path not in {"/api/trading-settings", "/api/test-wallet", "/api/system-control", "/api/live-control", "/api/live-liquidate"}:
                self.send_error(HTTPStatus.NOT_FOUND)
                return
            try:
                payload = self._read_json_body()
                if parsed.path == "/api/trading-settings":
                    result = loader.update_trading_settings(
                        payload,
                        client_host=self.client_address[0],
                        admin_token=self.headers.get("X-Admin-Token", ""),
                    )
                elif parsed.path == "/api/system-control":
                    result = loader.update_system_control(
                        payload,
                        client_host=self.client_address[0],
                        admin_token=self.headers.get("X-Admin-Token", ""),
                    )
                elif parsed.path == "/api/live-control":
                    result = loader.update_live_control(
                        payload,
                        client_host=self.client_address[0],
                        admin_token=self.headers.get("X-Admin-Token", ""),
                    )
                elif parsed.path == "/api/live-liquidate":
                    result = loader.update_live_liquidation(
                        payload,
                        client_host=self.client_address[0],
                        admin_token=self.headers.get("X-Admin-Token", ""),
                    )
                else:
                    result = loader.test_wallet_settings(
                        payload,
                        client_host=self.client_address[0],
                        admin_token=self.headers.get("X-Admin-Token", ""),
                    )
            except Exception as exc:
                self._send_json({"success": False, "error": str(exc)}, HTTPStatus.BAD_REQUEST)
                return
            if parsed.path == "/api/test-wallet" and "checks" in result:
                status = HTTPStatus.OK
            else:
                status = HTTPStatus.OK if result.get("success") else HTTPStatus.FORBIDDEN
            self._send_json(result, status)

        def log_message(self, format: str, *args):
            print(f"[dashboard] {self.address_string()} - {format % args}")

    return DashboardHandler


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default=os.getenv("POLYMARKET_DASHBOARD_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.getenv("POLYMARKET_DASHBOARD_PORT", "8787")))
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    static_root = os.path.join(project_root, "dashboard")
    loader = DashboardDataLoader(project_root=project_root)
    loader.prewarm_live_positions()
    handler = make_handler(loader, static_root)
    server = ThreadingHTTPServer((args.host, args.port), handler)
    print(f"[dashboard] serving {project_root} on http://{args.host}:{args.port}")
    server.serve_forever()


if __name__ == "__main__":
    main()
