"""Auditable, evidence-gated Polymarket trading core.

The package is deliberately independent from the legacy Scheme D/V16 action
path.  It is safe-by-default: callers must explicitly use ``LIVE`` mode and
provide a valid, short-lived live arm before an execution adapter may submit
an order.
"""

from .contracts import (
    CanonicalEvent,
    ExecutionMode,
    Fill,
    IntentStatus,
    LedgerLine,
    PositionStatus,
    SignalDecision,
    TradeIntent,
)
from .database import TradingCoreDB

__all__ = [
    "CanonicalEvent",
    "ExecutionMode",
    "Fill",
    "IntentStatus",
    "LedgerLine",
    "PositionStatus",
    "SignalDecision",
    "TradeIntent",
    "TradingCoreDB",
]
