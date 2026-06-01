from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import requests
from eth_account import Account
from web3 import Web3

from data_cache import PolymarketDataCache
from dry_run_accounting import dry_run_account_truth
from pipeline_utils import safe_float, safe_int
from price_resolver import PriceResolver
from position_lifecycle_kernel import (
    ACCOUNT_ADOPTED,
    ACTIVE_MANAGED,
    CLOSED,
    ENTRY_SUBMITTED,
    EXIT_PENDING,
    QUARANTINED,
    SETTLED_REDEEMABLE,
    TERMINAL_LOSS,
    apply_state as apply_position_lifecycle_state,
    ensure_state_schema,
    utc_now_iso as lifecycle_utc_now_iso,
)
from trading_control import is_trading_paused


POLYGON_RPC_CANDIDATES = [
    os.getenv("POLYGON_RPC_URL", "").strip(),
    "https://polygon.publicnode.com",
    "https://polygon.drpc.org",
    "https://polygon.api.onfinality.io/public",
]
GAMMA_API = "https://gamma-api.polymarket.com"
DATA_API = "https://data-api.polymarket.com"
CLOB_HOST = "https://clob.polymarket.com"
CHAIN_ID = 137

USDCE_CONTRACT = Web3.to_checksum_address("0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174")
USDC_CONTRACT = Web3.to_checksum_address("0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB")
COLLATERAL_ONRAMP_CONTRACT = Web3.to_checksum_address("0x93070a847efEf7F70739046A929D47a521F5B8ee")
CONDITIONAL_TOKENS_CONTRACT = Web3.to_checksum_address("0x4D97DCd97eC945f40cF65F87097ACe5EA0476045")
NEG_RISK_ADAPTER_CONTRACT = Web3.to_checksum_address("0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296")
USDC_APPROVAL_SPENDERS = [
    Web3.to_checksum_address("0xE111180000d2663C0091e4f400237545B87B996B"),
    Web3.to_checksum_address("0xe2222d279d744050d28e00520010520000310F59"),
    Web3.to_checksum_address("0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296"),
]
USDC_ABI = [
    {
        "constant": True,
        "inputs": [{"name": "_owner", "type": "address"}],
        "name": "balanceOf",
        "outputs": [{"name": "balance", "type": "uint256"}],
        "type": "function",
    },
    {
        "constant": False,
        "inputs": [
            {"name": "_spender", "type": "address"},
            {"name": "_value", "type": "uint256"},
        ],
        "name": "approve",
        "outputs": [{"name": "", "type": "bool"}],
        "type": "function",
    },
    {
        "constant": True,
        "inputs": [
            {"name": "_owner", "type": "address"},
            {"name": "_spender", "type": "address"},
        ],
        "name": "allowance",
        "outputs": [{"name": "", "type": "uint256"}],
        "type": "function",
    },
]
COLLATERAL_ONRAMP_ABI = [
    {
        "inputs": [
            {"name": "_asset", "type": "address"},
            {"name": "_to", "type": "address"},
            {"name": "_amount", "type": "uint256"},
        ],
        "name": "wrap",
        "outputs": [],
        "stateMutability": "nonpayable",
        "type": "function",
    }
]
CONDITIONAL_TOKENS_ABI = [
    {
        "inputs": [
            {"name": "account", "type": "address"},
            {"name": "id", "type": "uint256"},
        ],
        "name": "balanceOf",
        "outputs": [{"name": "", "type": "uint256"}],
        "stateMutability": "view",
        "type": "function",
    },
    {
        "inputs": [
            {"name": "collateralToken", "type": "address"},
            {"name": "parentCollectionId", "type": "bytes32"},
            {"name": "conditionId", "type": "bytes32"},
            {"name": "indexSets", "type": "uint256[]"},
        ],
        "name": "redeemPositions",
        "outputs": [],
        "stateMutability": "nonpayable",
        "type": "function",
    },
    {
        "inputs": [
            {"name": "parentCollectionId", "type": "bytes32"},
            {"name": "conditionId", "type": "bytes32"},
            {"name": "indexSet", "type": "uint256"},
        ],
        "name": "getCollectionId",
        "outputs": [{"name": "", "type": "bytes32"}],
        "stateMutability": "view",
        "type": "function",
    },
    {
        "inputs": [
            {"name": "collateralToken", "type": "address"},
            {"name": "collectionId", "type": "bytes32"},
        ],
        "name": "getPositionId",
        "outputs": [{"name": "", "type": "uint256"}],
        "stateMutability": "pure",
        "type": "function",
    },
]
NEG_RISK_ADAPTER_ABI = [
    {
        "inputs": [
            {"name": "_conditionId", "type": "bytes32"},
            {"name": "_amounts", "type": "uint256[]"},
        ],
        "name": "redeemPositions",
        "outputs": [],
        "stateMutability": "nonpayable",
        "type": "function",
    }
]


@dataclass
class TradeConfig:
    data_dir: str = "data"
    max_single_trade: float = 1000.0
    live_initial_balance: float = 0.0
    account_risk_state_active: bool = True
    account_profit_lock_ratio: float = 0.50
    account_protect_drawdown_pct: float = 0.12
    account_recovery_drawdown_pct: float = 0.28
    account_attack_multiplier: float = 1.00
    account_normal_multiplier: float = 0.85
    account_protect_multiplier: float = 0.60
    account_recovery_multiplier: float = 0.35
    max_market_exposure: float = 0.0
    market_exposure_equity_pct: float = 0.20
    dry_run_initial_balance: float = 10000.0
    dry_run_ledger_retention_days: int = 730
    min_balance_usdc: float = 100.0
    min_balance_matic: float = 1.0
    collateral_approval_usdc: float = 0.0
    auto_wrap_usdce_to_pusd: bool = True
    auto_wrap_buffer_usdc: float = 25.0
    auto_wrap_max_usdc: float = 1000.0
    auto_redeem_resolved: bool = True
    auto_redeem_min_size: float = 0.000001
    auto_redeem_max_positions: int = 20
    clob_min_order_usdc: float = 0.01
    min_trend_strength: float = 75.0
    poll_attempts: int = 8
    poll_delay_seconds: int = 2
    request_timeout: int = 20
    dry_run: bool = False

    @staticmethod
    def _env_float(name: str, default: float) -> float:
        try:
            return float(os.getenv(name, str(default)))
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _env_int(name: str, default: int) -> int:
        try:
            return int(float(os.getenv(name, str(default))))
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _env_bool(name: str, default: bool) -> bool:
        value = os.getenv(name)
        if value is None:
            return default
        return str(value).strip().lower() in {"1", "true", "yes", "on"}

    @classmethod
    def from_env(cls, data_dir: str = "data") -> "TradeConfig":
        return cls(
            data_dir=data_dir,
            max_single_trade=cls._env_float("POLYMARKET_MAX_SINGLE_TRADE", 1000.0),
            live_initial_balance=cls._env_float("POLYMARKET_LIVE_INITIAL_BALANCE", 0.0),
            account_risk_state_active=cls._env_bool("POLYMARKET_ACCOUNT_RISK_STATE_ACTIVE", True),
            account_profit_lock_ratio=cls._env_float("POLYMARKET_ACCOUNT_PROFIT_LOCK_RATIO", 0.50),
            account_protect_drawdown_pct=cls._env_float("POLYMARKET_ACCOUNT_PROTECT_DRAWDOWN_PCT", 0.12),
            account_recovery_drawdown_pct=cls._env_float("POLYMARKET_ACCOUNT_RECOVERY_DRAWDOWN_PCT", 0.28),
            account_attack_multiplier=cls._env_float("POLYMARKET_ACCOUNT_ATTACK_MULTIPLIER", 1.00),
            account_normal_multiplier=cls._env_float("POLYMARKET_ACCOUNT_NORMAL_MULTIPLIER", 0.85),
            account_protect_multiplier=cls._env_float("POLYMARKET_ACCOUNT_PROTECT_MULTIPLIER", 0.60),
            account_recovery_multiplier=cls._env_float("POLYMARKET_ACCOUNT_RECOVERY_MULTIPLIER", 0.35),
            max_market_exposure=cls._env_float("POLYMARKET_MAX_MARKET_EXPOSURE", 0.0),
            market_exposure_equity_pct=cls._env_float("POLYMARKET_MARKET_EXPOSURE_EQUITY_PCT", 0.20),
            dry_run_initial_balance=cls._env_float("POLYMARKET_DRY_RUN_INITIAL_BALANCE", 10000.0),
            dry_run_ledger_retention_days=cls._env_int("POLYMARKET_DRY_RUN_LEDGER_RETENTION_DAYS", 730),
            min_balance_usdc=cls._env_float("POLYMARKET_MIN_BALANCE_USDC", 100.0),
            min_balance_matic=cls._env_float("POLYMARKET_MIN_BALANCE_MATIC", 1.0),
            collateral_approval_usdc=cls._env_float("POLYMARKET_COLLATERAL_APPROVAL_USDC", 0.0),
            auto_wrap_usdce_to_pusd=cls._env_bool("POLYMARKET_AUTO_WRAP_USDCE_TO_PUSD", True),
            auto_wrap_buffer_usdc=cls._env_float("POLYMARKET_AUTO_WRAP_BUFFER_USDC", 25.0),
            auto_wrap_max_usdc=cls._env_float("POLYMARKET_AUTO_WRAP_MAX_USDC", 1000.0),
            auto_redeem_resolved=cls._env_bool("POLYMARKET_AUTO_REDEEM_RESOLVED", True),
            auto_redeem_min_size=cls._env_float("POLYMARKET_AUTO_REDEEM_MIN_SIZE", 0.000001),
            auto_redeem_max_positions=cls._env_int("POLYMARKET_AUTO_REDEEM_MAX_POSITIONS", 20),
            clob_min_order_usdc=cls._env_float("POLYMARKET_CLOB_MIN_ORDER_USDC", 0.01),
            min_trend_strength=cls._env_float("POLYMARKET_MIN_TREND_STRENGTH", 75.0),
            poll_attempts=cls._env_int("POLYMARKET_POLL_ATTEMPTS", 8),
            poll_delay_seconds=cls._env_int("POLYMARKET_POLL_DELAY_SECONDS", 2),
            request_timeout=cls._env_int("POLYMARKET_REQUEST_TIMEOUT", 20),
            dry_run=os.getenv("POLYMARKET_DRY_RUN", "0") == "1",
        )


class TradeExecutor:
    """Execute trend-following trades through Polymarket's CLOB."""

    def __init__(self, config: Optional[TradeConfig] = None):
        self.config = config or TradeConfig()
        self.wallet_address = os.getenv("POLYMARKET_WALLET_ADDRESS", "").strip()
        self.mnemonic = os.getenv("POLYMARKET_WALLET_MNEMONIC", "").strip()
        self.funder = os.getenv("POLYMARKET_FUNDER_ADDRESS", self.wallet_address).strip()
        self.trading_address = self.funder or self.wallet_address
        try:
            self.signature_type = int(os.getenv("POLYMARKET_SIGNATURE_TYPE", "0"))
        except ValueError:
            self.signature_type = 0
        self.persist_dry_run_state = os.getenv("POLYMARKET_DRY_RUN_PERSIST", "0") == "1"
        self.session = requests.Session()

        self.project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        self.state_path = os.path.join(self.project_root, self.config.data_dir, "trade-state.json")
        self.ledger_dir = os.path.join(self.project_root, self.config.data_dir, "dry-run-ledger")
        self.live_account_snapshot_dir = os.path.join(self.project_root, self.config.data_dir, "live-account-snapshots")
        self.live_equity_ledger_dir = os.path.join(self.project_root, self.config.data_dir, "live-equity-ledger")
        self.account_adjustment_dir = os.path.join(self.project_root, self.config.data_dir, "account-adjustments")
        self.price_cache = PolymarketDataCache.default()
        self.price_resolver = PriceResolver(
            cache=self.price_cache,
            session=self.session,
            request_timeout=self.config.request_timeout,
            clob_host=CLOB_HOST,
            gamma_api=GAMMA_API,
        )

        self.w3 = self._connect_web3()

        if not self.config.dry_run and (not self.wallet_address or not self.mnemonic):
            raise RuntimeError("Live trading requires POLYMARKET_WALLET_ADDRESS and POLYMARKET_WALLET_MNEMONIC")

        self.account = self._load_account_from_mnemonic() if self.mnemonic else None
        self.usdc = self.w3.eth.contract(address=USDC_CONTRACT, abi=USDC_ABI)
        self.usdce = self.w3.eth.contract(address=USDCE_CONTRACT, abi=USDC_ABI)
        self.collateral_onramp = self.w3.eth.contract(address=COLLATERAL_ONRAMP_CONTRACT, abi=COLLATERAL_ONRAMP_ABI)
        self.ctf = self.w3.eth.contract(address=CONDITIONAL_TOKENS_CONTRACT, abi=CONDITIONAL_TOKENS_ABI)
        self.neg_risk_adapter = self.w3.eth.contract(address=NEG_RISK_ADAPTER_CONTRACT, abi=NEG_RISK_ADAPTER_ABI)
        self._live_reconcile_in_progress = False
        self._last_live_reconcile_at = 0.0
        self._live_reconcile_interval_seconds = max(
            10,
            TradeConfig._env_int("POLYMARKET_LIVE_RECONCILE_INTERVAL_SECONDS", 60),
        )
        self.trade_state = self._load_trade_state()
        self.daily_traded = safe_float(self.trade_state.get("daily_traded", 0.0))
        self._account_risk_state_cache: Tuple[float, Dict[str, Any]] = (0.0, {})
        self._strategy_cohort_recovery_cache: Tuple[float, Dict[str, Any]] = (0.0, {})

    def _load_account_from_mnemonic(self):
        Account.enable_unaudited_hdwallet_features()
        account = Account.from_mnemonic(self.mnemonic)
        if self.wallet_address and account.address.lower() != self.wallet_address.lower():
            raise RuntimeError(
                f"Configured wallet address does not match mnemonic-derived address: "
                f"{self.wallet_address} != {account.address}"
            )
        if not self.wallet_address:
            self.wallet_address = account.address
        return account

    def _private_key_hex(self) -> str:
        if not self.account:
            raise RuntimeError("Wallet mnemonic is required to build a live CLOB client")
        return "0x" + self.account.key.hex()

    @staticmethod
    def _today_utc() -> str:
        return datetime.now(timezone.utc).strftime("%Y-%m-%d")

    def _load_trade_state(self) -> Dict[str, Any]:
        today = self._today_utc()
        try:
            with open(self.state_path, "r", encoding="utf-8") as handle:
                state = json.load(handle)
        except FileNotFoundError:
            state = {}

        if state.get("date") != today:
            state = {
                "date": today,
                "daily_traded": 0.0,
                "trades": [],
                "open_positions": state.get("open_positions", []),
                "simulation_open_positions": state.get("simulation_open_positions", []),
                "closed_positions": state.get("closed_positions", []),
                "live_residual_positions": state.get("live_residual_positions", []),
                "pending_lifecycle_events": state.get("pending_lifecycle_events", []),
                "quarantined_positions": state.get("quarantined_positions", []),
                "live_lifecycle_events": state.get("live_lifecycle_events", []),
                "live_account_truth": state.get("live_account_truth", {}),
                "account_risk_state": state.get("account_risk_state", {}),
                "last_live_equity_usdc": state.get("last_live_equity_usdc"),
                "live_equity_high_watermark_usdc": state.get("live_equity_high_watermark_usdc"),
                "last_live_equity_at": state.get("last_live_equity_at"),
                "last_live_equity_ledger_at": state.get("last_live_equity_ledger_at"),
            }
        state.setdefault("trades", [])
        state.setdefault("open_positions", [])
        state.setdefault("simulation_open_positions", [])
        state.setdefault("closed_positions", [])
        state.setdefault("live_residual_positions", [])
        ensure_state_schema(state)
        self._enforce_runtime_state_boundary(state)
        self._compact_position_state(state)
        self._backfill_closed_position_ledger(state)
        self._prune_closed_position_ledger()
        return state

    @staticmethod
    def _position_sort_key(position: Dict[str, Any]) -> str:
        return str(position.get("closed_at") or position.get("entered_at") or "")

    @staticmethod
    def _is_dry_run_position(position: Dict[str, Any]) -> bool:
        mode = str(position.get("execution_mode") or "").strip().lower()
        order_id = str(position.get("entry_order_id") or "").strip().lower()
        tx_hash = str(position.get("entry_tx_hash") or "").strip().lower()
        return mode.startswith("dry-run") or order_id.startswith("dryrun-") or tx_hash.startswith("dryrun-")

    @staticmethod
    def _position_identity(position: Dict[str, Any]) -> str:
        return "|".join(
            str(position.get(key) or "").strip()
            for key in ("position_id", "entry_order_id", "token_id", "entered_at")
        )

    def _enforce_runtime_state_boundary(self, state: Dict[str, Any]) -> None:
        """Keep simulation artifacts out of the live runtime position container."""
        state.setdefault("simulation_open_positions", [])
        quarantined = [
            dict(row)
            for row in state.get("quarantined_positions", []) or []
            if isinstance(row, dict)
        ]
        quarantined_keys = {self._position_identity(row) for row in quarantined}
        live_runtime = []
        migrated = 0
        quarantined_at = datetime.now(timezone.utc).isoformat()
        for row in state.get("open_positions", []) or []:
            if not isinstance(row, dict):
                continue
            if not self._is_dry_run_position(row):
                live_runtime.append(row)
                continue
            key = self._position_identity(row)
            if key not in quarantined_keys:
                isolated = dict(row)
                isolated.update(
                    {
                        "quarantine_class": "dry_run_legacy",
                        "quarantine_reason": "dry-run position must not remain in live runtime open_positions",
                        "quarantined_at": quarantined_at,
                        "original_container": "open_positions",
                        "is_live_exposure": False,
                        "display_exposure_usdc": round(safe_float(row.get("entry_amount")), 2),
                        "canonical_exposure_usdc": 0.0,
                    }
                )
                quarantined.append(isolated)
                quarantined_keys.add(key)
                migrated += 1
        state["open_positions"] = live_runtime
        state["quarantined_positions"] = quarantined[-500:]
        if migrated:
            previous = state.get("runtime_state_boundary") if isinstance(state.get("runtime_state_boundary"), dict) else {}
            state["runtime_state_boundary"] = {
                "version": "scheme_i_v1",
                "last_migrated_at": quarantined_at,
                "last_migrated_dry_run_count": migrated,
                "migrated_dry_run_count_total": int(previous.get("migrated_dry_run_count_total") or 0) + migrated,
            }

    def _active_open_positions_key(self) -> str:
        return "simulation_open_positions" if self.config.dry_run else "open_positions"

    def _compact_position_state(self, state: Dict[str, Any]) -> None:
        """Keep open_positions strictly open while retaining closed history."""
        closed_by_id: Dict[str, Dict[str, Any]] = {}
        open_positions: List[Dict[str, Any]] = []

        for position in state.get("closed_positions", []):
            if str(position.get("status") or "").lower() == "closed":
                pid = str(position.get("position_id") or "")
                if pid:
                    closed_by_id[pid] = dict(position)

        for position in state.get("open_positions", []):
            status = str(position.get("status") or "open").lower()
            pid = str(position.get("position_id") or "")
            if status == "open":
                open_positions.append(dict(position))
            elif pid:
                closed_by_id[pid] = dict(position)

        open_positions.sort(key=self._position_sort_key)
        closed_positions = sorted(closed_by_id.values(), key=self._position_sort_key)
        state["open_positions"] = open_positions[-100:]
        simulation_open = [
            dict(position)
            for position in state.get("simulation_open_positions", []) or []
            if isinstance(position, dict)
            and str(position.get("status") or "open").lower() == "open"
            and self._is_dry_run_position(position)
        ]
        simulation_open.sort(key=self._position_sort_key)
        state["simulation_open_positions"] = simulation_open[-100:]
        state["closed_positions"] = closed_positions[-100:]
        residual_by_token: Dict[str, Dict[str, Any]] = {}
        anonymous_residuals: List[Dict[str, Any]] = []
        for position in state.get("live_residual_positions", []):
            if not isinstance(position, dict):
                continue
            token = str(position.get("token_id") or position.get("asset") or "").strip()
            copied = dict(position)
            copied["status"] = "residual"
            if token:
                residual_by_token[token] = copied
            else:
                anonymous_residuals.append(copied)
        residuals = list(residual_by_token.values()) + anonymous_residuals
        residuals.sort(key=self._position_sort_key)
        state["live_residual_positions"] = residuals[-100:]
        ensure_state_schema(state)

    @staticmethod
    def _parse_position_dt(position: Dict[str, Any], key: str) -> datetime:
        value = str(position.get(key) or "")
        if value:
            try:
                return datetime.fromisoformat(value.replace("Z", "+00:00"))
            except ValueError:
                pass
        return datetime.now(timezone.utc)

    def _closed_position_ledger_path(self, position: Dict[str, Any]) -> str:
        closed_at = self._parse_position_dt(position, "closed_at")
        return os.path.join(self.ledger_dir, f"closed-positions-{closed_at.strftime('%Y-%m')}.jsonl")

    def _iter_closed_position_ledger_files(self) -> List[str]:
        if not os.path.isdir(self.ledger_dir):
            return []
        files = []
        for name in os.listdir(self.ledger_dir):
            if name.startswith("closed-positions-") and name.endswith(".jsonl"):
                files.append(os.path.join(self.ledger_dir, name))
        return sorted(files)

    def _ledger_position_ids(self) -> set:
        ids = set()
        for path in self._iter_closed_position_ledger_files():
            try:
                with open(path, "r", encoding="utf-8") as handle:
                    for line in handle:
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            record = json.loads(line)
                        except json.JSONDecodeError:
                            continue
                        position_id = str(record.get("position_id") or "")
                        if position_id:
                            ids.add(position_id)
            except FileNotFoundError:
                continue
        return ids

    @staticmethod
    def _closed_position_ledger_key(position: Dict[str, Any]) -> str:
        token_id = str(position.get("token_id") or "").strip()
        terminal = (
            bool(position.get("terminal_zero_value"))
            or str(position.get("position_lifecycle_state") or "").upper() == TERMINAL_LOSS
            or str(position.get("exit_price_source") or "") == "polymarket_account_terminal_zero"
        )
        if terminal and token_id:
            return f"terminal:{token_id}"
        position_id = str(position.get("position_id") or "").strip()
        if position_id:
            return f"position:{position_id}"
        if token_id:
            return f"token:{token_id}"
        return ""

    def _ledger_position_keys(self) -> set:
        keys = set()
        for path in self._iter_closed_position_ledger_files():
            try:
                with open(path, "r", encoding="utf-8") as handle:
                    for line in handle:
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            record = json.loads(line)
                        except json.JSONDecodeError:
                            continue
                        key = self._closed_position_ledger_key(record)
                        if key:
                            keys.add(key)
            except FileNotFoundError:
                continue
        return keys

    def _append_closed_position_ledger(self, position: Dict[str, Any]) -> None:
        position_id = str(position.get("position_id") or "")
        ledger_key = self._closed_position_ledger_key(position)
        if not position_id and not ledger_key:
            return
        if ledger_key and ledger_key in self._ledger_position_keys():
            return
        if not ledger_key and position_id in self._ledger_position_ids():
            return
        os.makedirs(self.ledger_dir, exist_ok=True)
        record = dict(position)
        record["ledger_event"] = "position_closed"
        record["ledger_version"] = 1
        record["ledger_recorded_at"] = datetime.now(timezone.utc).isoformat()
        path = self._closed_position_ledger_path(record)
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")

    @staticmethod
    def _append_jsonl(path: str, payload: Dict[str, Any]) -> None:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(json.dumps(payload, ensure_ascii=False, sort_keys=True) + "\n")

    def _live_account_snapshot_path(self, generated_at: datetime) -> str:
        return os.path.join(
            self.live_account_snapshot_dir,
            f"live-account-snapshots-{generated_at.strftime('%Y-%m')}.jsonl",
        )

    def _live_equity_ledger_path(self, generated_at: datetime) -> str:
        return os.path.join(
            self.live_equity_ledger_dir,
            f"live-equity-ledger-{generated_at.strftime('%Y-%m')}.jsonl",
        )

    def _last_live_equity_ledger_timestamp(self) -> float:
        """Return the persisted ledger timestamp, not the in-memory truth refresh time."""
        recorded_at = str(self.trade_state.get("last_live_equity_ledger_at") or "")
        if recorded_at:
            try:
                return datetime.fromisoformat(recorded_at.replace("Z", "+00:00")).timestamp()
            except ValueError:
                pass
        if not os.path.isdir(self.live_equity_ledger_dir):
            return 0.0
        for name in sorted(os.listdir(self.live_equity_ledger_dir), reverse=True):
            if not (name.startswith("live-equity-ledger-") and name.endswith(".jsonl")):
                continue
            path = os.path.join(self.live_equity_ledger_dir, name)
            try:
                with open(path, "r", encoding="utf-8") as handle:
                    lines = handle.readlines()
            except FileNotFoundError:
                continue
            for line in reversed(lines):
                try:
                    record = json.loads(line)
                    value = str(record.get("ledger_recorded_at") or "")
                    if value:
                        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
                except (json.JSONDecodeError, ValueError):
                    continue
        return 0.0

    def _account_adjustment_path(self, generated_at: datetime) -> str:
        return os.path.join(
            self.account_adjustment_dir,
            f"account-adjustments-{generated_at.strftime('%Y-%m')}.jsonl",
        )

    def _append_live_equity_ledger(
        self,
        generated_at: datetime,
        truth: Dict[str, Any],
        previous: Dict[str, Any],
    ) -> None:
        current_equity = safe_float(truth.get("total_equity_usdc"))
        previous_equity = safe_float(previous.get("total_equity_usdc"), None) if previous else None
        current_cash = safe_float(truth.get("cash_balance_usdc"))
        previous_cash = safe_float(previous.get("cash_balance_usdc"), None) if previous else None
        current_position_value = safe_float(truth.get("position_value_usdc"))
        previous_position_value = safe_float(previous.get("position_value_usdc"), None) if previous else None
        record = {
            "ledger_event": "live_account_equity",
            "ledger_version": 1,
            "ledger_recorded_at": truth.get("generated_at") or generated_at.isoformat(),
            "reason": truth.get("reason") or "account_truth",
            "source": truth.get("source") or "polymarket_account_cash_plus_positions",
            "total_equity_usdc": round(current_equity, 2),
            "cash_balance_usdc": round(current_cash, 6),
            "position_value_usdc": round(current_position_value, 2),
            "active_market_value_usdc": truth.get("active_market_value_usdc"),
            "redeemable_value_usdc": truth.get("redeemable_value_usdc"),
            "residual_value_usdc": truth.get("residual_value_usdc"),
            "high_watermark_usdc": truth.get("high_watermark_usdc"),
            "position_count": truth.get("position_count"),
            "active_count": truth.get("active_count"),
            "residual_count": truth.get("residual_count"),
            "terminal_zero_count": truth.get("terminal_zero_count"),
            "redeemable_count": truth.get("redeemable_count"),
            "unpriced_count": truth.get("unpriced_count"),
            "no_orderbook_pending_count": truth.get("no_orderbook_pending_count"),
        }
        if previous_equity is not None:
            record["previous_equity_usdc"] = round(previous_equity, 2)
            record["equity_delta_usdc"] = round(current_equity - previous_equity, 2)
        if previous_cash is not None:
            record["cash_delta_usdc"] = round(current_cash - previous_cash, 6)
        if previous_position_value is not None:
            record["position_value_delta_usdc"] = round(current_position_value - previous_position_value, 2)
        self._append_jsonl(self._live_equity_ledger_path(generated_at), record)

    def _backfill_closed_position_ledger(self, state: Dict[str, Any]) -> None:
        closed_positions = [
            position for position in state.get("closed_positions", [])
            if str(position.get("status") or "").lower() == "closed"
        ]
        if not closed_positions:
            return
        existing_ids = self._ledger_position_ids()
        for position in closed_positions:
            position_id = str(position.get("position_id") or "")
            if position_id and position_id not in existing_ids:
                self._append_closed_position_ledger(position)
                existing_ids.add(position_id)

    def _prune_closed_position_ledger(self) -> None:
        retention_days = int(getattr(self.config, "dry_run_ledger_retention_days", 730) or 0)
        if retention_days <= 0 or not os.path.isdir(self.ledger_dir):
            return
        cutoff_ts = time.time() - (retention_days * 86400)
        for path in self._iter_closed_position_ledger_files():
            try:
                if os.path.getmtime(path) < cutoff_ts:
                    os.remove(path)
            except FileNotFoundError:
                continue

    def _save_trade_state(self) -> None:
        os.makedirs(os.path.dirname(self.state_path), exist_ok=True)
        payload = dict(self.trade_state)
        payload["date"] = self._today_utc()
        payload["daily_traded"] = round(self.daily_traded, 2)
        self._enforce_runtime_state_boundary(payload)
        if self.config.dry_run and self.persist_dry_run_state:
            truth = dry_run_account_truth(payload, self.ledger_dir, self.config.dry_run_initial_balance)
            payload["dry_run_account_truth"] = truth
            payload["dry_run_equity_high_watermark_usdc"] = round(
                max(
                    self.config.dry_run_initial_balance,
                    safe_float(payload.get("dry_run_equity_high_watermark_usdc")),
                    safe_float(truth.get("total_equity_usdc")),
                ),
                2,
            )
        ensure_state_schema(payload)
        self._compact_position_state(payload)
        tmp_path = f"{self.state_path}.tmp.{os.getpid()}.{time.time_ns()}"
        with open(tmp_path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, ensure_ascii=False)
        os.replace(tmp_path, self.state_path)
        self.trade_state = payload

    def _lifecycle_event_path(self) -> str:
        directory = os.path.join(self.config.data_dir, "live-lifecycle-events")
        os.makedirs(directory, exist_ok=True)
        return os.path.join(directory, f"lifecycle-{datetime.now(timezone.utc).strftime('%Y-%m')}.jsonl")

    def _append_lifecycle_event(self, event: Dict[str, Any]) -> None:
        record = dict(event)
        record.setdefault("recorded_at", lifecycle_utc_now_iso())
        record.setdefault("ledger_event", "position_lifecycle")
        events = self.trade_state.setdefault("live_lifecycle_events", [])
        events.append(record)
        self.trade_state["live_lifecycle_events"] = events[-500:]
        try:
            with open(self._lifecycle_event_path(), "a", encoding="utf-8") as handle:
                handle.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")
        except OSError:
            pass

    def _set_position_lifecycle_state(
        self,
        position: Dict[str, Any],
        state: str,
        reason: str,
        *,
        extra: Optional[Dict[str, Any]] = None,
    ) -> None:
        apply_position_lifecycle_state(position, state, reason=reason, extra=extra)
        self._append_lifecycle_event(
            {
                "position_id": position.get("position_id"),
                "token_id": position.get("token_id"),
                "market_slug": position.get("market_slug"),
                "outcome": position.get("outcome"),
                "state": position.get("position_lifecycle_state"),
                "reason": reason,
            }
        )

    def _record_pending_lifecycle_event(
        self,
        *,
        state: str,
        token_id: str,
        market_slug: str,
        outcome: str,
        side: str,
        amount: float,
        reason: str,
        position_id: str = "",
        order_id: str = "",
        intent_id: int = 0,
        intent_key: str = "",
    ) -> str:
        event_id = f"{state.lower()}-{str(token_id or '')[:16]}-{int(time.time() * 1000)}"
        event = {
            "event_id": event_id,
            "status": "pending",
            "state": state,
            "position_id": position_id,
            "token_id": token_id,
            "market_slug": market_slug,
            "outcome": outcome,
            "side": side,
            "amount": round(safe_float(amount), 6),
            "order_id": order_id,
            "intent_id": intent_id or None,
            "intent_key": intent_key,
            "reason": reason,
            "created_at": lifecycle_utc_now_iso(),
            "updated_at": lifecycle_utc_now_iso(),
        }
        pending = self.trade_state.setdefault("pending_lifecycle_events", [])
        pending.append(event)
        self.trade_state["pending_lifecycle_events"] = pending[-200:]
        self._append_lifecycle_event(event)
        self._save_trade_state()
        return event_id

    def _resolve_pending_lifecycle_event(
        self,
        event_id: str,
        *,
        status: str,
        reason: str = "",
        order_id: str = "",
        tx_hash: str = "",
        extra: Optional[Dict[str, Any]] = None,
    ) -> None:
        if not event_id:
            return
        resolved = None
        for event in self.trade_state.get("pending_lifecycle_events", []) or []:
            if str(event.get("event_id") or "") != event_id:
                continue
            event["status"] = status
            event["updated_at"] = lifecycle_utc_now_iso()
            if reason:
                event["resolution_reason"] = reason
            if order_id:
                event["order_id"] = order_id
            if tx_hash:
                event["tx_hash"] = tx_hash
            if extra:
                event.update(extra)
            resolved = dict(event)
            break
        self.trade_state["pending_lifecycle_events"] = [
            event
            for event in self.trade_state.get("pending_lifecycle_events", []) or []
            if str(event.get("status") or "pending").lower() in {"pending", "unconfirmed"}
        ][-200:]
        if resolved:
            self._append_lifecycle_event(resolved)
            self._save_trade_state()

    def _record_trade(self, result: Dict[str, Any]) -> None:
        trades = self.trade_state.setdefault("trades", [])
        trades.append(result)
        self.trade_state["trades"] = trades[-50:]
        self._save_trade_state()

    @staticmethod
    def _live_position_token(row: Dict[str, Any]) -> str:
        return str(row.get("asset") or row.get("tokenId") or row.get("token_id") or "").strip()

    @staticmethod
    def _live_position_size(row: Dict[str, Any]) -> float:
        return safe_float(row.get("size") or row.get("balance") or row.get("shares") or row.get("amount"))

    @staticmethod
    def _live_position_value(row: Dict[str, Any]) -> float:
        value = safe_float(row.get("currentValue") or row.get("value") or row.get("marketValue"))
        if value <= 0:
            size = TradeExecutor._live_position_size(row)
            price = safe_float(row.get("curPrice") or row.get("currentPrice") or row.get("price"))
            if size > 0 and price > 0:
                value = size * price
        return max(0.0, value)

    @staticmethod
    def _api_bool(value: Any) -> bool:
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)):
            return bool(value)
        return str(value or "").strip().lower() in {"1", "true", "yes", "y"}

    @staticmethod
    def _live_position_is_terminal_zero_value(row: Dict[str, Any]) -> bool:
        if not isinstance(row, dict):
            return False
        if TradeExecutor._live_position_size(row) <= 0:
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

        terminal_authority = (
            TradeExecutor._api_bool(row.get("redeemable"))
            or (percent_realized is not None and percent_realized <= -99.0)
        )
        loss_authority = (
            (percent_pnl is not None and percent_pnl <= -99.0)
            or (percent_realized is not None and percent_realized <= -99.0)
            or (initial_value > 0 and cash_pnl is not None and cash_pnl <= -0.95 * initial_value)
        )
        return terminal_authority and loss_authority

    @staticmethod
    def _live_position_is_zero_value_redeemable(row: Dict[str, Any]) -> bool:
        if not isinstance(row, dict):
            return False
        if not TradeExecutor._api_bool(row.get("redeemable")):
            return False
        if TradeExecutor._live_position_size(row) <= 0:
            return False
        current_value = safe_float(row.get("currentValue") or row.get("value") or row.get("marketValue"))
        current_price = safe_float(row.get("curPrice") or row.get("currentPrice") or row.get("price"))
        return current_value <= 0 and current_price <= 0

    @staticmethod
    def _is_no_orderbook_error(error: Exception | str | None) -> bool:
        text = str(error or "").lower()
        return "no orderbook exists" in text or "no order book exists" in text

    def _live_residual_tokens(self) -> set[str]:
        return {
            str(position.get("token_id") or position.get("asset") or "").strip()
            for position in self.trade_state.get("live_residual_positions", []) or []
            if str(position.get("token_id") or position.get("asset") or "").strip()
        }

    def build_live_account_truth(
        self,
        account_positions: Optional[List[Dict[str, Any]]] = None,
        wallet_balance: Optional[Dict[str, Any]] = None,
        *,
        persist: bool = True,
        reason: str = "account_truth",
    ) -> Dict[str, Any]:
        """Authoritative live account snapshot used by risk, UI, and reconciliation.

        This is intentionally an accounting layer: it does not change signals,
        sizing, exits, or entries. It prevents UI/risk from mixing stale local
        state with live account balances.
        """
        if self.config.dry_run:
            return {}

        generated_dt = datetime.now(timezone.utc)
        generated_at = generated_dt.isoformat()
        positions = account_positions if account_positions is not None else self._fetch_live_account_positions(max_rows=500)
        balance = wallet_balance if wallet_balance is not None else self.check_wallet_balance()
        cash = safe_float(balance.get("available_collateral") or balance.get("usdc") or balance.get("pusd"))
        residual_by_token = {
            str(position.get("token_id") or position.get("asset") or "").strip(): dict(position)
            for position in self.trade_state.get("live_residual_positions", []) or []
            if isinstance(position, dict) and str(position.get("token_id") or position.get("asset") or "").strip()
        }

        active_market_value = 0.0
        redeemable_value = 0.0
        residual_value = 0.0
        account_position_value = 0.0
        terminal_zero_count = 0
        redeemable_count = 0
        residual_count = 0
        active_count = 0
        unpriced_count = 0
        no_orderbook_count = 0
        position_count = 0

        for row in positions or []:
            if not isinstance(row, dict):
                continue
            token = self._live_position_token(row)
            size = self._live_position_size(row)
            if size <= 0:
                continue
            position_count += 1
            value = self._live_position_value(row)
            price = safe_float(row.get("curPrice") or row.get("currentPrice") or row.get("price"))
            if value <= 0 and price <= 0:
                unpriced_count += 1
            residual_record = residual_by_token.get(token, {})
            residual_status = str(residual_record.get("residual_status") or "").lower()
            terminal_zero = self._live_position_is_terminal_zero_value(row) or residual_status == "terminal_loss"
            redeemable = self._api_bool(row.get("redeemable")) or residual_status in {
                "pending_redeem",
                "no_orderbook_pending_settlement",
            }
            if terminal_zero:
                terminal_zero_count += 1
                residual_count += 1
                continue
            account_position_value += value
            if token and token in residual_by_token:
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
            active_market_value += value

        position_value = round(account_position_value, 2)
        equity = round(max(0.0, cash + position_value), 2)
        previous = self.trade_state.get("live_account_truth") if isinstance(self.trade_state.get("live_account_truth"), dict) else {}
        previous_equity = safe_float(previous.get("total_equity_usdc"), None)
        previous_terminal = safe_int(previous.get("terminal_zero_count")) if previous else 0
        previous_residual = safe_int(previous.get("residual_count")) if previous else 0

        bootstrap_high = TradeConfig._env_float("POLYMARKET_EQUITY_HIGH_WATERMARK_BOOTSTRAP", 0.0)
        high_watermark = max(
            bootstrap_high,
            safe_float(self.trade_state.get("live_equity_high_watermark_usdc")),
            safe_float(self.trade_state.get("equity_high_watermark_usdc")),
            safe_float(previous.get("high_watermark_usdc")) if previous else 0.0,
            equity,
        )

        truth = {
            "source": "polymarket_account_cash_plus_positions",
            "reason": reason,
            "generated_at": generated_at,
            "trading_address": self.trading_address,
            "wallet_address": self.wallet_address,
            "cash_balance_usdc": round(cash, 6),
            "active_market_value_usdc": round(active_market_value, 2),
            "redeemable_value_usdc": round(redeemable_value, 2),
            "residual_value_usdc": round(residual_value, 2),
            "position_value_usdc": position_value,
            "total_equity_usdc": equity,
            "high_watermark_usdc": round(high_watermark, 2),
            "position_count": position_count,
            "active_count": active_count,
            "residual_count": residual_count,
            "terminal_zero_count": terminal_zero_count,
            "redeemable_count": redeemable_count,
            "unpriced_count": unpriced_count,
            "no_orderbook_pending_count": no_orderbook_count,
            "balance_error": str(balance.get("error") or ""),
        }

        if not persist:
            return truth

        self.trade_state["live_account_truth"] = truth
        self.trade_state["last_live_equity_usdc"] = equity
        self.trade_state["live_equity_high_watermark_usdc"] = round(high_watermark, 2)
        self.trade_state["last_live_equity_at"] = generated_at
        risk_state = self.trade_state.get("account_risk_state")
        if isinstance(risk_state, dict) and risk_state:
            initial = safe_float(risk_state.get("initial_balance_usdc") or self.config.live_initial_balance)
            risk_state["equity_usdc"] = equity
            risk_state["high_watermark_usdc"] = round(high_watermark, 2)
            if high_watermark > 0:
                risk_state["drawdown_pct"] = round(max(0.0, (high_watermark - equity) / high_watermark) * 100.0, 2)
            if initial > 0:
                risk_state["pnl_pct"] = round(((equity - initial) / initial) * 100.0, 2)
            risk_state["equity_source"] = "live_account_truth"
            self.trade_state["account_risk_state"] = risk_state

        min_interval = max(10, TradeConfig._env_int("POLYMARKET_ACCOUNT_TRUTH_SNAPSHOT_INTERVAL_SECONDS", 60))
        last_ledger_snapshot_at = self._last_live_equity_ledger_timestamp()
        if last_ledger_snapshot_at <= 0 or generated_dt.timestamp() - last_ledger_snapshot_at >= min_interval:
            self._append_jsonl(self._live_account_snapshot_path(generated_dt), truth)
            self._append_live_equity_ledger(generated_dt, truth, previous)
            self.trade_state["last_live_equity_ledger_at"] = generated_at

        should_record_adjustment = False
        equity_delta = 0.0
        if previous_equity is not None:
            equity_delta = round(equity - previous_equity, 2)
            should_record_adjustment = (
                reason in {"live_reconcile", "manual_migration", "residual_reconcile", "account_repair"}
                and (
                    abs(equity_delta) >= 5.0
                    or terminal_zero_count != previous_terminal
                    or residual_count != previous_residual
                )
            )
        if should_record_adjustment:
            adjustment = {
                "ledger_event": "live_account_truth_adjustment",
                "ledger_recorded_at": generated_at,
                "reason": reason,
                "equity_delta_usdc": equity_delta,
                "previous_equity_usdc": round(previous_equity, 2),
                "current_equity_usdc": equity,
                "cash_delta_usdc": round(cash - safe_float(previous.get("cash_balance_usdc")), 2),
                "position_value_delta_usdc": round(position_value - safe_float(previous.get("position_value_usdc")), 2),
                "previous_terminal_zero_count": previous_terminal,
                "terminal_zero_count": terminal_zero_count,
                "previous_residual_count": previous_residual,
                "residual_count": residual_count,
            }
            self._append_jsonl(self._account_adjustment_path(generated_dt), adjustment)

        self._save_trade_state()
        return truth

    def _archive_live_residual_position(
        self,
        row: Dict[str, Any],
        reason: str,
        *,
        redeem_error: str = "",
        retry_after_hours: int = 12,
        residual_status: str = "",
    ) -> Optional[Dict[str, Any]]:
        token_id = self._live_position_token(row)
        if not token_id:
            return None
        status_value = residual_status or "pending_redeem"
        existing_residual = next(
            (
                position
                for position in self.trade_state.get("live_residual_positions", []) or []
                if str(position.get("token_id") or position.get("asset") or "").strip() == token_id
            ),
            None,
        )
        if (
            existing_residual
            and str(existing_residual.get("residual_status") or "").strip().lower() == status_value
            and status_value == "terminal_loss"
        ):
            return existing_residual
        existing = next(
            (
                dict(position)
                for position in self.trade_state.get("open_positions", []) or []
                if str(position.get("token_id") or "").strip() == token_id
            ),
            None,
        )
        position = existing or self._open_position_from_live_row(row)
        if not position:
            return None

        archived_at = datetime.now(timezone.utc)
        position.update(
            {
                "status": "residual",
                "residual_status": status_value,
                "residual_reason": reason,
                "archived_at": archived_at.isoformat(),
                "account_reconciled": True,
                "account_position_only": bool(position.get("account_position_only", True)),
                "token_id": token_id,
                "condition_id": row.get("conditionId") or row.get("condition_id") or position.get("condition_id") or "",
                "market_slug": row.get("slug") or row.get("eventSlug") or position.get("market_slug") or "",
                "market_title": row.get("title") or row.get("market") or position.get("market_title") or "",
                "outcome": row.get("outcome") or row.get("outcomeName") or position.get("outcome") or "",
                "share_size": round(self._live_position_size(row), 6),
                "current_price": safe_float(row.get("curPrice") or row.get("currentPrice") or row.get("price")),
                "market_value_usdc": round(safe_float(row.get("currentValue") or row.get("value") or row.get("marketValue")), 2),
                "terminal_zero_value": status_value == "terminal_loss",
                "execution_mode": "live",
                "lifecycle_state": "live_residual",
                "signal_source": position.get("signal_source") or "account_reconcile",
                "redeem_error": redeem_error,
                "next_redeem_after": (archived_at + timedelta(hours=max(1, retry_after_hours))).isoformat()
                if redeem_error
                else "" if status_value == "terminal_loss" else position.get("next_redeem_after", ""),
            }
        )
        self._set_position_lifecycle_state(
            position,
            TERMINAL_LOSS if status_value == "terminal_loss" else SETTLED_REDEEMABLE,
            reason,
        )
        open_positions = [
            item
            for item in self.trade_state.get("open_positions", []) or []
            if str(item.get("token_id") or "").strip() != token_id
        ]
        residual_positions = [
            item
            for item in self.trade_state.get("live_residual_positions", []) or []
            if str(item.get("token_id") or item.get("asset") or "").strip() != token_id
        ]
        residual_positions.append(position)
        self.trade_state["open_positions"] = open_positions[-100:]
        self.trade_state["live_residual_positions"] = residual_positions[-100:]
        if status_value == "terminal_loss":
            terminal_record = dict(position)
            terminal_record.update(
                {
                    "status": "closed",
                    "closed_at": archived_at.isoformat(),
                    "exit_reason": reason,
                    "exit_price": 0.0,
                    "exit_price_source": "polymarket_account_terminal_zero",
                    "exit_price_quality": "account_authoritative",
                    "realized_pnl_pct": -1.0,
                    "realized_pnl_usdc": -round(safe_float(position.get("entry_amount")), 2),
                    "closed_share_size": safe_float(position.get("share_size")),
                    "remaining_share_size": 0.0,
                    "terminal_zero_value": True,
                }
            )
            apply_position_lifecycle_state(terminal_record, TERMINAL_LOSS, reason=reason)
            self._append_closed_position_ledger(terminal_record)
        self._save_trade_state()
        return position

    def _archive_no_orderbook_open_position(
        self,
        position: Dict[str, Any],
        resolved_market: Dict[str, Any],
        reason: str,
        error: Exception | str,
        actual_share_size: float,
    ) -> Optional[Dict[str, Any]]:
        token_id = str(resolved_market.get("token_id") or position.get("token_id") or "").strip()
        if not token_id:
            return None
        status = self._market_status_snapshot(
            str(resolved_market.get("market_slug") or position.get("market_slug") or ""),
            resolved_market.get("market_payload") if isinstance(resolved_market.get("market_payload"), dict) else None,
        )
        no_longer_tradable = (
            bool(status.get("market_closed"))
            or bool(status.get("market_archived"))
            or bool(status.get("market_end_passed"))
            or not bool(status.get("market_active", True))
            or not bool(status.get("market_accepting_orders", True))
        )
        reference_price = safe_float(
            resolved_market.get("reference_price")
            if resolved_market.get("reference_price") is not None
            else position.get("current_price")
        )
        share_size = actual_share_size or safe_float(position.get("share_size"))
        market_value = safe_float(position.get("market_value_usdc"))
        if market_value <= 0 and share_size > 0 and reference_price > 0:
            market_value = share_size * reference_price

        if not no_longer_tradable:
            return None

        if reference_price <= 0.001 or market_value <= max(0.05, safe_float(os.getenv("POLYMARKET_CLOB_MIN_ORDER_USDC"), 0.01) * 5.0):
            residual_status = "terminal_loss"
            archive_reason = f"no CLOB orderbook and terminal zero-value position: {reason}"
        elif reference_price >= 0.999:
            residual_status = "pending_redeem"
            archive_reason = f"no CLOB orderbook and resolved winning position; awaiting redeem: {reason}"
        else:
            residual_status = "no_orderbook_pending_settlement"
            archive_reason = f"no CLOB orderbook after market stopped trading; moved to residual pending settlement: {reason}"

        row = {
            "asset": token_id,
            "token_id": token_id,
            "conditionId": resolved_market.get("condition_id") or position.get("condition_id") or "",
            "slug": resolved_market.get("market_slug") or position.get("market_slug") or "",
            "eventSlug": resolved_market.get("market_slug") or position.get("market_slug") or "",
            "title": resolved_market.get("market_title") or position.get("market_title") or position.get("market") or "",
            "market": resolved_market.get("market_title") or position.get("market_title") or position.get("market") or "",
            "outcome": position.get("outcome") or resolved_market.get("trade_outcome") or "",
            "outcomeName": position.get("outcome") or resolved_market.get("trade_outcome") or "",
            "size": share_size,
            "curPrice": reference_price,
            "currentPrice": reference_price,
            "currentValue": market_value,
            "marketValue": market_value,
            "redeemable": residual_status == "pending_redeem",
        }
        archived = self._archive_live_residual_position(
            row,
            archive_reason,
            redeem_error=str(error),
            retry_after_hours=12,
            residual_status=residual_status,
        )
        if not archived:
            return None
        return {
            "success": True,
            "lifecycle_only": True,
            "execution_mode": "live-no-orderbook-residual",
            "position_id": position.get("position_id"),
            "resolved_market": resolved_market,
            "error": str(error),
            "exit_reason": archive_reason,
            "residual_status": residual_status,
            "position_lifecycle_state": archived.get("position_lifecycle_state"),
        }

    def _defer_no_orderbook_exit_retry(
        self,
        position: Dict[str, Any],
        error: Exception | str,
        *,
        retry_after_minutes: int = 10,
    ) -> None:
        position_id = str(position.get("position_id") or "")
        if not position_id:
            return
        retry_after_minutes = max(1, retry_after_minutes)
        previous_count = safe_int(position.get("no_orderbook_exit_fail_count"))
        self.update_open_position_state(
            position_id,
            {
                "position_lifecycle_state": ACTIVE_MANAGED,
                "position_lifecycle_reason": f"exit unavailable: no CLOB orderbook; retry deferred: {error}",
                "position_lifecycle_updated_at": lifecycle_utc_now_iso(),
                "no_orderbook_exit_fail_count": previous_count + 1,
                "no_orderbook_last_error": str(error),
                "no_orderbook_last_at": lifecycle_utc_now_iso(),
                "no_orderbook_next_retry_after": (
                    datetime.now(timezone.utc) + timedelta(minutes=retry_after_minutes)
                ).isoformat(),
            },
        )

    def _live_residual_redeem_deferred(self, row: Dict[str, Any]) -> bool:
        token_id = self._live_position_token(row)
        if not token_id:
            return False
        for position in self.trade_state.get("live_residual_positions", []) or []:
            if str(position.get("token_id") or "").strip() != token_id:
                continue
            next_after = str(position.get("next_redeem_after") or "")
            if not next_after:
                return True
            try:
                return datetime.now(timezone.utc) < datetime.fromisoformat(next_after.replace("Z", "+00:00"))
            except ValueError:
                return True
        return False

    def _reconcile_pending_lifecycle_events(self, account_positions: List[Dict[str, Any]]) -> None:
        if not self.trade_state.get("pending_lifecycle_events"):
            return
        dust_share_size = max(0.0, safe_float(os.getenv("POLYMARKET_LIVE_DUST_SHARE_SIZE"), 0.01))
        entry_confirm_timeout = max(
            60.0,
            safe_float(os.getenv("POLYMARKET_LIVE_ENTRY_CONFIRM_TIMEOUT_SECONDS"), 300.0),
        )
        exit_confirm_timeout = max(
            45.0,
            safe_float(os.getenv("POLYMARKET_LIVE_EXIT_CONFIRM_TIMEOUT_SECONDS"), 90.0),
        )
        now = datetime.now(timezone.utc)
        live_sizes = {
            self._live_position_token(row): self._live_position_size(row)
            for row in account_positions
            if self._live_position_token(row)
        }
        changed = False
        for event in self.trade_state.get("pending_lifecycle_events", []) or []:
            status = str(event.get("status") or "pending").lower()
            if status not in {"pending", "unconfirmed"}:
                continue
            token = str(event.get("token_id") or "").strip()
            if not token:
                continue
            lifecycle_state = str(event.get("state") or "").upper()
            live_size = safe_float(live_sizes.get(token))
            if lifecycle_state == ENTRY_SUBMITTED and live_size > 0:
                event["status"] = "confirmed"
                event["updated_at"] = lifecycle_utc_now_iso()
                event["resolution_reason"] = "pending entry reconciled from live account position"
                event["confirmed_live_size"] = round(live_size, 6)
                self._append_lifecycle_event(dict(event))
                changed = True
            elif lifecycle_state == ENTRY_SUBMITTED:
                created_at = str(event.get("created_at") or event.get("updated_at") or "")
                age_seconds = 0.0
                if created_at:
                    try:
                        age_seconds = max(
                            0.0,
                            (now - datetime.fromisoformat(created_at.replace("Z", "+00:00"))).total_seconds(),
                        )
                    except ValueError:
                        age_seconds = 0.0
                if age_seconds >= entry_confirm_timeout:
                    event["status"] = "failed"
                    event["updated_at"] = lifecycle_utc_now_iso()
                    event["resolution_reason"] = (
                        "pending entry did not appear in live account; no managed position created"
                    )
                    event["entry_confirm_timeout_seconds"] = round(entry_confirm_timeout, 3)
                    self._append_lifecycle_event(dict(event))
                    changed = True
            elif lifecycle_state == EXIT_PENDING and (
                live_size <= 1e-6
                or (
                    "expected_remaining" in event
                    and live_size <= safe_float(event.get("expected_remaining")) + dust_share_size
                )
            ):
                event["status"] = "confirmed"
                event["updated_at"] = lifecycle_utc_now_iso()
                event["resolution_reason"] = "pending exit reconciled from live account balance"
                event["remaining_size"] = round(live_size, 6)
                event["dust_share_size"] = round(dust_share_size, 6)
                self._append_lifecycle_event(dict(event))
                changed = True
            elif (
                lifecycle_state == EXIT_PENDING
                and "expected_remaining" in event
                and live_size > safe_float(event.get("expected_remaining")) + dust_share_size
            ):
                created_at = str(event.get("created_at") or event.get("updated_at") or "")
                age_seconds = 0.0
                if created_at:
                    try:
                        age_seconds = max(0.0, (now - datetime.fromisoformat(created_at.replace("Z", "+00:00"))).total_seconds())
                    except ValueError:
                        age_seconds = 0.0
                if age_seconds >= 45.0:
                    event["status"] = "failed"
                    event["updated_at"] = lifecycle_utc_now_iso()
                    event["resolution_reason"] = (
                        "pending exit did not reduce live account balance; position remains managed"
                    )
                    event["remaining_size"] = round(live_size, 6)
                    event["dust_share_size"] = round(dust_share_size, 6)
                    self._append_lifecycle_event(dict(event))
                    for position in self.trade_state.get("open_positions", []) or []:
                        if str(position.get("position_id") or "") == str(event.get("position_id") or ""):
                            apply_position_lifecycle_state(
                                position,
                                ACTIVE_MANAGED,
                                reason="exit unfilled; live balance unchanged, still managed",
                            )
                    changed = True
            elif lifecycle_state == EXIT_PENDING and "expected_remaining" not in event and live_size > dust_share_size:
                created_at = str(event.get("created_at") or event.get("updated_at") or "")
                age_seconds = 0.0
                if created_at:
                    try:
                        age_seconds = max(
                            0.0,
                            (now - datetime.fromisoformat(created_at.replace("Z", "+00:00"))).total_seconds(),
                        )
                    except ValueError:
                        age_seconds = 0.0
                if age_seconds >= exit_confirm_timeout:
                    event["status"] = "failed"
                    event["updated_at"] = lifecycle_utc_now_iso()
                    event["resolution_reason"] = (
                        "pending exit confirmation timed out; live balance still present, position remains managed"
                    )
                    event["remaining_size"] = round(live_size, 6)
                    event["dust_share_size"] = round(dust_share_size, 6)
                    event["exit_confirm_timeout_seconds"] = round(exit_confirm_timeout, 3)
                    self._append_lifecycle_event(dict(event))
                    for position in self.trade_state.get("open_positions", []) or []:
                        if str(position.get("position_id") or "") == str(event.get("position_id") or ""):
                            apply_position_lifecycle_state(
                                position,
                                ACTIVE_MANAGED,
                                reason="exit confirmation timed out; live balance still present, still managed",
                            )
                    changed = True
            elif status == "pending":
                event["status"] = "unconfirmed"
                event["updated_at"] = lifecycle_utc_now_iso()
                event.setdefault("resolution_reason", "awaiting live account confirmation")
                changed = True
        if changed:
            self.trade_state["pending_lifecycle_events"] = [
                event
                for event in self.trade_state.get("pending_lifecycle_events", []) or []
                if str(event.get("status") or "pending").lower() in {"pending", "unconfirmed"}
            ][-200:]
            self._save_trade_state()

    def _fetch_data_api_pages(
        self,
        endpoint: str,
        params: Dict[str, Any],
        max_rows: int,
        page_size: int = 100,
    ) -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        offset = 0
        while len(rows) < max_rows:
            request_params = dict(params)
            request_params["limit"] = min(page_size, max_rows - len(rows))
            request_params["offset"] = offset
            response = self.session.get(
                f"{DATA_API}/{endpoint}",
                params=request_params,
                timeout=self.config.request_timeout,
            )
            response.raise_for_status()
            payload = response.json()
            page = payload.get("data") if isinstance(payload, dict) else payload
            if not isinstance(page, list) or not page:
                break
            rows.extend([item for item in page if isinstance(item, dict)])
            if len(page) < request_params["limit"]:
                break
            offset += request_params["limit"]
        return rows[:max_rows]

    def _fetch_live_account_positions(self, max_rows: int = 500) -> List[Dict[str, Any]]:
        if not (self.trading_address or self.wallet_address):
            return []
        return self._fetch_data_api_pages(
            "positions",
            {
                "user": (self.trading_address or self.wallet_address).lower(),
                "sizeThreshold": 0,
            },
            max_rows=max_rows,
        )

    def _fetch_live_account_closed_positions(self, max_rows: int = 300) -> List[Dict[str, Any]]:
        if not (self.trading_address or self.wallet_address):
            return []
        return self._fetch_data_api_pages(
            "closed-positions",
            {
                "user": (self.trading_address or self.wallet_address).lower(),
                "sortBy": "TIMESTAMP",
                "sortDirection": "DESC",
            },
            max_rows=max_rows,
        )

    def _fetch_live_account_activity(self, max_rows: int = 500) -> List[Dict[str, Any]]:
        if not (self.trading_address or self.wallet_address):
            return []
        return self._fetch_data_api_pages(
            "activity",
            {
                "user": (self.trading_address or self.wallet_address).lower(),
                "sortBy": "TIMESTAMP",
                "sortDirection": "DESC",
            },
            max_rows=max_rows,
        )

    @staticmethod
    def _activity_timestamp(row: Dict[str, Any]) -> int:
        try:
            return int(float(row.get("timestamp") or 0))
        except (TypeError, ValueError):
            return 0

    def _activity_cost_basis_for_token(
        self,
        token_id: str,
        target_size: float = 0.0,
        activity_rows: Optional[List[Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        token = str(token_id or "").strip()
        if not token:
            return {}
        try:
            rows = activity_rows if activity_rows is not None else self._fetch_live_account_activity(max_rows=500)
        except Exception:
            return {}

        lots: List[Dict[str, float]] = []
        for row in sorted(rows or [], key=self._activity_timestamp):
            if self._live_position_token(row) != token:
                continue
            side = str(row.get("side") or row.get("action") or "").upper()
            activity_type = str(row.get("type") or "").upper()
            if activity_type and activity_type not in {"TRADE", "ORDER"}:
                continue
            size = self._live_position_size(row)
            if size <= 0:
                continue
            price = safe_float(row.get("price"))
            usdc_size = safe_float(row.get("usdcSize") or row.get("usdc_size") or row.get("value"))
            if price <= 0 and usdc_size > 0:
                price = usdc_size / size
            if price <= 0:
                continue
            if side == "BUY":
                lots.append({"size": size, "price": price, "ts": float(self._activity_timestamp(row))})
            elif side == "SELL":
                remaining = size
                while lots and remaining > 1e-9:
                    lot_size = safe_float(lots[0].get("size"))
                    if lot_size <= remaining + 1e-9:
                        remaining -= lot_size
                        lots.pop(0)
                    else:
                        lots[0]["size"] = lot_size - remaining
                        remaining = 0.0

        remaining_lots = [lot for lot in lots if safe_float(lot.get("size")) > 1e-9]
        if not remaining_lots:
            return {}

        if target_size > 0:
            selected: List[Dict[str, float]] = []
            remaining = target_size
            for lot in remaining_lots:
                if remaining <= 1e-9:
                    break
                take = min(safe_float(lot.get("size")), remaining)
                selected.append({"size": take, "price": safe_float(lot.get("price")), "ts": safe_float(lot.get("ts"))})
                remaining -= take
            remaining_lots = selected or remaining_lots

        shares = sum(safe_float(lot.get("size")) for lot in remaining_lots)
        cost = sum(safe_float(lot.get("size")) * safe_float(lot.get("price")) for lot in remaining_lots)
        if shares <= 0 or cost <= 0:
            return {}
        first_ts = min(safe_float(lot.get("ts")) for lot in remaining_lots if safe_float(lot.get("ts")) > 0) if remaining_lots else 0
        return {
            "share_size": round(shares, 6),
            "entry_amount": round(cost, 6),
            "entry_price": round(cost / shares, 6),
            "entered_at": datetime.fromtimestamp(int(first_ts), tz=timezone.utc).isoformat() if first_ts > 0 else "",
            "cost_basis_source": "polymarket_activity_fifo",
        }

    def _live_closed_row_by_token(self, token_id: str, rows: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
        token = str(token_id or "").strip()
        if not token:
            return None
        for row in rows:
            if self._live_position_token(row) == token:
                return row
        return None

    def _account_live_position_size(self, token_id: str) -> float:
        token = str(token_id or "").strip()
        if not token:
            return 0.0
        for row in self._fetch_live_account_positions(max_rows=500):
            if self._live_position_token(row) == token:
                return self._live_position_size(row)
        return 0.0

    def _wait_account_live_position_size(self, token_id: str, target: str, before_size: float = 0.0) -> float:
        token = str(token_id or "").strip()
        if not token:
            return 0.0
        attempts = max(2, min(5, int(self.config.poll_attempts or 2)))
        for _ in range(attempts):
            size = self._account_live_position_size(token)
            if target == "increased" and size > before_size + 1e-6:
                return size
            if target == "reduced" and size < before_size - 1e-6:
                return size
            if target == "zero" and size <= 1e-6:
                return size
            time.sleep(max(1, min(3, int(self.config.poll_delay_seconds or 1))))
        return self._account_live_position_size(token)

    def _recent_audit_position_for_live_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        token = self._live_position_token(row)
        slug = str(row.get("slug") or row.get("eventSlug") or row.get("marketSlug") or "").strip()
        outcome = str(row.get("outcome") or row.get("outcomeName") or "").strip().lower()
        if not token and not slug:
            return {}

        cached = getattr(self, "_live_adoption_audit_cache", None)
        if cached is None:
            cached = []
            for source in (
                self.trade_state.get("open_positions", []) or [],
                self.trade_state.get("closed_positions", []) or [],
            ):
                cached.extend([dict(item) for item in source if isinstance(item, dict)])
            for path in self._iter_closed_position_ledger_files():
                try:
                    with open(path, "r", encoding="utf-8") as handle:
                        for line in handle:
                            line = line.strip()
                            if not line:
                                continue
                            try:
                                item = json.loads(line)
                            except json.JSONDecodeError:
                                continue
                            if isinstance(item, dict):
                                cached.append(item)
                except FileNotFoundError:
                    continue
            cached.sort(
                key=lambda item: max(
                    self._parse_position_dt(item, "closed_at").timestamp(),
                    self._parse_position_dt(item, "entered_at").timestamp(),
                ),
                reverse=True,
            )
            self._live_adoption_audit_cache = cached

        same_market_fallback: Dict[str, Any] = {}
        for item in cached:
            item_token = str(item.get("token_id") or "").strip()
            item_slug = str(item.get("market_slug") or "").strip()
            item_outcome = str(item.get("outcome") or "").strip().lower()
            if token and item_token == token:
                return item
            if slug and item_slug == slug:
                if outcome and item_outcome == outcome:
                    return item
                if not same_market_fallback:
                    same_market_fallback = item
        return same_market_fallback

    def _adopted_risk_prices(self, entry_price: float, audit: Dict[str, Any]) -> Tuple[float, float]:
        stop_loss_price = safe_float(audit.get("stop_loss_price"))
        take_profit_price = safe_float(audit.get("take_profit_price"))
        if entry_price > 0 and stop_loss_price <= 0:
            stop_pct = safe_float(os.getenv("POLYMARKET_INSIDER_STOP_LOSS_PCT"), 0.12)
            if stop_pct > 1:
                stop_pct /= 100.0
            stop_loss_price = max(0.01, round(entry_price * (1.0 - max(0.01, stop_pct)), 4))
        if entry_price > 0 and take_profit_price <= 0:
            take_pct = safe_float(os.getenv("POLYMARKET_INSIDER_TAKE_PROFIT_PCT"), 0.20)
            if take_pct > 1:
                take_pct /= 100.0
            take_profit_price = min(0.99, round(entry_price * (1.0 + max(0.01, take_pct)), 4))
        return stop_loss_price, take_profit_price

    def _open_position_from_live_row(self, row: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        token_id = self._live_position_token(row)
        if not token_id:
            return None
        size = self._live_position_size(row)
        if size <= 0:
            return None
        entry_price = safe_float(
            row.get("avgPrice") or row.get("averagePrice") or row.get("entryPrice") or row.get("price")
        )
        current_price = safe_float(row.get("curPrice") or row.get("currentPrice") or row.get("price"))
        entry_amount = safe_float(row.get("initialValue") or row.get("entryAmount") or row.get("costBasis"))
        if entry_amount <= 0 and entry_price > 0:
            entry_amount = round(entry_price * size, 2)
        if entry_price <= 0 or entry_amount <= 0:
            basis = self._activity_cost_basis_for_token(token_id, target_size=size)
            basis_price = safe_float(basis.get("entry_price"))
            basis_amount = safe_float(basis.get("entry_amount"))
            basis_entered_at = str(basis.get("entered_at") or "")
            if basis_price > 0:
                entry_price = basis_price
            if basis_amount > 0:
                entry_amount = round(entry_price * size, 2) if size > 0 and entry_price > 0 else round(basis_amount, 2)
            if basis_entered_at:
                row = dict(row)
                row.setdefault("timestamp", basis_entered_at)
        market_slug = str(row.get("slug") or row.get("eventSlug") or row.get("marketSlug") or row.get("market") or "")
        market_title = str(row.get("title") or row.get("market") or row.get("question") or market_slug or "Polymarket account position")
        entered_at = row.get("timestamp") or row.get("createdAt") or row.get("updatedAt")
        if isinstance(entered_at, (int, float)) and entered_at > 0:
            entered_at = datetime.fromtimestamp(int(entered_at), tz=timezone.utc).isoformat()
        if not entered_at:
            entered_at = datetime.now(timezone.utc).isoformat()
        audit = self._recent_audit_position_for_live_row(row)
        stop_loss_price, take_profit_price = self._adopted_risk_prices(entry_price, audit)
        source_address = str(audit.get("source_address") or "")
        signal_source = str(audit.get("signal_source") or "account_adopted")
        if signal_source == "account_reconcile":
            signal_source = "account_adopted"
        source_known = bool(source_address or audit.get("insider_signal_id") or signal_source not in {"account_adopted", "account_reconcile"})
        account_state = ACCOUNT_ADOPTED if source_known else QUARANTINED
        position = {
            "position_id": f"{token_id[:16]}-account",
            "status": "open",
            "entered_at": str(entered_at),
            "market_slug": market_slug,
            "market_title": market_title,
            "condition_id": row.get("conditionId") or row.get("condition_id") or "",
            "source_address": source_address,
            "signal_source": signal_source,
            "account_reconciled": True,
            "account_position_only": True,
            "account_reconciled_at": datetime.now(timezone.utc).isoformat(),
            "account_adopted_at": datetime.now(timezone.utc).isoformat(),
            "account_adoption_reason": "live account position imported into lifecycle kernel",
            "token_id": token_id,
            "outcome": str(row.get("outcome") or row.get("outcomeName") or ""),
            "direction": "BUY",
            "entry_price": entry_price,
            "current_price": current_price,
            "share_size": round(size, 6),
            "entry_amount": round(entry_amount, 2),
            "cost_basis_source": basis.get("cost_basis_source") if "basis" in locals() and basis else "polymarket_positions_api",
            "stop_loss_price": stop_loss_price,
            "take_profit_price": take_profit_price,
            "stop_loss_pct": safe_float(audit.get("stop_loss_pct")) or safe_float(os.getenv("POLYMARKET_INSIDER_STOP_LOSS_PCT"), 0.12),
            "take_profit_pct": safe_float(audit.get("take_profit_pct")) or safe_float(os.getenv("POLYMARKET_INSIDER_TAKE_PROFIT_PCT"), 0.20),
            "market_value_usdc": round(
                safe_float(row.get("currentValue") or row.get("value") or row.get("marketValue")),
                2,
            ),
            "max_loss_usdc": round(entry_amount, 2),
            "execution_mode": "live",
            "lifecycle_state": "account_adopted",
            "position_lifecycle_state": account_state,
            "position_lifecycle_reason": (
                "account position adopted with source attribution"
                if source_known
                else "account position adopted without source attribution; exit-only quarantine"
            ),
            "quarantined": not source_known,
            "insider_signal_id": audit.get("insider_signal_id") or "",
            "insider_market_type": audit.get("insider_market_type") or "",
            "market_structure": audit.get("market_structure") or {},
            "trade_decision": audit.get("trade_decision") or {},
        }
        apply_position_lifecycle_state(position, account_state, reason=position["position_lifecycle_reason"])
        return position

    def _live_reconcile_exit_result(
        self,
        position: Dict[str, Any],
        closed_row: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        entry_price = safe_float(position.get("entry_price"))
        entry_amount = safe_float(position.get("entry_amount"))
        share_size = safe_float(position.get("share_size"))
        realized_pnl = None
        exit_price = None

        if isinstance(closed_row, dict):
            realized_pnl = safe_float(
                closed_row.get("realizedPnl")
                if closed_row.get("realizedPnl") is not None
                else closed_row.get("cashPnl")
                if closed_row.get("cashPnl") is not None
                else closed_row.get("pnl"),
                None,
            )
            api_entry = safe_float(
                closed_row.get("totalBought")
                or closed_row.get("initialValue")
                or closed_row.get("entryAmount")
                or closed_row.get("costBasis")
            )
            if realized_pnl is not None and api_entry > 0 and entry_price > 0:
                exit_price = max(0.0, min(1.0, entry_price * (1.0 + realized_pnl / api_entry)))
            elif realized_pnl is not None and share_size > 0:
                exit_price = max(0.0, min(1.0, (entry_amount + realized_pnl) / share_size))
            else:
                exit_price = safe_float(
                    closed_row.get("avgSellPrice")
                    or closed_row.get("exitPrice")
                    or closed_row.get("curPrice")
                    or closed_row.get("price"),
                    None,
                )

        if exit_price is None:
            exit_price = entry_price if entry_price > 0 else None

        resolved_market = {
            "token_id": position.get("token_id") or "",
            "market_slug": position.get("market_slug") or "",
            "market_title": position.get("market_title") or "",
            "trade_outcome": position.get("outcome") or "",
            "trade_side": "SELL",
            "reference_price": exit_price,
            "price_source": "polymarket_account_reconcile",
            "price_quality": "account_authoritative" if closed_row else "account_missing_position",
            "price_age_seconds": 0,
            "price_fallback": not bool(closed_row),
            "price_error": "" if closed_row else "position absent from Polymarket account positions",
        }
        return {
            "success": True,
            "amount": share_size,
            "execution_mode": "live-reconcile",
            "tx_hash": "",
            "order_id": "",
            "approval_hashes": [],
            "resolved_market": resolved_market,
            "execution_price": exit_price,
            "execution_price_source": resolved_market["price_source"],
            "execution_price_quality": resolved_market["price_quality"],
            "position_id": position.get("position_id"),
            "exit_reason": "reconciled from Polymarket account: no live position balance",
            "realized_pnl_usdc": realized_pnl,
            "account_reconcile": {
                "closed_row_found": bool(closed_row),
                "closed_row": closed_row or {},
                "reconciled_at": datetime.now(timezone.utc).isoformat(),
            },
        }

    def reconcile_live_open_positions(self, force: bool = False) -> List[Dict[str, Any]]:
        """Make local live open state follow the actual Polymarket account.

        The account positions endpoint is authoritative for whether a live
        position still exists. Local state remains the strategy audit trail, but
        it must not keep stale opens that can distort risk and exit decisions.
        """
        if self.config.dry_run or self._live_reconcile_in_progress:
            return []
        now = time.time()
        if not force and now - self._last_live_reconcile_at < self._live_reconcile_interval_seconds:
            return []

        self._live_reconcile_in_progress = True
        self._last_live_reconcile_at = now
        try:
            account_positions = self._fetch_live_account_positions()
            raw_account_positions = list(account_positions)
            self._reconcile_pending_lifecycle_events(account_positions)
            residual_rows = [
                row
                for row in account_positions
                if self._live_position_is_zero_value_redeemable(row)
                or self._live_position_is_terminal_zero_value(row)
            ]
            residual_tokens = {
                self._live_position_token(row)
                for row in residual_rows
                if self._live_position_token(row)
            }
            residual_tokens.update(self._live_residual_tokens())
            for row in residual_rows:
                terminal_zero = self._live_position_is_terminal_zero_value(row)
                self._archive_live_residual_position(
                    row,
                    "archived live account residual: terminal zero-value loser"
                    if terminal_zero
                    else "archived live account residual: zero-value redeemable position",
                    residual_status="terminal_loss" if terminal_zero else "pending_redeem",
                )
            account_positions = [
                row
                for row in account_positions
                if self._live_position_token(row) not in residual_tokens
            ]
            live_tokens = {
                self._live_position_token(row)
                for row in account_positions
                if self._live_position_token(row) and self._live_position_size(row) > 0
            }
            live_rows_by_token = {
                self._live_position_token(row): row
                for row in account_positions
                if self._live_position_token(row) and self._live_position_size(row) > 0
            }
            local_open = [
                dict(position)
                for position in self.trade_state.get("open_positions", [])
                if position.get("status", "open") == "open"
                and str(position.get("execution_mode") or "") == "live"
            ]
            local_tokens = {
                str(position.get("token_id") or "").strip()
                for position in local_open
                if str(position.get("token_id") or "").strip()
            }
            stale = [
                position
                for position in local_open
                if str(position.get("token_id") or "").strip()
                and str(position.get("token_id") or "").strip() not in live_tokens
            ]

            results: List[Dict[str, Any]] = []
            for position in self.trade_state.get("open_positions", []) or []:
                token = str(position.get("token_id") or "").strip()
                if (
                    str(position.get("status") or "open").lower() == "open"
                    and str(position.get("execution_mode") or "").lower() == "live"
                    and token in live_rows_by_token
                    and str(position.get("position_lifecycle_state") or "").upper() not in {QUARANTINED, EXIT_PENDING}
                ):
                    row = live_rows_by_token[token]
                    position["share_size"] = round(self._live_position_size(row), 6)
                    position["current_price"] = safe_float(row.get("curPrice") or row.get("currentPrice") or row.get("price"))
                    position["market_value_usdc"] = round(
                        safe_float(row.get("currentValue") or row.get("value") or row.get("marketValue")),
                        2,
                    )
                    apply_position_lifecycle_state(
                        position,
                        ACTIVE_MANAGED,
                        reason="live account position confirmed during reconcile",
                    )
            for row in account_positions:
                token = self._live_position_token(row)
                if not token or token in local_tokens or token not in live_tokens:
                    continue
                position = self._open_position_from_live_row(row)
                if not position:
                    continue
                self.trade_state.setdefault("open_positions", []).append(position)
                local_tokens.add(token)
                results.append(
                    {
                        "success": True,
                        "execution_mode": "live-reconcile-import",
                        "position_id": position.get("position_id"),
                        "token_id": token,
                    }
                )

            if not stale:
                self.trade_state["last_live_reconcile_at"] = datetime.now(timezone.utc).isoformat()
                self.trade_state["last_live_reconcile_error"] = ""
                self.build_live_account_truth(account_positions=raw_account_positions, persist=True, reason="live_reconcile")
                self._save_trade_state()
                return results

            closed_rows = self._fetch_live_account_closed_positions()
            dust_share_size = max(0.0, safe_float(os.getenv("POLYMARKET_LIVE_DUST_SHARE_SIZE"), 0.01))
            for position in stale:
                token = str(position.get("token_id") or "").strip()
                actual_size = self._actual_live_position_size(token)
                if actual_size > dust_share_size:
                    continue
                closed_row = self._live_closed_row_by_token(token, closed_rows)
                result = self._live_reconcile_exit_result(position, closed_row)
                if actual_size > 0:
                    result["dust_share_size"] = round(actual_size, 8)
                    result["exit_reason"] = "reconciled from Polymarket account: only dust balance remains"
                self._record_trade(result)
                self._close_position_record(
                    str(position.get("position_id") or ""),
                    result,
                    "reconciled from Polymarket account: only dust balance remains"
                    if actual_size > 0
                    else "reconciled from Polymarket account: no live position balance",
                )
                results.append(result)

            self.trade_state["last_live_reconcile_at"] = datetime.now(timezone.utc).isoformat()
            self.trade_state["last_live_reconcile_error"] = ""
            self.build_live_account_truth(account_positions=raw_account_positions, persist=True, reason="live_reconcile")
            self._save_trade_state()
            return results
        except Exception as exc:
            self.trade_state["last_live_reconcile_error"] = str(exc)
            self._save_trade_state()
            return [{"success": False, "error": str(exc), "execution_mode": "live-reconcile"}]
        finally:
            self._live_reconcile_in_progress = False

    def _maybe_reconcile_live_open_positions(self) -> None:
        if self.config.dry_run:
            return
        enabled = os.getenv("POLYMARKET_LIVE_RECONCILE_OPEN_POSITIONS", "1").strip().lower()
        if enabled not in {"1", "true", "yes", "on"}:
            return
        self.reconcile_live_open_positions()

    def get_open_positions(self) -> List[Dict[str, Any]]:
        self._maybe_reconcile_live_open_positions()
        return [
            dict(position)
            for position in self.trade_state.get(self._active_open_positions_key(), [])
            if position.get("status", "open") == "open"
        ]

    def update_open_position_state(self, position_id: str, updates: Dict[str, Any]) -> None:
        if not position_id or not updates:
            return
        changed = False
        for position in self.trade_state.get(self._active_open_positions_key(), []):
            if position.get("position_id") != position_id or position.get("status", "open") != "open":
                continue
            for key, value in updates.items():
                if position.get(key) != value:
                    position[key] = value
                    changed = True
            break
        if changed:
            self._save_trade_state()

    def _market_exposure_cap(self) -> float:
        configured = safe_float(self.config.max_market_exposure)
        if configured > 0:
            return configured

        caps = [
            self.config.max_single_trade * 2.0,
        ]
        equity_cap = self.config.dry_run_initial_balance * max(0.01, self.config.market_exposure_equity_pct)
        if equity_cap > 0:
            caps.append(equity_cap)
        return round(min(caps), 2)

    def _market_open_positions(self, market_slug: str) -> List[Dict[str, Any]]:
        slug = str(market_slug or "")
        return [
            position
            for position in self.get_open_positions()
            if str(position.get("market_slug") or "") == slug
        ]

    def market_exposure(self, market_slug: str) -> float:
        return round(sum(safe_float(position.get("entry_amount")) for position in self._market_open_positions(market_slug)), 2)

    def _market_conflict_reason(self, resolved_market: Dict[str, Any]) -> str:
        slug = str(resolved_market.get("market_slug") or "")
        outcome = str(resolved_market.get("trade_outcome") or "").lower()
        direction = str(resolved_market.get("trade_side") or "").upper()
        for position in self._market_open_positions(slug):
            if str(position.get("position_lifecycle_state") or "").upper() == QUARANTINED or position.get("quarantined"):
                return (
                    "same-market quarantined live account position exists; "
                    "kernel allows only exit/reconcile until source is resolved"
                )
            existing_outcome = str(position.get("outcome") or "").lower()
            existing_direction = str(position.get("direction") or "").upper()
            if existing_outcome == outcome and existing_direction == direction:
                continue
            return (
                "same-market conflicting open position exists: "
                f"{position.get('direction')} {position.get('outcome')} "
                f"${safe_float(position.get('entry_amount')):,.2f}"
            )
        return ""

    def _record_open_position(self, signal: Dict[str, Any], result: Dict[str, Any]) -> None:
        resolved = result.get("resolved_market", {})
        reference_price = safe_float(resolved.get("reference_price"))
        share_size = safe_float(result.get("share_size"))
        if share_size <= 0 and reference_price > 0:
            share_size = round(safe_float(result.get("amount")) / reference_price, 6)
        stop_loss_pct = safe_float(signal.get("stop_loss_pct"))
        take_profit_pct = safe_float(signal.get("take_profit_pct"))
        stop_loss_price = safe_float(signal.get("stop_loss_price"))
        take_profit_price = safe_float(signal.get("take_profit_price"))
        if reference_price > 0 and stop_loss_pct > 0:
            stop_loss_price = max(0.01, round(reference_price * (1.0 - stop_loss_pct), 4))
        if reference_price > 0 and take_profit_pct > 0:
            take_profit_price = min(0.99, round(reference_price * (1.0 + take_profit_pct), 4))
        position_id = f"{resolved.get('token_id', '')[:16]}-{int(time.time())}"
        position = {
            "position_id": position_id,
            "status": "open",
            "entered_at": datetime.now(timezone.utc).isoformat(),
            "intent_id": int(signal.get("intent_id") or 0) or None,
            "intent_key": str(signal.get("intent_key") or ""),
            "market_slug": resolved.get("market_slug"),
            "market_title": resolved.get("market_title"),
            "condition_id": resolved.get("condition_id"),
            "source_address": str(signal.get("address") or ""),
            "signal_source": str(signal.get("signal_source") or "smart_money"),
            "insider_signal_id": str(signal.get("insider_signal_id") or ""),
            "insider_tier": str(signal.get("insider_tier") or ""),
            "insider_score": safe_float(signal.get("insider_score")),
            "insider_addresses": signal.get("insider_addresses") or [],
            "insider_market_type": str(signal.get("insider_market_type") or ""),
            "insider_criteria_hits": signal.get("insider_criteria_hits") or [],
            "insider_core_hits": safe_float(signal.get("insider_core_hits")),
            "insider_aux_hits": safe_float(signal.get("insider_aux_hits")),
            "insider_total_usdc": safe_float(signal.get("insider_total_usdc")),
            "insider_market_recent_usdc": safe_float(signal.get("insider_market_recent_usdc")),
            "insider_distinct_addresses": safe_float(signal.get("insider_distinct_addresses")),
            "insider_action_count": safe_float(signal.get("insider_action_count")),
            "insider_latest_hours_ago": safe_float(signal.get("insider_latest_hours_ago")),
            "insider_position_sizing": signal.get("insider_position_sizing") or {},
            "insider_followability": (signal.get("trade_decision") or {}).get("followability") or {},
            "trade_decision": signal.get("trade_decision") or {},
            "adaptive_trade": signal.get("adaptive_trade")
            or ((signal.get("trade_decision") or {}).get("edge_allocation") or {}).get("adaptive_trade")
            or {},
            "portfolio_risk_governor": (signal.get("trade_decision") or {}).get("portfolio_risk_governor")
            or signal.get("portfolio_risk_governor")
            or {},
            "market_structure": signal.get("market_structure") or {},
            "position_cap_usdc": safe_float(signal.get("position_cap_usdc")),
            "initial_cap_usdc": safe_float(signal.get("initial_cap_usdc")),
            "target_cap_usdc": safe_float(signal.get("target_cap_usdc")),
            "max_loss_usdc": safe_float(signal.get("max_loss_usdc")),
            "execution_exitability": signal.get("execution_exitability") or {},
            "execution_position_cap_usdc": safe_float(signal.get("execution_position_cap_usdc")),
            "decision_stage": str(signal.get("decision_stage") or ""),
            "insider_latest_action_ts": safe_int(signal.get("insider_latest_action_ts")),
            "last_confirmation_ts": safe_int(signal.get("insider_latest_action_ts")),
            "token_id": resolved.get("token_id"),
            "outcome": resolved.get("trade_outcome"),
            "direction": resolved.get("trade_side"),
            "entry_price": reference_price,
            "share_size": share_size,
            "entry_amount": safe_float(result.get("amount")),
            "stop_loss_price": stop_loss_price,
            "take_profit_price": take_profit_price,
            "stop_loss_pct": stop_loss_pct,
            "take_profit_pct": take_profit_pct,
            "rule_review_decision": signal.get("rule_review_decision"),
            "rule_review_score": safe_float(signal.get("rule_review_score")),
            "rule_review_reason": signal.get("rule_review_reason"),
            "max_entry_price": safe_float(signal.get("max_entry_price")),
            "entry_tx_hash": result.get("tx_hash"),
            "entry_order_id": result.get("order_id"),
            "execution_mode": result.get("execution_mode"),
            "position_lifecycle_state": (
                ACTIVE_MANAGED
                if str(result.get("execution_mode") or "").lower() == "live"
                or (
                    str(result.get("execution_mode") or "").lower() == "dry-run"
                    and self.persist_dry_run_state
                )
                else ""
            ),
            "position_lifecycle_reason": (
                "entry confirmed in managed position lifecycle"
                if str(result.get("execution_mode") or "").lower() == "live"
                or (
                    str(result.get("execution_mode") or "").lower() == "dry-run"
                    and self.persist_dry_run_state
                )
                else ""
            ),
        }
        if str(position.get("position_lifecycle_state") or "") == ACTIVE_MANAGED:
            apply_position_lifecycle_state(position, ACTIVE_MANAGED, reason="entry confirmed in managed position lifecycle")
        container_key = self._active_open_positions_key()
        positions = self.trade_state.setdefault(container_key, [])
        positions.append(position)
        self.trade_state[container_key] = positions[-100:]
        self._save_trade_state()

    def _close_position_record(self, position_id: str, exit_result: Dict[str, Any], exit_reason: str) -> None:
        container_key = self._active_open_positions_key()
        open_positions = self.trade_state.setdefault(container_key, [])
        closed_positions = self.trade_state.setdefault("closed_positions", [])
        remaining_open: List[Dict[str, Any]] = []
        for position in open_positions:
            if position.get("position_id") != position_id or position.get("status", "open") != "open":
                remaining_open.append(position)
                continue
            resolved_market = exit_result.get("resolved_market", {})
            raw_exit_price = exit_result.get("execution_price")
            if raw_exit_price is None and "reference_price" in resolved_market:
                raw_exit_price = resolved_market.get("reference_price")
            current_price = safe_float(raw_exit_price) if raw_exit_price is not None else None
            entry_price = safe_float(position.get("entry_price"))
            original_share_size = safe_float(position.get("share_size"))
            original_entry_amount = safe_float(position.get("entry_amount"))
            requested_close_share_size = safe_float(exit_result.get("close_share_size"))
            partial_requested = bool(exit_result.get("partial_exit"))
            close_share_size = original_share_size
            if partial_requested and requested_close_share_size > 0 and original_share_size > 0:
                close_share_size = min(original_share_size, requested_close_share_size)
            close_ratio = 1.0
            if original_share_size > 0:
                close_ratio = max(0.0, min(close_share_size / original_share_size, 1.0))
            partial_close = partial_requested and 0 < close_ratio < 0.999
            closed_entry_amount = round(original_entry_amount * close_ratio, 2)
            realized_pnl_pct = None
            if entry_price > 0 and current_price is not None and current_price >= 0:
                realized_pnl_pct = round((current_price - entry_price) / entry_price, 4)
            realized_pnl_usdc = safe_float(exit_result.get("realized_pnl_usdc"), None)
            if partial_close:
                realized_pnl_usdc = None
            if realized_pnl_usdc is None and realized_pnl_pct is not None:
                realized_pnl_usdc = round(closed_entry_amount * realized_pnl_pct, 2)
            closed_position = dict(position)
            if isinstance(exit_result.get("state_updates"), dict):
                closed_position.update(exit_result.get("state_updates") or {})
            closed_position.update(
                {
                    "status": "closed",
                    "closed_at": datetime.now(timezone.utc).isoformat(),
                    "exit_reason": exit_reason,
                    "exit_price": current_price,
                    "exit_price_source": exit_result.get("execution_price_source") or resolved_market.get("price_source") or "",
                    "exit_price_quality": exit_result.get("execution_price_quality") or resolved_market.get("price_quality") or "",
                    "exit_price_age_seconds": resolved_market.get("price_age_seconds"),
                    "exit_price_fallback": bool(resolved_market.get("price_fallback")),
                    "exit_price_error": resolved_market.get("price_error") or "",
                    "exit_price_priced": current_price is not None,
                    "exit_tx_hash": exit_result.get("tx_hash"),
                    "exit_order_id": exit_result.get("order_id"),
                    "realized_pnl_pct": realized_pnl_pct,
                    "realized_pnl_usdc": realized_pnl_usdc,
                    "partial_exit": partial_close,
                    "parent_position_id": position.get("position_id") if partial_close else "",
                    "closed_share_size": round(close_share_size, 6),
                    "remaining_share_size": round(original_share_size - close_share_size, 6) if partial_close else 0.0,
                    "share_size": round(close_share_size, 6),
                    "entry_amount": closed_entry_amount,
                }
            )
            apply_position_lifecycle_state(closed_position, CLOSED, reason=exit_reason)
            if partial_close:
                closed_position["position_id"] = f"{position_id}-partial-{int(time.time())}"
                remaining_position = dict(position)
                remaining_position.update(exit_result.get("state_updates") or {})
                remaining_position["lifecycle_state"] = "runner"
                apply_position_lifecycle_state(
                    remaining_position,
                    ACTIVE_MANAGED,
                    reason="runner remains open after partial profit protection",
                )
                remaining_position["share_size"] = round(original_share_size - close_share_size, 6)
                remaining_position["entry_amount"] = round(original_entry_amount - closed_entry_amount, 2)
                remaining_position["protected_entry_amount"] = closed_entry_amount
                remaining_position["protected_realized_pnl_usdc"] = realized_pnl_usdc
                remaining_position["profit_protection_exit_price"] = current_price
                remaining_open.append(remaining_position)
            closed_positions.append(closed_position)
            self._append_closed_position_ledger(closed_position)
            continue
        self.trade_state[container_key] = remaining_open[-100:]
        self.trade_state["closed_positions"] = closed_positions[-100:]
        self._save_trade_state()

    def force_close_all_open_positions(self, exit_reason: str = "operator pause") -> List[Dict[str, Any]]:
        results: List[Dict[str, Any]] = []
        for position in list(self.get_open_positions()):
            result = self.execute_exit(position, exit_reason, {"force_exit": True, "operator_pause": True})
            if not result.get("success") and self.config.dry_run:
                entry_price = safe_float(position.get("entry_price"))
                fallback = {
                    "success": True,
                    "amount": safe_float(position.get("share_size")),
                    "execution_mode": "dry-run-exit",
                    "tx_hash": f"dryclear-{str(position.get('position_id') or '')[:10]}",
                    "order_id": f"dryclear-{str(position.get('position_id') or '')[:10]}",
                    "approval_hashes": [],
                    "resolved_market": {
                        "token_id": position.get("token_id") or "",
                        "reference_price": entry_price,
                        "price_source": "operator_pause_unpriced",
                        "price_quality": "operator_pause_unpriced",
                        "price_age_seconds": None,
                        "price_fallback": True,
                        "price_error": result.get("error") or "",
                    },
                    "execution_price": entry_price,
                    "execution_price_source": "operator_pause_unpriced",
                    "execution_price_quality": "operator_pause_unpriced",
                    "position_id": position.get("position_id"),
                    "exit_reason": exit_reason,
                    "review": {"force_exit": True, "operator_pause": True, "fallback_close": True},
                }
                self._record_trade(fallback)
                self._close_position_record(str(position.get("position_id") or ""), fallback, exit_reason)
                result = fallback
            results.append(result)
        return results

    @staticmethod
    def _raw_tx_bytes(signed_tx) -> bytes:
        return getattr(signed_tx, "rawTransaction", getattr(signed_tx, "raw_transaction"))

    def _connect_web3(self) -> Web3:
        last_error = None
        for rpc_url in POLYGON_RPC_CANDIDATES:
            if not rpc_url:
                continue
            try:
                client = Web3(Web3.HTTPProvider(rpc_url))
                if client.is_connected():
                    self.rpc_url = rpc_url
                    return client
                last_error = f"not connected: {rpc_url}"
            except Exception as exc:
                last_error = f"{rpc_url}: {exc}"
        raise RuntimeError(f"Unable to connect to Polygon RPC ({last_error})")

    def check_wallet_balance(self) -> Dict[str, Any]:
        if not self.wallet_address:
            return {"usdc": 0.0, "matic": 0.0, "sufficient": False, "error": "wallet address is not configured"}
        try:
            matic_balance = self.w3.from_wei(self.w3.eth.get_balance(self.wallet_address), "ether")
            usdc_balance = self.usdc.functions.balanceOf(self.trading_address).call() / 10**6
            usdce_balance = self.usdce.functions.balanceOf(self.wallet_address).call() / 10**6
            available_collateral = safe_float(usdc_balance)
            if self.config.auto_wrap_usdce_to_pusd:
                available_collateral += safe_float(usdce_balance)
            gas_sufficient = safe_float(matic_balance) >= self.config.min_balance_matic
            return {
                "usdc": float(usdc_balance),
                "pusd": float(usdc_balance),
                "usdce": float(usdce_balance),
                "available_collateral": round(available_collateral, 6),
                "matic": float(matic_balance),
                "sufficient": gas_sufficient,
                "gas_sufficient": gas_sufficient,
                "legacy_min_balance_usdc": float(self.config.min_balance_usdc),
                "wallet_address": self.wallet_address,
                "trading_address": self.trading_address,
            }
        except Exception as exc:
            return {"usdc": 0.0, "matic": 0.0, "sufficient": False, "error": str(exc)}

    def hard_position_cap(self, signal: Dict[str, Any]) -> float:
        """Return the maximum principal this signal is allowed to put at risk."""
        explicit_cap = safe_float(signal.get("position_cap_usdc"))
        if explicit_cap > 0:
            return round(explicit_cap, 2)

        candidates: List[float] = []
        for key in ("initial_cap_usdc", "max_loss_usdc"):
            value = safe_float(signal.get(key))
            if value > 0:
                candidates.append(value)

        decision = signal.get("trade_decision") if isinstance(signal.get("trade_decision"), dict) else {}
        loss_budget = decision.get("loss_budget") if isinstance(decision.get("loss_budget"), dict) else {}
        for key in ("position_cap_usdc", "initial_cap_usdc", "max_loss_budget_usdc"):
            value = safe_float(loss_budget.get(key))
            if value > 0:
                candidates.append(value)

        if candidates:
            return round(min(candidates), 2)

        if os.getenv("POLYMARKET_RISK_BUDGET_ACTIVE", "1").strip().lower() in {"1", "true", "yes", "on"}:
            pct = TradeConfig._env_float("POLYMARKET_RISK_BUDGET_BASE_PCT", 0.50)
            pct = max(0.02, min(pct, 1.0))
            return round(self.config.max_single_trade * pct, 2)
        return 0.0

    @staticmethod
    def _capital_allocation_from_signal(signal: Dict[str, Any]) -> Dict[str, Any]:
        signal = signal if isinstance(signal, dict) else {}
        decision = signal.get("trade_decision") if isinstance(signal.get("trade_decision"), dict) else {}
        edge_allocation = signal.get("edge_allocation") if isinstance(signal.get("edge_allocation"), dict) else {}
        if not edge_allocation and isinstance(decision.get("edge_allocation"), dict):
            edge_allocation = decision.get("edge_allocation") or {}
        capital = edge_allocation.get("capital_allocation") if isinstance(edge_allocation.get("capital_allocation"), dict) else {}
        recovery_floor = edge_allocation.get("recovery_floor") if isinstance(edge_allocation.get("recovery_floor"), dict) else {}
        return {"edge_allocation": edge_allocation, "capital_allocation": capital, "recovery_floor": recovery_floor}

    @staticmethod
    def _signal_is_insider_money(signal: Dict[str, Any]) -> bool:
        signal = signal if isinstance(signal, dict) else {}
        source = str(signal.get("signal_source") or signal.get("source") or "").lower()
        if source == "insider_money":
            return True
        if safe_float(signal.get("insider_score") or signal.get("score")) > 0 and safe_float(signal.get("total_size")) > 0:
            return True
        criteria = signal.get("criteria") or signal.get("insider_criteria_hits")
        return isinstance(criteria, list) and bool(criteria)

    @staticmethod
    def _closed_position_dt(position: Dict[str, Any]) -> Optional[datetime]:
        for key in ("closed_at", "ledger_recorded_at", "exit_at"):
            value = str(position.get(key) or "")
            if not value:
                continue
            try:
                parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=timezone.utc)
                return parsed.astimezone(timezone.utc)
            except ValueError:
                continue
        return None

    @staticmethod
    def _closed_position_pnl(position: Dict[str, Any]) -> float:
        for key in ("realized_pnl_usdc", "pnl_usdc", "profit_usdc"):
            value = safe_float(position.get(key), None)
            if value is not None:
                return value
        entry = safe_float(position.get("entry_amount"))
        exit_value = safe_float(position.get("exit_value_usdc") or position.get("exit_amount"))
        if entry > 0 or exit_value > 0:
            return exit_value - entry
        pct = safe_float(position.get("realized_pnl_pct"), None)
        if pct is not None and entry > 0:
            return entry * pct
        return 0.0

    @staticmethod
    def _closed_position_is_terminal_loss(position: Dict[str, Any]) -> bool:
        state = str(position.get("position_lifecycle_state") or "").upper()
        reason = str(position.get("exit_reason") or position.get("position_lifecycle_reason") or "").lower()
        price_source = str(position.get("exit_price_source") or "").lower()
        pct = safe_float(position.get("realized_pnl_pct"), None)
        pnl = TradeExecutor._closed_position_pnl(position)
        return (
            state == TERMINAL_LOSS
            or bool(position.get("terminal_zero_value"))
            or "terminal_zero" in price_source
            or (pct is not None and pct <= -0.99)
            or ("terminal" in reason and pnl < 0)
        )

    @staticmethod
    def _closed_position_blocks_strategy_recovery(position: Dict[str, Any]) -> bool:
        if not TradeExecutor._closed_position_is_terminal_loss(position):
            return False
        reason = str(
            position.get("exit_reason")
            or position.get("position_lifecycle_reason")
            or position.get("residual_reason")
            or ""
        ).lower()
        adoption_reason = str(position.get("account_adoption_reason") or "").lower()
        source = str(position.get("signal_source") or "").lower()
        if position.get("account_position_only"):
            return False
        if "archived live account residual" in reason:
            return False
        if "account position imported into lifecycle kernel" in adoption_reason:
            return False
        if source in {"account_adopted", "account_reconcile"}:
            return False
        return True

    @staticmethod
    def _closed_position_is_insider_strategy(position: Dict[str, Any]) -> bool:
        source = str(position.get("signal_source") or "").lower()
        if source == "insider_money":
            return True
        if position.get("account_position_only"):
            return False
        if safe_float(position.get("insider_score")) > 0 or safe_float(position.get("insider_total_usdc")) > 0:
            return True
        criteria = position.get("insider_criteria_hits") or position.get("criteria")
        return isinstance(criteria, list) and bool(criteria)

    def _iter_closed_position_ledger_records(self) -> List[Dict[str, Any]]:
        records: List[Dict[str, Any]] = []
        seen = set()
        for path in self._iter_closed_position_ledger_files():
            try:
                with open(path, "r", encoding="utf-8") as handle:
                    for line in handle:
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            record = json.loads(line)
                        except json.JSONDecodeError:
                            continue
                        key = self._closed_position_ledger_key(record) or str(record.get("position_id") or "")
                        if key and key in seen:
                            continue
                        if key:
                            seen.add(key)
                        records.append(record)
            except FileNotFoundError:
                continue
        return records

    def _strategy_cohort_recovery_state(self) -> Dict[str, Any]:
        if os.getenv("POLYMARKET_STRATEGY_COHORT_RECOVERY_ACTIVE", "1").strip().lower() not in {"1", "true", "yes", "on"}:
            return {"active": False, "applies": False, "multiplier": 0.0, "reason": "strategy cohort recovery disabled"}

        now_ts = time.time()
        cached_at, cached = self._strategy_cohort_recovery_cache
        cache_seconds = max(10, TradeConfig._env_int("POLYMARKET_STRATEGY_COHORT_RECOVERY_CACHE_SECONDS", 60))
        if cached and now_ts - cached_at < cache_seconds:
            return dict(cached)

        pending = self.trade_state.get("pending_lifecycle_events") if isinstance(self.trade_state.get("pending_lifecycle_events"), list) else []
        quarantined = [
            row for row in self.trade_state.get("open_positions", []) or []
            if str(row.get("position_lifecycle_state") or "").upper() == QUARANTINED
        ]
        if pending or quarantined:
            payload = {
                "active": True,
                "applies": False,
                "multiplier": 0.0,
                "reason": f"lifecycle not clean: pending={len(pending)} quarantined={len(quarantined)}",
            }
            self._strategy_cohort_recovery_cache = (now_ts, payload)
            return dict(payload)

        now_dt = datetime.now(timezone.utc)
        lookback_hours = max(1.0, TradeConfig._env_float("POLYMARKET_STRATEGY_COHORT_RECOVERY_LOOKBACK_HOURS", 72.0))
        short_hours = max(1.0, TradeConfig._env_float("POLYMARKET_STRATEGY_COHORT_RECOVERY_SHORT_HOURS", 20.0))
        cutoff = now_dt - timedelta(hours=lookback_hours)
        short_cutoff = now_dt - timedelta(hours=short_hours)
        min_count = max(1, TradeConfig._env_int("POLYMARKET_STRATEGY_COHORT_RECOVERY_MIN_TRADES", 20))
        min_pnl = TradeConfig._env_float("POLYMARKET_STRATEGY_COHORT_RECOVERY_MIN_PNL_USDC", 0.0)
        min_profit_factor = max(1.0, TradeConfig._env_float("POLYMARKET_STRATEGY_COHORT_RECOVERY_MIN_PROFIT_FACTOR", 1.10))
        short_min_pnl = TradeConfig._env_float("POLYMARKET_STRATEGY_COHORT_RECOVERY_SHORT_MIN_PNL_USDC", 0.0)
        multiplier = max(0.05, min(TradeConfig._env_float("POLYMARKET_STRATEGY_COHORT_RECOVERY_MULTIPLIER", 0.65), 1.0))

        count = 0
        pnl = 0.0
        entry = 0.0
        gains = 0.0
        losses = 0.0
        short_count = 0
        short_pnl = 0.0
        managed_terminal = 0
        ignored_residual_terminal = 0

        for position in self._iter_closed_position_ledger_records():
            if not self._closed_position_is_insider_strategy(position):
                continue
            closed_at = self._closed_position_dt(position)
            if not closed_at or closed_at < cutoff:
                continue
            if self._closed_position_is_terminal_loss(position):
                if self._closed_position_blocks_strategy_recovery(position):
                    managed_terminal += 1
                else:
                    ignored_residual_terminal += 1
                    continue
            row_pnl = self._closed_position_pnl(position)
            row_entry = safe_float(position.get("entry_amount"))
            count += 1
            pnl += row_pnl
            entry += max(0.0, row_entry)
            if row_pnl > 0:
                gains += row_pnl
            elif row_pnl < 0:
                losses += abs(row_pnl)
            if closed_at >= short_cutoff:
                short_count += 1
                short_pnl += row_pnl

        profit_factor = gains / losses if losses > 0 else (999.0 if gains > 0 else 0.0)
        roi = pnl / entry if entry > 0 else 0.0
        applies = (
            managed_terminal == 0
            and count >= min_count
            and pnl >= min_pnl
            and profit_factor >= min_profit_factor
            and (short_count < 3 or short_pnl >= short_min_pnl)
        )
        if managed_terminal > 0:
            reason = f"managed terminal loss blocks recovery: {managed_terminal}"
        elif count < min_count:
            reason = f"insufficient insider cohort trades: count={count} min={min_count}"
        elif pnl < min_pnl:
            reason = f"insider cohort pnl below threshold: ${pnl:.2f} < ${min_pnl:.2f}"
        elif profit_factor < min_profit_factor:
            reason = f"insider cohort profit factor too low: {profit_factor:.2f} < {min_profit_factor:.2f}"
        elif short_count >= 3 and short_pnl < short_min_pnl:
            reason = f"short-window cohort not healthy: ${short_pnl:.2f} < ${short_min_pnl:.2f}"
        else:
            reason = (
                f"insider cohort healthy: count={count} pnl=${pnl:.2f} "
                f"roi={roi * 100:.1f}% pf={profit_factor:.2f}"
            )
        if ignored_residual_terminal:
            reason = f"{reason}; ignored historical residual terminal={ignored_residual_terminal}"

        payload = {
            "active": True,
            "applies": applies,
            "multiplier": round(multiplier if applies else 0.0, 4),
            "lookback_hours": lookback_hours,
            "short_hours": short_hours,
            "count": count,
            "pnl_usdc": round(pnl, 2),
            "entry_usdc": round(entry, 2),
            "roi_pct": round(roi * 100.0, 2) if entry > 0 else 0.0,
            "profit_factor": round(profit_factor, 2) if profit_factor < 900 else 999.0,
            "short_count": short_count,
            "short_pnl_usdc": round(short_pnl, 2),
            "managed_terminal_count": managed_terminal,
            "ignored_residual_terminal_count": ignored_residual_terminal,
            "reason": reason,
        }
        self._strategy_cohort_recovery_cache = (now_ts, payload)
        return dict(payload)

    @staticmethod
    def _account_regime_target_multiplier(state: str) -> float:
        state = state.upper()
        defaults = {
            "ATTACK": 1.00,
            "NORMAL": 0.90,
            "PROTECT": 0.70,
            "RECOVERY": TradeConfig._env_float(
                "POLYMARKET_STRATEGY_COHORT_RECOVERY_MULTIPLIER",
                0.65,
            ),
        }
        env_key = f"POLYMARKET_ACCOUNT_REGIME_COHORT_{state}_MULTIPLIER"
        return max(0.05, min(TradeConfig._env_float(env_key, defaults.get(state, 0.0)), 1.0))

    def _account_regime_kernel_for_signal(
        self,
        account_state: Dict[str, Any],
        signal: Dict[str, Any],
        capital: Dict[str, Any],
        recovery_floor: Dict[str, Any],
    ) -> Dict[str, Any]:
        base = max(0.0, min(safe_float(account_state.get("position_multiplier"), 1.0), 1.0))
        state = str(account_state.get("state") or "OFF").upper()
        capital_mode = str(capital.get("mode") or "STANDARD").upper()
        multiplier = base
        reasons: List[str] = [f"{state.lower()} base {base:.2f}"]

        if os.getenv("POLYMARKET_ACCOUNT_REGIME_KERNEL_ACTIVE", "1").strip().lower() not in {"1", "true", "yes", "on"}:
            return {
                "active": False,
                "state": state,
                "capital_mode": capital_mode,
                "base_multiplier": round(base, 4),
                "multiplier": round(multiplier, 4),
                "reason": "account regime kernel disabled",
            }

        recovery_reason = str(recovery_floor.get("reason") or "").lower()
        lifecycle_blocks_restore = (
            "lifecycle not clean" in recovery_reason
            or "recent terminal loss count" in recovery_reason
        )

        if state == "RECOVERY":
            if capital_mode in {"ATTACK_RESTORE", "CORE_RECOVERY"} and not lifecycle_blocks_restore:
                restored = safe_float(capital.get("recovery_multiplier"))
                if restored > multiplier:
                    multiplier = restored
                    reasons.append(f"capital {capital_mode.lower()} {restored:.2f}")
            elif recovery_floor.get("applies") and capital.get("allow_recovery_floor", True):
                floor = safe_float(recovery_floor.get("multiplier"))
                if floor > multiplier:
                    multiplier = floor
                    reasons.append(f"recovery floor {floor:.2f}")

        cohort = self._strategy_cohort_recovery_state()
        can_use_cohort = (
            state in {"ATTACK", "NORMAL", "PROTECT", "RECOVERY"}
            and capital_mode in {"CORE_RECOVERY", "ATTACK_RESTORE"}
            and capital.get("allow_recovery_floor", True)
            and self._signal_is_insider_money(signal)
            and not lifecycle_blocks_restore
            and cohort.get("applies")
        )
        if can_use_cohort:
            target = self._account_regime_target_multiplier(state)
            if target > multiplier:
                multiplier = target
                reasons.append(f"healthy insider cohort target {target:.2f}")
        elif capital_mode == "DEFENSIVE":
            reasons.append("defensive signal is never boosted")
        elif not self._signal_is_insider_money(signal):
            reasons.append("non-insider signal is not boosted")
        elif lifecycle_blocks_restore:
            reasons.append("lifecycle blocks boost")
        elif not cohort.get("applies"):
            reasons.append(f"cohort not healthy: {cohort.get('reason')}")

        return {
            "active": True,
            "state": state,
            "capital_mode": capital_mode,
            "base_multiplier": round(base, 4),
            "multiplier": round(max(0.0, min(multiplier, 1.0)), 4),
            "cohort": cohort,
            "reason": "; ".join(reasons),
        }

    def _account_position_multiplier_for_signal(self, signal: Dict[str, Any]) -> float:
        account_state = self.account_risk_state()
        capital_payload = self._capital_allocation_from_signal(signal)
        recovery_floor = capital_payload.get("recovery_floor") or {}
        capital = capital_payload.get("capital_allocation") or {}
        regime = self._account_regime_kernel_for_signal(account_state, signal, capital, recovery_floor)
        multiplier = safe_float(regime.get("multiplier"), safe_float(account_state.get("position_multiplier"), 1.0))
        return max(0.0, min(multiplier, 1.0))

    def _cash_budget_context(self, account_state: Optional[Dict[str, Any]] = None) -> Dict[str, float]:
        if self.config.dry_run:
            return {}
        try:
            balance = self.check_wallet_balance()
        except Exception:
            return {}
        cash = safe_float(balance.get("available_collateral") or balance.get("usdc") or balance.get("pusd"))
        equity = safe_float(
            (account_state or {}).get("equity_usdc")
            or self.trade_state.get("last_live_equity_usdc")
            or self.config.live_initial_balance
        )
        return {
            "cash_balance_usdc": max(0.0, cash),
            "equity_usdc": max(0.0, equity),
            "min_order_usdc": max(0.0, safe_float(self.config.clob_min_order_usdc)),
        }

    def calculate_position(self, signal):
        approved_amount = safe_float(signal.get("approved_position_amount_usdc"))
        if (
            str(signal.get("position_sizing_owner") or "") in {"scheme_d_v16_allocator", "scheme_d_v16_ppi"}
            and str(signal.get("signal_source") or "") == "scheme_d_ppi"
            and approved_amount > 0
        ):
            signal["execution_budget"] = {
                "active": True,
                "strategy": "scheme_d_v16_allocator_approved",
                "amount": round(approved_amount, 2),
                "reason": "position size already approved by v16 plus market allocator",
            }
            return round(approved_amount, 2)
        signal_size = safe_float(signal.get("total_size"))
        strength = safe_float(signal.get("trend_strength"))
        size_multiplier = safe_float(signal.get("position_multiplier"), 1.0)
        size_multiplier = max(0.0, min(size_multiplier, 1.0))

        if strength >= 85:
            ratio = 0.15
        elif strength >= 80:
            ratio = 0.12
        else:
            ratio = 0.10

        amount = signal_size * ratio * size_multiplier
        amount = min(amount, self.config.max_single_trade)
        position_cap = self.hard_position_cap(signal)
        if position_cap > 0:
            amount = min(amount, position_cap)
        execution_cap = safe_float(signal.get("execution_position_cap_usdc"))
        account_state = self.account_risk_state()
        capital_payload = self._capital_allocation_from_signal(signal)
        account_regime = self._account_regime_kernel_for_signal(
            account_state,
            signal,
            capital_payload.get("capital_allocation") or {},
            capital_payload.get("recovery_floor") or {},
        )
        try:
            from execution_budget_kernel import ExecutionBudgetKernel

            budget = ExecutionBudgetKernel().allocate(
                signal,
                nominal_amount=amount,
                account_state=account_state,
                account_regime=account_regime,
                execution_cap=execution_cap,
                **self._cash_budget_context(account_state),
            )
        except Exception as exc:
            multiplier = safe_float(account_regime.get("multiplier"), safe_float(account_state.get("position_multiplier"), 1.0))
            adjusted = amount * max(0.0, min(multiplier, 1.0))
            if execution_cap > 0:
                adjusted = min(adjusted, execution_cap)
            budget = {
                "active": False,
                "amount": round(max(adjusted, 0.0), 2),
                "reason": f"execution budget fallback: {exc}",
                "account_multiplier": round(max(0.0, min(multiplier, 1.0)), 4),
            }
        signal["execution_budget"] = budget
        return round(max(safe_float(budget.get("amount")), 0.0), 2)

    def _live_market_value_usdc(self) -> float:
        if not self.trading_address:
            return 0.0
        try:
            response = self.session.get(
                f"{DATA_API}/positions",
                params={
                    "user": self.trading_address.lower(),
                    "limit": 100,
                    "offset": 0,
                    "sizeThreshold": 0,
                },
                timeout=self.config.request_timeout,
            )
            response.raise_for_status()
            payload = response.json()
        except Exception:
            return 0.0
        if not isinstance(payload, list):
            return 0.0
        total = 0.0
        for row in payload:
            if not isinstance(row, dict):
                continue
            value = safe_float(row.get("currentValue") or row.get("value") or row.get("marketValue"))
            if value <= 0:
                size = safe_float(row.get("size") or row.get("amount") or row.get("balance"))
                price = safe_float(row.get("curPrice") or row.get("currentPrice") or row.get("price"))
                if size > 0 and price > 0:
                    value = size * price
            total += max(0.0, value)
        return round(total, 2)

    def account_equity_usdc(self) -> float:
        if self.config.dry_run:
            truth = dry_run_account_truth(self.trade_state, self.ledger_dir, self.config.dry_run_initial_balance)
            return round(max(0.0, safe_float(truth.get("total_equity_usdc"))), 2)
        try:
            truth = self.build_live_account_truth(reason="account_equity")
            equity = safe_float(truth.get("total_equity_usdc"))
            if equity > 0:
                return round(equity, 2)
        except Exception:
            pass
        balance = self.check_wallet_balance()
        cash = safe_float(balance.get("available_collateral") or balance.get("usdc") or balance.get("pusd"))
        equity = round(max(0.0, cash + self._live_market_value_usdc()), 2)
        self._record_live_equity(equity)
        return equity

    def _record_live_equity(self, equity: float) -> None:
        equity = safe_float(equity)
        if self.config.dry_run or equity <= 0:
            return
        bootstrap_high = TradeConfig._env_float("POLYMARKET_EQUITY_HIGH_WATERMARK_BOOTSTRAP", 0.0)
        current_high = max(
            bootstrap_high,
            safe_float(self.trade_state.get("live_equity_high_watermark_usdc")),
            safe_float(self.trade_state.get("equity_high_watermark_usdc")),
            equity,
        )
        if (
            safe_float(self.trade_state.get("last_live_equity_usdc")) == equity
            and safe_float(self.trade_state.get("live_equity_high_watermark_usdc")) == current_high
        ):
            return
        self.trade_state["last_live_equity_usdc"] = round(equity, 2)
        self.trade_state["live_equity_high_watermark_usdc"] = round(current_high, 2)
        self.trade_state["last_live_equity_at"] = datetime.now(timezone.utc).isoformat()
        self._save_trade_state()

    def account_risk_state(self) -> Dict[str, Any]:
        if self.config.dry_run or not self.config.account_risk_state_active:
            return {
                "active": False,
                "state": "OFF",
                "position_multiplier": 1.0,
                "daily_multiplier": 1.0,
                "reason": "account risk state disabled",
            }

        now = time.time()
        cached_at, cached = getattr(self, "_account_risk_state_cache", (0.0, {}))
        if cached and now - cached_at < 30:
            return dict(cached)

        equity = self.account_equity_usdc()
        initial = safe_float(self.config.live_initial_balance)
        high = max(
            safe_float(os.getenv("POLYMARKET_EQUITY_HIGH_WATERMARK_BOOTSTRAP", "0")),
            safe_float(self.trade_state.get("live_equity_high_watermark_usdc")),
            equity,
        )
        import lean_strategy as v16_strategy

        risk = v16_strategy.account_risk_kernel(equity, high)
        drawdown_pct = risk.drawdown
        pnl_pct = (equity - initial) / initial if initial > 0 else 0.0
        payload = {
            "active": True,
            "state": "CONTINUOUS_RISK",
            "kernel_type": "continuous_drawdown",
            "position_multiplier": round(risk.multiplier, 4),
            "position_cap_usdc": round(risk.usd_cap, 2),
            "cap_scope": "pre_ppi_base_amount",
            "daily_multiplier": 1.0,
            "equity_usdc": round(equity, 2),
            "initial_balance_usdc": round(initial, 2) if initial > 0 else None,
            "high_watermark_usdc": round(high, 2),
            "drawdown_pct": round(drawdown_pct * 100.0, 2),
            "pnl_pct": round(pnl_pct * 100.0, 2) if initial > 0 else None,
            "reason": "V16 continuous drawdown risk kernel; capacity control only.",
            "sizing_owner": "scheme_d_v16_allocator",
        }
        self.trade_state["account_risk_state"] = payload
        self._save_trade_state()
        self._account_risk_state_cache = (now, payload)
        return dict(payload)

    def effective_single_trade_cap(self, signal: Optional[Dict[str, Any]] = None) -> float:
        cap = round(max(0.0, self.config.max_single_trade), 2)
        signal = signal or {}
        if (
            str(signal.get("position_sizing_owner") or "") in {"scheme_d_v16_allocator", "scheme_d_v16_ppi"}
            and str(signal.get("signal_source") or "") == "scheme_d_ppi"
        ):
            return cap
        state = self.account_risk_state()
        if not state.get("active"):
            return cap
        capital_payload = self._capital_allocation_from_signal(signal)
        regime = self._account_regime_kernel_for_signal(
            state,
            signal,
            capital_payload.get("capital_allocation") or {},
            capital_payload.get("recovery_floor") or {},
        )
        try:
            from execution_budget_kernel import ExecutionBudgetKernel

            budget = ExecutionBudgetKernel().allocate(
                signal,
                nominal_amount=cap,
                account_state=state,
                account_regime=regime,
                **self._cash_budget_context(state),
            )
            return round(max(0.0, safe_float(budget.get("amount"))), 2)
        except Exception:
            multiplier = safe_float(regime.get("multiplier"), safe_float(state.get("position_multiplier"), 1.0))
            return round(max(0.0, cap * max(0.0, min(multiplier, 1.0))), 2)

    def risk_check(
        self,
        signal: Dict[str, Any],
        amount: float,
        resolved_market: Optional[Dict[str, Any]] = None,
    ) -> Tuple[bool, str]:
        if amount <= 0:
            return False, "Computed position size is zero"
        single_cap = self.effective_single_trade_cap(signal)
        if amount > single_cap:
            state = self.account_risk_state()
            suffix = f" ({state.get('state')} account risk state)" if state.get("active") else ""
            return False, f"Trade amount ${amount:.2f} exceeds effective single-trade cap ${single_cap:.2f}{suffix}"
        if safe_float(signal.get("trend_strength")) < self.config.min_trend_strength:
            return False, "Trend strength is below the live-trading threshold"

        max_entry_price = safe_float(signal.get("max_entry_price"))
        current_price, current_price_source = self._entry_cap_check_price(signal, resolved_market or {})
        if max_entry_price > 0 and current_price > 0 and current_price > max_entry_price:
            return False, (
                f"Current market price {current_price:.2f} is above rule-review entry cap "
                f"{max_entry_price:.2f} ({current_price_source})"
            )
        if str(signal.get("trade_intent") or "entry") == "entry" and resolved_market:
            conflict = self._market_conflict_reason(resolved_market)
            if conflict and not bool(signal.get("allow_same_market_conflict")):
                return False, conflict + "; close or reverse the old position before entering"

            slug = str(resolved_market.get("market_slug") or "")
            exposure_before = self.market_exposure(slug)
            exposure_cap = self._market_exposure_cap()
            if exposure_cap > 0 and exposure_before + amount > exposure_cap:
                return False, (
                    "Market exposure cap would be exceeded: "
                    f"${exposure_before + amount:,.2f} > ${exposure_cap:,.2f}"
                )

        if self.config.dry_run:
            return True, "ok"

        balance = self.check_wallet_balance()
        if not balance["sufficient"]:
            return False, (
                f"Wallet/gas not ready: pUSD={balance.get('usdc', 0):.2f}, "
                f"USDC.e={balance.get('usdce', 0):.2f}, POL={balance.get('matic', 0):.4f}"
            )
        available = safe_float(balance.get("available_collateral"))
        if available < amount:
            return False, (
                f"Available collateral ${available:.2f} is below cash-aware order size ${amount:.2f}"
            )
        if balance["usdc"] < amount:
            if not self.config.auto_wrap_usdce_to_pusd:
                return False, f"pUSD balance ${balance['usdc']:.2f} is below required ${amount:.2f}"
        return True, "ok"

    @staticmethod
    def _entry_cap_check_price(signal: Dict[str, Any], resolved_market: Dict[str, Any]) -> Tuple[float, str]:
        """Use executable CLOB price for entry cap checks when available.

        Gamma can be stale or resolution-oriented while CLOB is the actual venue.
        The cap still blocks chasing; this only makes the comparison use the
        same price surface the order would execute against.
        """
        liq = signal.get("auto_trade_liquidity") or {}
        side = str((resolved_market or {}).get("trade_side") or signal.get("direction") or signal.get("side") or "BUY").upper()
        if isinstance(liq, dict) and liq.get("sufficient", True):
            if side == "BUY":
                price = safe_float(liq.get("effective_price") or liq.get("best_ask"))
                if price > 0:
                    return price, "clob_effective_buy"
            elif side == "SELL":
                price = safe_float(liq.get("effective_price") or liq.get("best_bid"))
                if price > 0:
                    return price, "clob_effective_sell"
        return safe_float((resolved_market or {}).get("reference_price")), str(
            (resolved_market or {}).get("price_source") or "reference_price"
        )

    def _send_contract_transaction(self, fn, nonce: int, gas: int) -> Tuple[str, int]:
        tx = fn.build_transaction(
            {
                "from": self.account.address,
                "nonce": nonce,
                "gas": gas,
                "gasPrice": self.w3.eth.gas_price,
                "chainId": CHAIN_ID,
            }
        )
        signed = self.w3.eth.account.sign_transaction(tx, self.account.key)
        tx_hash = self.w3.eth.send_raw_transaction(self._raw_tx_bytes(signed))
        receipt = self.w3.eth.wait_for_transaction_receipt(tx_hash, timeout=180)
        if receipt["status"] != 1:
            raise RuntimeError(f"contract transaction failed: {tx_hash.hex()}")
        return tx_hash.hex(), nonce + 1

    def ensure_pusd_collateral(self, minimum_amount: float) -> List[str]:
        tx_hashes: List[str] = []
        if self.config.dry_run or not self.config.auto_wrap_usdce_to_pusd:
            return tx_hashes

        collateral_address = self.trading_address or self.wallet_address
        pusd_balance = self.usdc.functions.balanceOf(collateral_address).call() / 10**6
        if safe_float(pusd_balance) >= minimum_amount:
            return tx_hashes

        usdce_balance = self.usdce.functions.balanceOf(self.wallet_address).call() / 10**6
        deficit = max(0.0, minimum_amount - safe_float(pusd_balance))
        wrap_amount = deficit + max(0.0, safe_float(self.config.auto_wrap_buffer_usdc))
        max_wrap = safe_float(self.config.auto_wrap_max_usdc)
        if max_wrap > 0:
            wrap_amount = min(wrap_amount, max_wrap)
        wrap_amount = min(wrap_amount, safe_float(usdce_balance))
        if wrap_amount < deficit:
            raise RuntimeError(
                f"pUSD ${pusd_balance:.2f} is below required ${minimum_amount:.2f}, "
                f"and USDC.e ${usdce_balance:.2f} is not enough to auto-wrap"
            )

        wrap_units = int(wrap_amount * 10**6)
        nonce = self.w3.eth.get_transaction_count(self.account.address)
        allowance = self.usdce.functions.allowance(self.wallet_address, COLLATERAL_ONRAMP_CONTRACT).call()
        if allowance < wrap_units:
            approve_hash, nonce = self._send_contract_transaction(
                self.usdce.functions.approve(COLLATERAL_ONRAMP_CONTRACT, wrap_units),
                nonce,
                110000,
            )
            tx_hashes.append(approve_hash)

        wrap_hash, _ = self._send_contract_transaction(
            self.collateral_onramp.functions.wrap(USDCE_CONTRACT, collateral_address, wrap_units),
            nonce,
            220000,
        )
        tx_hashes.append(wrap_hash)
        return tx_hashes

    def _current_allowances(self) -> Dict[str, float]:
        allowances: Dict[str, float] = {}
        for spender in USDC_APPROVAL_SPENDERS:
            raw = self.usdc.functions.allowance(self.wallet_address, spender).call()
            allowances[spender] = raw / 10**6
        return allowances

    def ensure_usdc_allowances(self, minimum_amount: float) -> List[str]:
        approvals: List[str] = []
        if self.config.dry_run:
            return approvals
        if (self.trading_address or "").lower() != (self.wallet_address or "").lower():
            return approvals

        allowances = self._current_allowances()
        if all(amount >= minimum_amount for amount in allowances.values()):
            return approvals

        target_allowance = safe_float(self.config.collateral_approval_usdc)
        if target_allowance <= 0:
            target_allowance = max(minimum_amount, safe_float(self.config.max_single_trade))
        target_allowance = max(minimum_amount, target_allowance)
        approval_units = int(target_allowance * 10**6)
        nonce = self.w3.eth.get_transaction_count(self.account.address)

        for spender in USDC_APPROVAL_SPENDERS:
            if allowances.get(spender, 0.0) >= minimum_amount:
                continue

            tx_hash, nonce = self._send_contract_transaction(
                self.usdc.functions.approve(spender, approval_units),
                nonce,
                110000,
            )
            approvals.append(tx_hash)

        return approvals

    @staticmethod
    def _normalize_condition_id(value: Any) -> str:
        condition_id = str(value or "").strip()
        if not condition_id:
            return ""
        if not condition_id.startswith("0x"):
            condition_id = "0x" + condition_id
        if len(condition_id) != 66:
            return ""
        return condition_id.lower()

    def _fetch_redeemable_positions(self, limit: int) -> List[Dict[str, Any]]:
        if not self.wallet_address or limit <= 0:
            return []
        rows: List[Dict[str, Any]] = []
        offset = 0
        page_size = min(500, max(1, limit))
        while len(rows) < limit:
            response = self.session.get(
                f"{DATA_API}/positions",
                params={
                    "user": (self.trading_address or self.wallet_address).lower(),
                    "redeemable": "true",
                    "sizeThreshold": 0,
                    "limit": page_size,
                    "offset": offset,
                    "sortBy": "TOKENS",
                    "sortDirection": "DESC",
                },
                timeout=self.config.request_timeout,
            )
            response.raise_for_status()
            payload = response.json()
            page = payload.get("data") if isinstance(payload, dict) else payload
            if not isinstance(page, list) or not page:
                break
            rows.extend([item for item in page if isinstance(item, dict)])
            if len(page) < page_size:
                break
            offset += page_size
        return rows[:limit]

    def _standard_redeem_collateral(self, condition_id: str, asset: str) -> Optional[str]:
        zero_parent = b"\x00" * 32
        asset_id = safe_int(asset)
        for collateral in (USDC_CONTRACT, USDCE_CONTRACT):
            for index_set in (1, 2):
                try:
                    collection_id = self.ctf.functions.getCollectionId(zero_parent, bytes.fromhex(condition_id[2:]), index_set).call()
                    position_id = self.ctf.functions.getPositionId(collateral, collection_id).call()
                    balance = self.ctf.functions.balanceOf(self.wallet_address, position_id).call()
                except Exception:
                    continue
                if (asset_id and position_id == asset_id) or balance > 0:
                    return collateral
        return None

    def _append_redemption_ledger(self, record: Dict[str, Any]) -> None:
        os.makedirs(self.ledger_dir, exist_ok=True)
        path = os.path.join(self.ledger_dir, f"live-redemptions-{self._today_utc()[:7]}.jsonl")
        payload = dict(record)
        payload["ledger_event"] = "live_redemption"
        payload["ledger_recorded_at"] = datetime.now(timezone.utc).isoformat()
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(json.dumps(payload, ensure_ascii=False, sort_keys=True) + "\n")

    def auto_redeem_resolved_positions(self) -> List[Dict[str, Any]]:
        results: List[Dict[str, Any]] = []
        if self.config.dry_run or not self.config.auto_redeem_resolved:
            return results
        if not self.wallet_address or not self.account:
            return results
        self.reconcile_live_open_positions()

        try:
            positions = self._fetch_redeemable_positions(self.config.auto_redeem_max_positions)
        except Exception as exc:
            return [{"success": False, "error": f"redeemable position fetch failed: {exc}"}]

        nonce = self.w3.eth.get_transaction_count(self.account.address)
        seen: set[str] = set()
        for position in positions:
            condition_id = self._normalize_condition_id(position.get("conditionId") or position.get("condition_id"))
            if not condition_id:
                continue
            if self._live_position_is_zero_value_redeemable(position) and self._live_residual_redeem_deferred(position):
                continue
            negative_risk = position.get("negativeRisk")
            outcome_index = safe_int(position.get("outcomeIndex"))
            size = safe_float(position.get("size"))
            if size < self.config.auto_redeem_min_size:
                continue
            key = f"{condition_id}:{negative_risk}:{outcome_index}"
            if key in seen:
                continue
            seen.add(key)

            before_pusd = self.usdc.functions.balanceOf(self.wallet_address).call()
            before_usdce = self.usdce.functions.balanceOf(self.wallet_address).call()
            try:
                if negative_risk is True:
                    amounts = [0, 0]
                    amounts[max(0, min(outcome_index, 1))] = int(size * 10**6)
                    fn = self.neg_risk_adapter.functions.redeemPositions(bytes.fromhex(condition_id[2:]), amounts)
                    fn.call({"from": self.account.address})
                    tx_hash, nonce = self._send_contract_transaction(fn, nonce, 260000)
                    redemption_type = "negative_risk"
                    collateral = ""
                elif negative_risk is False:
                    collateral = self._standard_redeem_collateral(condition_id, str(position.get("asset") or ""))
                    if not collateral:
                        raise RuntimeError("could not match held token to pUSD or USDC.e collateral")
                    zero_parent = b"\x00" * 32
                    fn = self.ctf.functions.redeemPositions(
                        collateral,
                        zero_parent,
                        bytes.fromhex(condition_id[2:]),
                        [1, 2],
                    )
                    fn.call({"from": self.account.address})
                    tx_hash, nonce = self._send_contract_transaction(fn, nonce, 260000)
                    redemption_type = "standard"
                else:
                    raise RuntimeError(f"unsupported negativeRisk value: {negative_risk!r}")

                after_pusd = self.usdc.functions.balanceOf(self.wallet_address).call()
                after_usdce = self.usdce.functions.balanceOf(self.wallet_address).call()
                record = {
                    "success": True,
                    "tx_hash": tx_hash,
                    "type": redemption_type,
                    "condition_id": condition_id,
                    "market": position.get("title") or position.get("slug") or "",
                    "outcome": position.get("outcome") or "",
                    "outcome_index": outcome_index,
                    "size": size,
                    "collateral": collateral,
                    "pusd_delta": round((after_pusd - before_pusd) / 10**6, 6),
                    "usdce_delta": round((after_usdce - before_usdce) / 10**6, 6),
                }
            except Exception as exc:
                if self._live_position_is_zero_value_redeemable(position):
                    self._archive_live_residual_position(
                        position,
                        "live residual redeem deferred after failed redemption attempt",
                        redeem_error=str(exc),
                    )
                record = {
                    "success": False,
                    "error": str(exc),
                    "condition_id": condition_id,
                    "market": position.get("title") or position.get("slug") or "",
                    "outcome": position.get("outcome") or "",
                    "outcome_index": outcome_index,
                    "size": size,
                    "negative_risk": negative_risk,
                }
            self._append_redemption_ledger(record)
            results.append(record)
        return results

    def _parse_json_field(self, value) -> List[Any]:
        if value is None:
            return []
        if isinstance(value, list):
            return value
        if isinstance(value, str):
            try:
                parsed = json.loads(value)
                return parsed if isinstance(parsed, list) else []
            except json.JSONDecodeError:
                return []
        return []

    def _fetch_market_by_slug(self, slug: str) -> Dict[str, Any]:
        response = self.session.get(
            f"{GAMMA_API}/markets/slug/{slug}",
            timeout=self.config.request_timeout,
        )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise RuntimeError(f"Unexpected market payload for slug {slug}")
        return payload

    @staticmethod
    def _price_max_age_seconds() -> int:
        try:
            return int(float(os.getenv("POLYMARKET_PRICE_MAX_AGE_SECONDS", "1800")))
        except (TypeError, ValueError):
            return 1800

    def _market_status_snapshot(self, market_slug: str, existing_payload: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        market = existing_payload if isinstance(existing_payload, dict) else {}
        if not market and market_slug:
            try:
                market = self._fetch_market_by_slug(market_slug)
            except Exception:
                market = {}

        closed = bool(market.get("closed"))
        archived = bool(market.get("archived"))
        active = bool(market.get("active", True))
        accepting_orders = bool(market.get("acceptingOrders", True))
        end_passed = False
        end_value = market.get("endDate") or market.get("end_date_iso") or market.get("endDateIso")
        if end_value:
            try:
                end_dt = datetime.fromisoformat(str(end_value).replace("Z", "+00:00"))
                if end_dt.tzinfo is None:
                    end_dt = end_dt.replace(tzinfo=timezone.utc)
                end_passed = end_dt.astimezone(timezone.utc) <= datetime.now(timezone.utc)
            except ValueError:
                pass
        return {
            "market_closed": closed,
            "market_archived": archived,
            "market_active": active,
            "market_accepting_orders": accepting_orders,
            "market_end_passed": end_passed,
            "market_payload": market,
        }

    def _snapshot_from_price(self, position: Dict[str, Any], price_snapshot, error: Exception | str | None = None, include_market_status: bool = True) -> Dict[str, Any]:
        price = safe_float(price_snapshot.price)
        token_seed = str(position.get("position_id") or price_snapshot.market_slug or "cached")
        market_slug = price_snapshot.market_slug or position.get("market_slug")
        status = self._market_status_snapshot(str(market_slug or ""), price_snapshot.market_payload) if include_market_status else {
            "market_closed": False,
            "market_archived": False,
            "market_active": True,
            "market_accepting_orders": True,
            "market_end_passed": False,
            "market_payload": price_snapshot.market_payload or {},
        }
        return {
            "market_title": position.get("market_title") or position.get("market") or "",
            "market_slug": market_slug,
            "requested_outcome": price_snapshot.outcome or position.get("outcome"),
            "requested_direction": "SELL",
            "trade_outcome": price_snapshot.outcome or position.get("outcome"),
            "trade_side": "SELL",
            "token_id": position.get("token_id") or price_snapshot.token_id or f"cached-{token_seed}",
            "condition_id": position.get("condition_id") or "",
            "tick_size": "0.01",
            "neg_risk": False,
            "reference_price": price,
            "market_closed": status["market_closed"],
            "market_archived": status["market_archived"],
            "market_active": status["market_active"],
            "market_accepting_orders": status["market_accepting_orders"],
            "market_end_passed": status["market_end_passed"],
            "terminal_price": price <= 0.001 or price >= 0.999,
            "market_payload": status["market_payload"],
            "price_source": price_snapshot.source,
            "price_quality": price_snapshot.quality,
            "price_age_seconds": price_snapshot.age_seconds,
            "price_fallback": price_snapshot.fallback,
            "price_error": str(error or price_snapshot.error or ""),
        }

    def _cached_position_snapshot(self, position: Dict[str, Any], error: Exception | str | None = None) -> Dict[str, Any]:
        try:
            price_snapshot = self.price_resolver.resolve_position(
                position,
                allow_clob=False,
                allow_gamma=False,
                allow_cache=True,
            )
        except Exception as exc:
            raise RuntimeError(f"{error}; {exc}" if error else str(exc)) from exc

        return self._snapshot_from_price(position, price_snapshot, error, include_market_status=False)

    def _resolve_exit_market(self, position: Dict[str, Any], allow_cache: bool) -> Dict[str, Any]:
        try:
            price_snapshot = self.price_resolver.resolve_position(
                position,
                allow_clob=True,
                allow_gamma=False,
                allow_cache=allow_cache,
            )
        except Exception as exc:
            raise RuntimeError(f"Exit execution price unavailable: {exc}") from exc
        return self._snapshot_from_price(position, price_snapshot)

    def _position_exit_order_target(self, position: Dict[str, Any], error: Exception | str | None = None) -> Dict[str, Any]:
        token_id = str(position.get("token_id") or "").strip()
        if not token_id:
            raise RuntimeError("Position token_id is missing; cannot submit exit order")
        return {
            "market_title": position.get("market_title") or position.get("market") or "",
            "market_slug": position.get("market_slug"),
            "requested_outcome": position.get("outcome"),
            "requested_direction": "SELL",
            "trade_outcome": position.get("outcome"),
            "trade_side": "SELL",
            "token_id": token_id,
            "condition_id": position.get("condition_id") or "",
            "tick_size": "0.01",
            "neg_risk": False,
            "market_closed": False,
            "market_archived": False,
            "market_active": True,
            "market_accepting_orders": True,
            "market_end_passed": False,
            "terminal_price": False,
            "market_payload": {},
            "price_source": "unpriced_order_target",
            "price_quality": "unpriced",
            "price_age_seconds": None,
            "price_fallback": False,
            "price_error": str(error or ""),
        }

    @staticmethod
    def _fill_execution_price(fill: Dict[str, Any]) -> Optional[float]:
        trade = fill.get("trade") if isinstance(fill, dict) else None
        if not isinstance(trade, dict):
            return None
        for key in (
            "price",
            "avgPrice",
            "averagePrice",
            "fillPrice",
            "filledPrice",
            "matchedPrice",
            "executionPrice",
        ):
            if key in trade:
                price = safe_float(trade.get(key))
                if 0 <= price <= 1:
                    return price
        return None

    @staticmethod
    def _fill_share_size(fill: Dict[str, Any]) -> float:
        trade = fill.get("trade") if isinstance(fill, dict) else None
        if not isinstance(trade, dict):
            return 0.0
        for key in ("size", "shares", "quantity", "amount"):
            value = safe_float(trade.get(key))
            if value > 0:
                return value
        return 0.0

    def _executed_entry_share_size(
        self,
        response: Dict[str, Any],
        fill: Dict[str, Any],
        resolved_market: Dict[str, Any],
    ) -> float:
        fill_size = self._fill_share_size(fill)
        if fill_size > 0:
            return round(fill_size, 6)

        if isinstance(response, dict):
            if str(resolved_market.get("trade_side") or "").upper() == "BUY":
                response_size = safe_float(response.get("takingAmount"))
            else:
                response_size = safe_float(response.get("makingAmount"))
            if response_size > 0:
                return round(response_size, 6)
        return 0.0

    def _actual_live_position_size(self, token_id: str) -> float:
        token = str(token_id or "").strip()
        if not token:
            return 0.0
        try:
            holder = Web3.to_checksum_address(self.trading_address or self.wallet_address)
            raw = self.ctf.functions.balanceOf(holder, int(token)).call()
            if raw > 0:
                return raw / 10**6
        except Exception:
            pass
        try:
            rows = self.session.get(
                f"{DATA_API}/positions",
                params={
                    "user": (self.trading_address or self.wallet_address).lower(),
                    "sizeThreshold": 0,
                    "limit": 100,
                },
                timeout=self.config.request_timeout,
            )
            rows.raise_for_status()
            payload = rows.json()
            if isinstance(payload, list):
                for row in payload:
                    asset = str(row.get("asset") or row.get("tokenId") or row.get("token_id") or "")
                    if asset == token:
                        return safe_float(row.get("size") or row.get("balance") or row.get("shares"))
        except Exception:
            pass
        return 0.0

    def _resolve_sell_as_buy(self, requested_outcome: str, outcomes: List[str]) -> str:
        normalized = [item.strip() for item in outcomes if str(item).strip()]
        if len(normalized) != 2:
            raise RuntimeError("SELL mirroring only supports binary markets")

        lowered = {item.lower(): item for item in normalized}
        requested_lower = requested_outcome.strip().lower()

        if requested_lower == "yes" and "no" in lowered:
            return lowered["no"]
        if requested_lower == "no" and "yes" in lowered:
            return lowered["yes"]

        for outcome in normalized:
            if outcome.lower() != requested_lower:
                return outcome
        raise RuntimeError("Could not resolve opposite outcome for SELL signal")

    def resolve_market(self, signal: Dict[str, Any]) -> Dict[str, Any]:
        slug = signal.get("market_slug")
        if not slug:
            raise RuntimeError("Signal is missing market_slug; cannot resolve trade target")

        market = self._fetch_market_by_slug(slug)
        close_position = bool(signal.get("close_position"))
        closed = bool(market.get("closed"))
        archived = bool(market.get("archived"))
        active = bool(market.get("active"))
        accepting_orders = bool(market.get("acceptingOrders", True))
        end_value = market.get("endDate") or market.get("end_date_iso") or market.get("endDateIso")
        end_passed = False
        if end_value:
            try:
                end_dt = datetime.fromisoformat(str(end_value).replace("Z", "+00:00"))
                if end_dt.tzinfo is None:
                    end_dt = end_dt.replace(tzinfo=timezone.utc)
                if end_dt.astimezone(timezone.utc) <= datetime.now(timezone.utc):
                    end_passed = True
            except ValueError:
                pass
        if (closed or archived or not active or not accepting_orders or end_passed) and not close_position:
            raise RuntimeError(f"Market {slug} is not currently accepting orders")

        outcomes = [str(item) for item in self._parse_json_field(market.get("outcomes"))]
        token_ids = [str(item) for item in self._parse_json_field(market.get("clobTokenIds"))]
        prices = [safe_float(item) for item in self._parse_json_field(market.get("outcomePrices"))]
        if len(outcomes) != len(token_ids) or not outcomes:
            raise RuntimeError(f"Market {slug} is missing token metadata")

        requested_direction = (signal.get("direction") or signal.get("side") or "BUY").upper()
        requested_outcome = str(signal.get("outcome") or "")

        trade_outcome = requested_outcome
        trade_side = requested_direction
        if requested_direction == "SELL" and not close_position:
            trade_outcome = self._resolve_sell_as_buy(requested_outcome, outcomes)
            trade_side = "BUY"

        try:
            outcome_index = [item.lower() for item in outcomes].index(trade_outcome.lower())
        except ValueError as exc:
            raise RuntimeError(
                f"Outcome {trade_outcome!r} is not present in market {slug}: {outcomes}"
            ) from exc

        reference_price = prices[outcome_index] if outcome_index < len(prices) else safe_float(signal.get("avg_price"))
        return {
            "market_title": market.get("question") or signal.get("market"),
            "market_slug": slug,
            "requested_outcome": requested_outcome,
            "requested_direction": requested_direction,
            "trade_outcome": outcomes[outcome_index],
            "trade_side": trade_side,
            "token_id": token_ids[outcome_index],
            "condition_id": market.get("conditionId") or market.get("condition_id") or "",
            "tick_size": str(market.get("orderPriceMinTickSize") or "0.01"),
            "neg_risk": bool(market.get("negRisk") or market.get("negRiskOther")),
            "reference_price": reference_price,
            "market_closed": closed,
            "market_archived": archived,
            "market_active": active,
            "market_accepting_orders": accepting_orders,
            "market_end_passed": end_passed,
            "terminal_price": reference_price <= 0.001 or reference_price >= 0.999,
            "market_payload": market,
            "price_source": "gamma",
            "price_quality": "gamma",
            "price_age_seconds": 0,
            "price_fallback": False,
            "price_error": "",
        }

    def _build_clob_client(self):
        self._configure_clob_http_client()
        try:
            from py_clob_client_v2.client import ClobClient
            from py_clob_client_v2.clob_types import ApiCreds
        except ImportError:
            from py_clob_client.client import ClobClient
            from py_clob_client.clob_types import ApiCreds

        api_key = os.getenv("POLYMARKET_CLOB_API_KEY", "").strip()
        api_secret = os.getenv("POLYMARKET_CLOB_API_SECRET", "").strip()
        api_passphrase = os.getenv("POLYMARKET_CLOB_API_PASSPHRASE", "").strip()
        configured_creds = [api_key, api_secret, api_passphrase]
        if any(configured_creds) and not all(configured_creds):
            raise RuntimeError(
                "Incomplete CLOB API credentials: set POLYMARKET_CLOB_API_KEY, "
                "POLYMARKET_CLOB_API_SECRET, and POLYMARKET_CLOB_API_PASSPHRASE together"
            )
        creds = (
            ApiCreds(api_key=api_key, api_secret=api_secret, api_passphrase=api_passphrase)
            if all(configured_creds)
            else None
        )
        client_kwargs = {
            "host": CLOB_HOST,
            "chain_id": CHAIN_ID,
            "key": self._private_key_hex(),
            "creds": creds,
            "signature_type": self.signature_type,
            "funder": self.funder,
        }
        try:
            client = ClobClient(**client_kwargs, retry_on_error=True)
        except TypeError:
            client = ClobClient(**client_kwargs)
        if creds is None:
            if hasattr(client, "create_or_derive_api_creds"):
                client.set_api_creds(client.create_or_derive_api_creds())
            else:
                client.set_api_creds(client.create_or_derive_api_key())
        return client

    def _configure_clob_http_client(self) -> None:
        timeout_seconds = max(10.0, safe_float(getattr(self.config, "request_timeout", 20), 20.0))
        try:
            import httpx
            import py_clob_client_v2.http_helpers.helpers as helpers

            existing = getattr(helpers, "_http_client", None)
            try:
                if existing is not None:
                    existing.close()
            except Exception:
                pass
            helpers._http_client = httpx.Client(
                http2=True,
                timeout=httpx.Timeout(
                    timeout_seconds,
                    connect=timeout_seconds,
                    read=timeout_seconds,
                    write=timeout_seconds,
                    pool=timeout_seconds,
                ),
            )
        except Exception:
            return

    def _extract_order_id(self, response: Any) -> str:
        if isinstance(response, dict):
            return str(
                response.get("orderID")
                or response.get("orderId")
                or response.get("id")
                or response.get("status")
                or ""
            )
        return str(response)

    def _clob_market_order_block_reason(self, resolved_market: Dict[str, Any], amount: float) -> str:
        """Reject orders that would serialize to zero maker/taker amounts before hitting CLOB."""
        amount = safe_float(amount)
        if amount <= 0:
            return "CLOB market order amount is zero"

        token_id = str(resolved_market.get("token_id") or "").strip()
        if not token_id:
            return "CLOB market order token_id is missing"

        side = str(resolved_market.get("trade_side") or "").upper()
        if side not in {"BUY", "SELL"}:
            return f"CLOB market order side {side or '<empty>'} is invalid"

        reference_price = safe_float(resolved_market.get("reference_price"))
        if reference_price <= 0 or reference_price >= 1:
            return f"CLOB market order reference price {reference_price:.4f} is not tradable"

        if side == "BUY":
            notional_usdc = amount
            share_size = amount / reference_price
        else:
            share_size = amount
            notional_usdc = amount * reference_price

        min_notional = max(0.0, safe_float(self.config.clob_min_order_usdc))
        if min_notional > 0 and notional_usdc < min_notional:
            return f"CLOB market order notional ${notional_usdc:.4f} is below minimum ${min_notional:.2f}"

        collateral_units = int(notional_usdc * 1_000_000)
        share_units = int(share_size * 1_000_000)
        if collateral_units <= 0 or share_units <= 0:
            return (
                "CLOB market order would round to zero "
                f"(notional=${notional_usdc:.8f}, shares={share_size:.8f})"
            )
        return ""

    def _poll_recent_fill(
        self,
        token_id: str,
        submitted_at: int,
    ) -> Dict[str, Any]:
        start_ts = max(0, submitted_at - 120)
        for _ in range(self.config.poll_attempts):
            page = self.session.get(
                f"{DATA_API}/activity",
                params={
                    "user": (self.trading_address or self.wallet_address).lower(),
                    "type": "TRADE",
                    "start": start_ts,
                    "end": int(time.time()),
                    "limit": 25,
                    "offset": 0,
                    "sortBy": "TIMESTAMP",
                    "sortDirection": "DESC",
                },
                timeout=self.config.request_timeout,
            )
            page.raise_for_status()
            trades = page.json()
            if isinstance(trades, list):
                for trade in trades:
                    if str(trade.get("asset") or "") == token_id:
                        return {
                            "transaction_hash": trade.get("transactionHash") or "",
                            "trade": trade,
                        }
            time.sleep(self.config.poll_delay_seconds)
        return {"transaction_hash": "", "trade": None}

    def _submit_market_order(self, resolved_market: Dict[str, Any], amount: float) -> Dict[str, Any]:
        try:
            from py_clob_client_v2.clob_types import MarketOrderArgs, OrderType
            from py_clob_client_v2.order_builder.constants import BUY, SELL
        except ImportError:
            from py_clob_client.clob_types import MarketOrderArgs, OrderType
            from py_clob_client.order_builder.constants import BUY, SELL

        block_reason = self._clob_market_order_block_reason(resolved_market, amount)
        if block_reason:
            raise RuntimeError(block_reason)
        client = self._build_clob_client()
        side = BUY if resolved_market["trade_side"] == "BUY" else SELL
        order_args = MarketOrderArgs(
            token_id=resolved_market["token_id"],
            amount=amount,
            side=side,
            order_type=OrderType.FOK,
        )
        signed_order = client.create_market_order(order_args)
        response = client.post_order(signed_order, OrderType.FOK)
        return response if isinstance(response, dict) else {"raw": response}

    def get_position_market_snapshot(self, position: Dict[str, Any], prefer_cache: bool = False) -> Dict[str, Any]:
        if prefer_cache:
            return self._cached_position_snapshot(position)
        try:
            price_snapshot = self.price_resolver.resolve_position(
                position,
                allow_clob=True,
                allow_gamma=True,
                allow_cache=True,
            )
            return self._snapshot_from_price(position, price_snapshot)
        except Exception as exc:
            raise RuntimeError(str(exc)) from exc

    def execute_trade(self, signal: Dict[str, Any]) -> Dict[str, Any]:
        trade_intent = str(signal.get("trade_intent") or "entry")
        amount = self.calculate_position(signal)
        paused, control_state = is_trading_paused(self.project_root, self.config.data_dir)
        if paused:
            reason = control_state.get("reason") or "operator pause"
            return {
                "success": False,
                "skipped": True,
                "error": f"trading paused: {reason}",
                "amount": amount,
                "control_state": control_state,
            }
        resolved_market = signal.get("_scheme_e_resolved_market")
        if not isinstance(resolved_market, dict) or not resolved_market.get("token_id"):
            try:
                resolved_market = self.resolve_market(signal)
            except Exception as exc:
                return {"success": False, "error": f"Market resolution failed: {exc}", "amount": amount}

        risk_ok, risk_reason = self.risk_check(signal, amount, resolved_market)
        if not risk_ok:
            return {
                "success": False,
                "error": risk_reason,
                "amount": amount,
                "resolved_market": resolved_market,
            }

        try:
            collateral_hashes = self.ensure_pusd_collateral(amount)
            approval_hashes = collateral_hashes + self.ensure_usdc_allowances(amount)
        except Exception as exc:
            return {"success": False, "error": f"Collateral setup failed: {exc}", "amount": amount}

        submitted_at = int(time.time())
        before_live_size = 0.0
        if not self.config.dry_run and trade_intent == "entry":
            try:
                before_live_size = self._account_live_position_size(str(resolved_market.get("token_id") or ""))
            except Exception:
                before_live_size = self._actual_live_position_size(str(resolved_market.get("token_id") or ""))

        if self.config.dry_run:
            reference = f"dryrun-{resolved_market['token_id'][:10]}"
            share_size = 0.0
            if resolved_market.get("trade_side") == "BUY" and safe_float(resolved_market.get("reference_price")) > 0:
                share_size = round(amount / safe_float(resolved_market.get("reference_price")), 6)
            result = {
                "success": True,
                "amount": amount,
                "share_size": share_size,
                "execution_mode": "dry-run",
                "tx_hash": reference,
                "order_id": reference,
                "approval_hashes": approval_hashes,
                "resolved_market": resolved_market,
                "rule_review": {
                    "decision": signal.get("rule_review_decision"),
                    "score": signal.get("rule_review_score"),
                    "reason": signal.get("rule_review_reason"),
                    "max_entry_price": signal.get("max_entry_price"),
                    "stop_loss_price": signal.get("stop_loss_price"),
                    "take_profit_price": signal.get("take_profit_price"),
                },
            }
            if trade_intent == "entry" and self.persist_dry_run_state:
                self._record_trade(result)
                self._record_open_position(signal, result)
            return result

        pending_event_id = ""
        if trade_intent == "entry":
            pending_event_id = self._record_pending_lifecycle_event(
                state=ENTRY_SUBMITTED,
                token_id=str(resolved_market.get("token_id") or ""),
                market_slug=str(resolved_market.get("market_slug") or ""),
                outcome=str(resolved_market.get("trade_outcome") or ""),
                side=str(resolved_market.get("trade_side") or ""),
                amount=amount,
                reason="live entry order submitted; awaiting account position confirmation",
                intent_id=int(signal.get("intent_id") or 0),
                intent_key=str(signal.get("intent_key") or ""),
            )
        try:
            response = self._submit_market_order(resolved_market, amount)
        except Exception as exc:
            self._resolve_pending_lifecycle_event(
                pending_event_id,
                status="failed",
                reason=f"CLOB order submission failed: {exc}",
            )
            return {"success": False, "error": f"CLOB order submission failed: {exc}", "amount": amount}

        order_id = self._extract_order_id(response)
        fill = self._poll_recent_fill(resolved_market["token_id"], submitted_at)
        tx_hash = fill.get("transaction_hash") or order_id

        self.daily_traded = round(self.daily_traded + amount, 2)
        self.trade_state["last_trade_at"] = datetime.now(timezone.utc).isoformat()
        share_size = self._executed_entry_share_size(response, fill, resolved_market)
        if trade_intent == "entry":
            try:
                confirmed_size = self._wait_account_live_position_size(
                    str(resolved_market.get("token_id") or ""),
                    "increased",
                    before_live_size,
                )
                confirmed_delta = max(0.0, confirmed_size - before_live_size)
            except Exception as exc:
                self._resolve_pending_lifecycle_event(
                    pending_event_id,
                    status="unconfirmed",
                    reason=f"account position confirmation failed: {exc}",
                    order_id=order_id,
                    tx_hash=tx_hash,
                )
                return {
                    "success": False,
                    "error": f"Entry order posted but account position confirmation failed: {exc}",
                    "amount": amount,
                    "execution_mode": "live-entry-unconfirmed",
                    "order_id": order_id,
                    "tx_hash": tx_hash,
                    "resolved_market": resolved_market,
                    "order_response": response,
                    "fill": fill,
                }
            if confirmed_delta <= 1e-6:
                self._resolve_pending_lifecycle_event(
                    pending_event_id,
                    status="unconfirmed",
                    reason="no live account position increase was confirmed",
                    order_id=order_id,
                    tx_hash=tx_hash,
                )
                return {
                    "success": False,
                    "error": "Entry order posted but no live account position increase was confirmed",
                    "amount": amount,
                    "execution_mode": "live-entry-unconfirmed",
                    "order_id": order_id,
                    "tx_hash": tx_hash,
                    "resolved_market": resolved_market,
                    "order_response": response,
                    "fill": fill,
                }
            share_size = round(confirmed_delta, 6)
            self._resolve_pending_lifecycle_event(
                pending_event_id,
                status="confirmed",
                reason="live account position increase confirmed",
                order_id=order_id,
                tx_hash=tx_hash,
                extra={"confirmed_share_size": round(share_size, 6)},
            )
        if resolved_market.get("trade_side") == "BUY" and safe_float(resolved_market.get("reference_price")) > 0:
            share_size = share_size or round(amount / safe_float(resolved_market.get("reference_price")), 6)
        result = {
            "success": True,
            "amount": amount,
            "share_size": share_size,
            "execution_mode": "live",
            "tx_hash": tx_hash,
            "order_id": order_id,
            "approval_hashes": approval_hashes,
            "resolved_market": resolved_market,
            "order_response": response,
            "fill": fill,
            "live_account_confirmation": {
                "before_size": round(before_live_size, 6),
                "after_size": round(before_live_size + share_size, 6),
                "confirmed_share_size": round(share_size, 6),
            }
            if trade_intent == "entry"
            else {},
            "rule_review": {
                "decision": signal.get("rule_review_decision"),
                "score": signal.get("rule_review_score"),
                "reason": signal.get("rule_review_reason"),
                "max_entry_price": signal.get("max_entry_price"),
                "stop_loss_price": signal.get("stop_loss_price"),
                "take_profit_price": signal.get("take_profit_price"),
            },
            "execution_exitability": signal.get("execution_exitability") or {},
            "execution_position_cap_usdc": safe_float(signal.get("execution_position_cap_usdc")),
        }
        self._record_trade(result)
        if trade_intent == "entry":
            self._record_open_position(signal, result)
        return result

    def execute_exit(
        self,
        position: Dict[str, Any],
        exit_reason: str,
        review: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        review_payload = review or {}
        paused, control_state = is_trading_paused(self.project_root, self.config.data_dir)
        if paused and not bool(review_payload.get("force_exit")):
            return {
                "success": False,
                "skipped": True,
                "error": f"trading paused: {control_state.get('reason') or 'operator pause'}",
                "position_id": position.get("position_id"),
                "control_state": control_state,
            }

        share_size = safe_float(position.get("share_size"))
        if share_size <= 0:
            return {
                "success": False,
                "error": "Position share size is missing; cannot execute exit",
                "position_id": position.get("position_id"),
            }
        partial_exit = bool(review_payload.get("partial_exit"))
        state_updates = review_payload.get("state_updates") if isinstance(review_payload.get("state_updates"), dict) else {}
        close_share_size = 0.0
        if partial_exit:
            close_share_size = safe_float(review_payload.get("close_share_size"))
            if close_share_size <= 0:
                current_price = safe_float(review_payload.get("current_price"))
                lock_ratio = safe_float(
                    state_updates.get("profit_protect_lock_ratio")
                    or review_payload.get("profit_protect_lock_ratio")
                    or 1.0
                )
                entry_amount = safe_float(position.get("entry_amount"))
                if current_price > 0 and entry_amount > 0 and lock_ratio > 0:
                    close_share_size = round((entry_amount * min(lock_ratio, 1.0)) / current_price, 6)
            if close_share_size <= 0:
                return {
                    "success": False,
                    "error": "Profit protection close size is zero; cannot execute partial exit",
                    "position_id": position.get("position_id"),
                }
            close_share_size = round(min(share_size, close_share_size), 6)
            if close_share_size >= share_size * 0.999:
                partial_exit = False
            else:
                share_size = close_share_size

        try:
            resolved_market = self._resolve_exit_market(position, allow_cache=self.config.dry_run)
        except Exception as exc:
            if self.config.dry_run:
                return {
                    "success": False,
                    "error": f"Exit market resolution failed: {exc}",
                    "position_id": position.get("position_id"),
                }
            try:
                resolved_market = self._position_exit_order_target(position, exc)
            except Exception as fallback_exc:
                return {
                    "success": False,
                    "error": f"Exit market resolution failed: {fallback_exc}",
                    "position_id": position.get("position_id"),
                }

        actual_share_size = 0.0
        if not self.config.dry_run:
            balance = self.check_wallet_balance()
            if safe_float(balance.get("matic")) < self.config.min_balance_matic:
                return {
                    "success": False,
                    "error": f"Insufficient MATIC for exit: {balance.get('matic', 0):.4f}",
                    "position_id": position.get("position_id"),
                    "resolved_market": resolved_market,
                }
            actual_share_size = self._actual_live_position_size(str(resolved_market.get("token_id") or position.get("token_id") or ""))
            if actual_share_size <= 0:
                return {
                    "success": False,
                    "error": "No live position balance available for exit",
                    "position_id": position.get("position_id"),
                    "resolved_market": resolved_market,
                }
            if actual_share_size < share_size:
                share_size = round(actual_share_size, 6)
                if partial_exit:
                    close_share_size = share_size

        approval_hashes: List[str] = []
        submitted_at = int(time.time())

        if self.config.dry_run:
            reference = f"dryexit-{resolved_market['token_id'][:10]}"
            result = {
                "success": True,
                "amount": share_size,
                "execution_mode": "dry-run-exit",
                "tx_hash": reference,
                "order_id": reference,
                "approval_hashes": approval_hashes,
                "resolved_market": resolved_market,
                "execution_price": resolved_market.get("reference_price"),
                "execution_price_source": resolved_market.get("price_source"),
                    "execution_price_quality": resolved_market.get("price_quality"),
                    "position_id": position.get("position_id"),
                    "exit_reason": exit_reason,
                    "review": review or {},
                    "partial_exit": partial_exit,
                    "close_share_size": close_share_size if partial_exit else share_size,
                    "state_updates": state_updates,
                }
            if self.persist_dry_run_state:
                self._record_trade(result)
                self._close_position_record(str(position.get("position_id")), result, exit_reason)
            return result

        pending_event_id = self._record_pending_lifecycle_event(
            state=EXIT_PENDING,
            position_id=str(position.get("position_id") or ""),
            token_id=str(resolved_market.get("token_id") or position.get("token_id") or ""),
            market_slug=str(resolved_market.get("market_slug") or position.get("market_slug") or ""),
            outcome=str(position.get("outcome") or resolved_market.get("trade_outcome") or ""),
            side=str(resolved_market.get("trade_side") or "SELL"),
            amount=share_size,
            reason=exit_reason,
        )
        self.update_open_position_state(
            str(position.get("position_id") or ""),
            {
                "position_lifecycle_state": EXIT_PENDING,
                "position_lifecycle_reason": exit_reason,
                "position_lifecycle_updated_at": lifecycle_utc_now_iso(),
            },
        )
        try:
            response = self._submit_market_order(resolved_market, share_size)
        except Exception as exc:
            self._resolve_pending_lifecycle_event(
                pending_event_id,
                status="failed",
                reason=f"Exit order submission failed: {exc}",
            )
            if self._is_no_orderbook_error(exc):
                archived = self._archive_no_orderbook_open_position(
                    position,
                    resolved_market,
                    exit_reason,
                    exc,
                    actual_share_size,
                )
                if archived:
                    return archived
                self._defer_no_orderbook_exit_retry(
                    position,
                    exc,
                    retry_after_minutes=safe_int(os.getenv("POLYMARKET_NO_ORDERBOOK_EXIT_RETRY_MINUTES"), 10),
                )
                return {
                    "success": False,
                    "skipped": True,
                    "error": f"Exit order unavailable: no CLOB orderbook; retry deferred: {exc}",
                    "position_id": position.get("position_id"),
                    "resolved_market": resolved_market,
                    "execution_mode": "live-exit-no-orderbook-deferred",
                }
            self.update_open_position_state(
                str(position.get("position_id") or ""),
                {
                    "position_lifecycle_state": ACTIVE_MANAGED,
                    "position_lifecycle_reason": f"exit submission failed; still managed: {exc}",
                    "position_lifecycle_updated_at": lifecycle_utc_now_iso(),
                },
            )
            return {
                "success": False,
                "error": f"Exit order submission failed: {exc}",
                "position_id": position.get("position_id"),
                "resolved_market": resolved_market,
            }

        order_id = self._extract_order_id(response)
        fill = self._poll_recent_fill(resolved_market["token_id"], submitted_at)
        tx_hash = fill.get("transaction_hash") or order_id
        try:
            remaining_live_size = self._wait_account_live_position_size(
                str(resolved_market.get("token_id") or position.get("token_id") or ""),
                "reduced",
                actual_share_size,
            )
        except Exception as exc:
            self._resolve_pending_lifecycle_event(
                pending_event_id,
                status="unconfirmed",
                reason=f"live account balance confirmation failed: {exc}",
                order_id=order_id,
                tx_hash=tx_hash,
            )
            return {
                "success": False,
                "error": f"Exit order posted but live account balance confirmation failed: {exc}",
                "position_id": position.get("position_id"),
                "resolved_market": resolved_market,
                "execution_mode": "live-exit-unconfirmed",
                "order_response": response,
                "fill": fill,
            }
        expected_remaining = max(0.0, actual_share_size - share_size)
        dust_share_size = max(0.0, safe_float(os.getenv("POLYMARKET_LIVE_DUST_SHARE_SIZE"), 0.01))
        if remaining_live_size > expected_remaining + max(1e-5, dust_share_size):
            self._resolve_pending_lifecycle_event(
                pending_event_id,
                status="failed",
                reason=(
                    "live account balance did not reduce enough "
                    f"({remaining_live_size:.6f} remains, expected <= {expected_remaining:.6f})"
                ),
                order_id=order_id,
                tx_hash=tx_hash,
                extra={
                    "remaining_size": round(remaining_live_size, 6),
                    "expected_remaining": round(expected_remaining, 6),
                    "dust_share_size": round(dust_share_size, 6),
                },
            )
            self.update_open_position_state(
                str(position.get("position_id") or ""),
                {
                    "position_lifecycle_state": ACTIVE_MANAGED,
                    "position_lifecycle_reason": "exit unfilled; live balance unchanged, still managed",
                    "position_lifecycle_updated_at": lifecycle_utc_now_iso(),
                },
            )
            return {
                "success": False,
                "error": (
                    "Exit order posted but live account balance did not reduce enough "
                    f"({remaining_live_size:.6f} remains, expected <= {expected_remaining:.6f})"
                ),
                "position_id": position.get("position_id"),
                "resolved_market": resolved_market,
                "execution_mode": "live-exit-unconfirmed",
                "order_response": response,
                "fill": fill,
                "live_account_confirmation": {
                    "before_size": round(actual_share_size, 6),
                    "remaining_size": round(remaining_live_size, 6),
                    "requested_close_size": round(share_size, 6),
                },
            }
        fill_price = self._fill_execution_price(fill)
        execution_price = fill_price
        execution_price_source = "live_fill" if fill_price is not None else resolved_market.get("price_source")
        execution_price_quality = "fill" if fill_price is not None else resolved_market.get("price_quality")
        if execution_price is None and "reference_price" in resolved_market:
            execution_price = resolved_market.get("reference_price")
        if fill_price is not None:
            resolved_market = dict(resolved_market)
            resolved_market["reference_price"] = fill_price
            resolved_market["price_source"] = "live_fill"
            resolved_market["price_quality"] = "fill"
            resolved_market["price_age_seconds"] = 0
            resolved_market["price_fallback"] = False
            resolved_market["price_error"] = ""
        result = {
            "success": True,
            "amount": share_size,
            "execution_mode": "live-exit",
            "tx_hash": tx_hash,
            "order_id": order_id,
            "approval_hashes": approval_hashes,
            "resolved_market": resolved_market,
            "execution_price": execution_price,
            "execution_price_source": execution_price_source,
            "execution_price_quality": execution_price_quality,
            "order_response": response,
            "fill": fill,
            "position_id": position.get("position_id"),
            "exit_reason": exit_reason,
            "review": review or {},
            "partial_exit": partial_exit,
            "close_share_size": close_share_size if partial_exit else share_size,
            "state_updates": state_updates,
            "live_account_confirmation": {
                "before_size": round(actual_share_size, 6),
                "remaining_size": round(remaining_live_size, 6),
                "requested_close_size": round(share_size, 6),
            },
        }
        self._resolve_pending_lifecycle_event(
            pending_event_id,
            status="confirmed",
            reason="live account position reduction confirmed",
            order_id=order_id,
            tx_hash=tx_hash,
            extra={"remaining_size": round(remaining_live_size, 6)},
        )
        self._record_trade(result)
        self._close_position_record(str(position.get("position_id")), result, exit_reason)
        return result
