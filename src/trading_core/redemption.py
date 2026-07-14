"""Fail-closed redemption of resolved external positions held by a deposit wallet."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from contextlib import contextmanager
import json
import math
import os
from pathlib import Path
import time
from typing import Any, Iterable, Mapping

import requests

from .accounting import AccountingLedger
from .contracts import ExecutionMode, PositionStatus, iso_utc, stable_id, stable_json, utc_now
from .database import TradingCoreDB
from .lifecycle import PositionLifecycleService
from .polymarket_api import PolymarketDataAPI


CHAIN_ID = 137
PUSD = "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB"
USDCE = "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174"
CTF = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"
CTF_COLLATERAL_ADAPTER = "0xAdA100Db00Ca00073811820692005400218FcE1f"
NEG_RISK_COLLATERAL_ADAPTER = "0xadA2005600Dec949baf300f4C6120000bDB6eAab"
COLLATERAL_ONRAMP = "0x93070a847efEf7F70739046A929D47a521F5B8ee"
ZERO_PARENT = b"\x00" * 32
CONFIRMATION = "REDEEM RESOLVED POSITIONS"
COLLATERAL_CONFIRMATION = "WRAP USDC.E TO PUSD"
COLLATERAL_OPERATION = "WRAP_USDCE_TO_PUSD"

ERC20_ABI = [{
    "inputs": [{"name": "account", "type": "address"}],
    "name": "balanceOf", "outputs": [{"name": "", "type": "uint256"}],
    "stateMutability": "view", "type": "function",
}]
CTF_ABI = [
    {
        "inputs": [{"name": "account", "type": "address"}, {"name": "id", "type": "uint256"}],
        "name": "balanceOf", "outputs": [{"name": "", "type": "uint256"}],
        "stateMutability": "view", "type": "function",
    },
    {
        "inputs": [
            {"name": "collateralToken", "type": "address"},
            {"name": "parentCollectionId", "type": "bytes32"},
            {"name": "conditionId", "type": "bytes32"},
            {"name": "indexSets", "type": "uint256[]"},
        ],
        "name": "redeemPositions", "outputs": [], "stateMutability": "nonpayable", "type": "function",
    },
    {
        "inputs": [
            {"name": "parentCollectionId", "type": "bytes32"},
            {"name": "conditionId", "type": "bytes32"},
            {"name": "indexSet", "type": "uint256"},
        ],
        "name": "getCollectionId", "outputs": [{"name": "", "type": "bytes32"}],
        "stateMutability": "view", "type": "function",
    },
    {
        "inputs": [{"name": "collateralToken", "type": "address"}, {"name": "collectionId", "type": "bytes32"}],
        "name": "getPositionId", "outputs": [{"name": "", "type": "uint256"}],
        "stateMutability": "pure", "type": "function",
    },
]
COLLATERAL_ADAPTER_ABI = [CTF_ABI[1]]
ONRAMP_ABI = [{
    "inputs": [
        {"name": "_asset", "type": "address"},
        {"name": "_to", "type": "address"},
        {"name": "_amount", "type": "uint256"},
    ],
    "name": "wrap", "outputs": [], "stateMutability": "nonpayable", "type": "function",
}]


class RedemptionError(RuntimeError):
    pass


class RedemptionPending(RedemptionError):
    pass


@contextmanager
def _exclusive_execution_lock(path: Path):
    """Prevent overlapping balance-delta accounting across operator processes."""

    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+b") as handle:
        if handle.tell() == 0:
            handle.write(b"\0")
            handle.flush()
        handle.seek(0)
        try:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise RedemptionError("another account redemption process is active") from exc
        try:
            yield
        finally:
            handle.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


@dataclass(frozen=True, slots=True)
class RedemptionItem:
    root_position_id: str
    condition_id: str
    token_id: str
    title: str
    outcome: str
    negative_risk: bool
    outcome_index: int
    token_units: int
    expected_proceeds_usdc: float
    cost_basis_usdc: float


@dataclass(frozen=True, slots=True)
class RedemptionPlan:
    condition_id: str
    target: str
    calldata: str
    expected_proceeds_usdc: float
    items: tuple[RedemptionItem, ...]


def _bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if str(value).strip().lower() in {"true", "1", "yes"}:
        return True
    if str(value).strip().lower() in {"false", "0", "no"}:
        return False
    raise RedemptionError(f"unsupported boolean value: {value!r}")


def _address_from_env(name: str) -> str:
    from web3 import Web3

    value = os.getenv(name, "").strip()
    if not value:
        raise RedemptionError(f"{name} is required")
    try:
        return Web3.to_checksum_address(value)
    except ValueError as exc:
        raise RedemptionError(f"{name} is not a valid address") from exc


def _select_polygon_rpc(session: requests.Session, candidates: Iterable[str]) -> str:
    """Choose a configured Polygon endpoint by a bounded, read-only chain probe."""

    unique: list[str] = []
    seen: set[str] = set()
    for raw in candidates:
        url = str(raw or "").strip()
        if not url or url in seen:
            continue
        seen.add(url)
        unique.append(url)
    for round_index in range(3):
        for url in unique:
            try:
                response = session.post(
                    url,
                    json={"jsonrpc": "2.0", "id": 1, "method": "eth_chainId", "params": []},
                    timeout=15,
                )
                response.raise_for_status()
                if int(str(response.json().get("result") or "0"), 16) == CHAIN_ID:
                    return url
            except (requests.RequestException, ValueError, TypeError):
                continue
        if round_index < 2:
            time.sleep(round_index + 1)
    raise RedemptionError("no configured Polygon RPC passed the chain-id health probe")


class DepositWalletGateway:
    """Official relayer-key authenticated deposit-wallet calls."""

    def __init__(self, *, session: requests.Session | None = None):
        from eth_account import Account
        from web3 import Web3
        from web3.providers.rpc.utils import ExceptionRetryConfiguration

        Account.enable_unaudited_hdwallet_features()
        mnemonic = os.getenv("POLYMARKET_WALLET_MNEMONIC", "").strip()
        self.owner = _address_from_env("POLYMARKET_WALLET_ADDRESS")
        self.wallet = _address_from_env("POLYMARKET_FUNDER_ADDRESS")
        self.relayer_url = os.getenv("POLYMARKET_RELAYER_URL", "https://relayer-v2.polymarket.com").rstrip("/")
        self.relayer_api_key = os.getenv("POLYMARKET_RELAYER_API_KEY", "").strip()
        self.relayer_key_address = _address_from_env("POLYMARKET_RELAYER_API_KEY_ADDRESS")
        if not mnemonic or not self.relayer_api_key:
            raise RedemptionError("deposit-wallet redemption credentials are incomplete")
        self.account = Account.from_mnemonic(mnemonic)
        if self.account.address.lower() != self.owner.lower():
            raise RedemptionError("mnemonic owner does not match POLYMARKET_WALLET_ADDRESS")
        if self.relayer_key_address.lower() != self.owner.lower():
            raise RedemptionError("relayer API key owner does not match wallet owner")
        self.session = session or requests.Session()
        rpc_url = _select_polygon_rpc(self.session, (
            os.getenv("POLYGON_RPC_URL", ""),
            os.getenv("POLYMARKET_ONCHAIN_RPC_URL", ""),
            "https://polygon-bor-rpc.publicnode.com",
        ))
        self.w3 = Web3(Web3.HTTPProvider(
            rpc_url,
            request_kwargs={"timeout": 20},
            session=self.session,
            exception_retry_configuration=ExceptionRetryConfiguration(
                errors=(requests.RequestException,),
                retries=4, backoff_factor=0.5,
            ),
        ))
        self.pusd = self.w3.eth.contract(address=PUSD, abi=ERC20_ABI)
        self.usdce = self.w3.eth.contract(address=USDCE, abi=ERC20_ABI)
        self.ctf = self.w3.eth.contract(address=CTF, abi=CTF_ABI)
        self.ctf_adapter = self.w3.eth.contract(
            address=Web3.to_checksum_address(CTF_COLLATERAL_ADAPTER),
            abi=COLLATERAL_ADAPTER_ABI,
        )
        self.neg_risk_adapter = self.w3.eth.contract(
            address=Web3.to_checksum_address(NEG_RISK_COLLATERAL_ADAPTER),
            abi=COLLATERAL_ADAPTER_ABI,
        )
        self.onramp = self.w3.eth.contract(
            address=Web3.to_checksum_address(COLLATERAL_ONRAMP), abi=ONRAMP_ABI,
        )
        self._verify_wallet_identity(rpc_url)

    @property
    def auth_headers(self) -> dict[str, str]:
        return {
            "RELAYER_API_KEY": self.relayer_api_key,
            "RELAYER_API_KEY_ADDRESS": self.relayer_key_address,
        }

    def _verify_wallet_identity(self, rpc_url: str) -> None:
        try:
            from py_builder_relayer_client.client import RelayClient
        except ImportError as exc:
            raise RedemptionError("py-builder-relayer-client 0.0.2 is required") from exc
        client = RelayClient(
            self.relayer_url, CHAIN_ID, "0x" + self.account.key.hex(), None, rpc_url=rpc_url,
        )
        derived = ""
        for attempt in range(3):
            try:
                derived = client.get_expected_deposit_wallet()
                break
            except requests.RequestException:
                if attempt == 2:
                    raise
                time.sleep(attempt + 1)
        if derived.lower() != self.wallet.lower():
            raise RedemptionError("configured funder is not the owner's deposit wallet")
        if not self.w3.eth.get_code(self.wallet):
            raise RedemptionError("deposit wallet is not deployed")
        response = self.session.get(
            f"{self.relayer_url}/relayer/api/keys", headers=self.auth_headers, timeout=20,
        )
        response.raise_for_status()
        keys = response.json()
        if not any(
            str(row.get("apiKey") or "") == self.relayer_api_key
            and str(row.get("address") or "").lower() == self.owner.lower()
            for row in keys if isinstance(row, dict)
        ):
            raise RedemptionError("relayer API key is not registered to the wallet owner")

    def collateral_balances(self) -> tuple[float, float]:
        return (
            self.pusd.functions.balanceOf(self.wallet).call() / 1e6,
            self.usdce.functions.balanceOf(self.wallet).call() / 1e6,
        )

    def token_balance(self, token_id: str) -> int:
        return int(self.ctf.functions.balanceOf(self.wallet, int(token_id)).call())

    def usdce_balance_units(self) -> int:
        return int(self.usdce.functions.balanceOf(self.wallet).call())

    def build_wrap_call(self, amount_units: int) -> tuple[str, str]:
        if amount_units <= 0:
            raise RedemptionError("USDC.e wrap amount must be positive")
        fn = self.onramp.functions.wrap(USDCE, self.wallet, amount_units)
        fn.call({"from": self.wallet})
        return COLLATERAL_ONRAMP, fn._encode_transaction_data()

    def _standard_collateral(self, condition_id: str, token_ids: Iterable[str]) -> str:
        expected = {int(token_id) for token_id in token_ids}
        condition = bytes.fromhex(condition_id[2:])
        for collateral in (PUSD, USDCE):
            for index_set in (1, 2):
                collection = self.ctf.functions.getCollectionId(ZERO_PARENT, condition, index_set).call()
                position_id = int(self.ctf.functions.getPositionId(collateral, collection).call())
                if position_id in expected:
                    return collateral
        raise RedemptionError(f"could not identify collateral for {condition_id}")

    def build_call(self, condition_id: str, items: Iterable[RedemptionItem]) -> tuple[str, str]:
        item_list = tuple(items)
        if not item_list:
            raise RedemptionError("empty redemption condition")
        negative = {item.negative_risk for item in item_list}
        if len(negative) != 1:
            raise RedemptionError("one condition mixes standard and negative-risk positions")
        condition = bytes.fromhex(condition_id[2:])
        if negative == {True}:
            if any(item.outcome_index not in {0, 1} for item in item_list):
                raise RedemptionError("negative-risk outcome index must be 0 or 1")
            target = NEG_RISK_COLLATERAL_ADAPTER
            contract = self.neg_risk_adapter
        else:
            collateral = self._standard_collateral(
                condition_id, (item.token_id for item in item_list)
            )
            if collateral.lower() != USDCE.lower():
                raise RedemptionError("standard legacy position is not backed by USDC.e")
            target = CTF_COLLATERAL_ADAPTER
            contract = self.ctf_adapter
        # The V2 collateral adapters retain the CTF-compatible signature,
        # pull the legacy outcome tokens, redeem USDC.e, and atomically return
        # wrapped pUSD to the deposit wallet.
        fn = contract.functions.redeemPositions(PUSD, ZERO_PARENT, condition, [1, 2])
        fn.call({"from": self.wallet})
        return target, fn._encode_transaction_data()

    def prepare_calls(
        self,
        calls: Iterable[tuple[str, str]],
        *,
        deadline_seconds: int = 600,
    ) -> dict[str, Any]:
        try:
            from py_builder_relayer_client.builder.deposit_wallet import build_deposit_wallet_batch_request
            from py_builder_relayer_client.config import get_contract_config
            from py_builder_relayer_client.models import DepositWalletCall, DepositWalletTransactionArgs
            from py_builder_relayer_client.signer import Signer
        except ImportError as exc:
            raise RedemptionError("py-builder-relayer-client 0.0.2 is required") from exc
        nonce_response = self.session.get(
            f"{self.relayer_url}/nonce", params={"address": self.owner, "type": "WALLET"}, timeout=20,
        )
        nonce_response.raise_for_status()
        nonce = str(nonce_response.json().get("nonce"))
        if nonce in {"", "None"}:
            raise RedemptionError("relayer did not return a WALLET nonce")
        deadline = str(int(time.time()) + deadline_seconds)
        call_list = tuple(calls)
        if not call_list:
            raise RedemptionError("deposit-wallet request has no calls")
        args = DepositWalletTransactionArgs(
            from_address=self.owner,
            chain_id=CHAIN_ID,
            wallet_address=self.wallet,
            nonce=nonce,
            deadline=deadline,
            calls=[
                DepositWalletCall(target=target, value="0", data=calldata)
                for target, calldata in call_list
            ],
        )
        request = build_deposit_wallet_batch_request(
            signer=Signer("0x" + self.account.key.hex(), CHAIN_ID),
            args=args,
            config=get_contract_config(CHAIN_ID),
        ).to_dict()
        return request

    def prepare_request(self, plan: RedemptionPlan, *, deadline_seconds: int = 600) -> dict[str, Any]:
        return self.prepare_calls(
            ((plan.target, plan.calldata),), deadline_seconds=deadline_seconds,
        )

    def submit(self, request: Mapping[str, Any]) -> str:
        response = self.session.post(
            f"{self.relayer_url}/submit",
            headers={**self.auth_headers, "Content-Type": "application/json"},
            json=dict(request),
            timeout=30,
        )
        response.raise_for_status()
        transaction_id = str(response.json().get("transactionID") or "")
        if not transaction_id:
            raise RedemptionError("relayer accepted no transaction id")
        return transaction_id

    def wait_confirmed(self, transaction_id: str, *, timeout_seconds: int = 240) -> str:
        deadline = time.monotonic() + timeout_seconds
        last_state = ""
        while time.monotonic() < deadline:
            try:
                response = self.session.get(
                    f"{self.relayer_url}/transaction", params={"id": transaction_id}, timeout=20,
                )
                response.raise_for_status()
                rows = response.json()
            except (requests.RequestException, ValueError):
                time.sleep(2)
                continue
            row = rows[0] if isinstance(rows, list) and rows else {}
            last_state = str(row.get("state") or "")
            if last_state == "STATE_CONFIRMED":
                transaction_hash = str(row.get("transactionHash") or "")
                if not transaction_hash:
                    raise RedemptionError("confirmed relayer transaction has no transaction hash")
                try:
                    receipt = self.w3.eth.get_transaction_receipt(transaction_hash)
                except Exception as exc:
                    raise RedemptionPending("confirmed relayer transaction receipt is not available") from exc
                if int(receipt["status"]) != 1:
                    raise RedemptionError("confirmed redemption receipt failed")
                return transaction_hash
            if last_state in {"STATE_FAILED", "STATE_INVALID"}:
                raise RedemptionError(f"relayer transaction ended as {last_state}")
            time.sleep(2)
        raise RedemptionPending(f"relayer transaction remains {last_state or 'unknown'}")


class CollateralNormalizationService:
    """Durably wrap legacy USDC.e into the pUSD cash asset used by CLOB V2."""

    def __init__(self, db: TradingCoreDB, *, gateway: DepositWalletGateway | None = None):
        self.db = db
        self.db.migrate()
        self.gateway = gateway or DepositWalletGateway()

    def report(self) -> dict[str, Any]:
        pusd, usdce = self.gateway.collateral_balances()
        units = self.gateway.usdce_balance_units()
        return {
            "operation": COLLATERAL_OPERATION,
            "pusd_usdc": round(pusd, 6),
            "usdce_usdc": round(usdce, 6),
            "wrap_units": units,
            "normalization_required": units > 0,
        }

    def execute(self, *, confirmation: str) -> dict[str, Any]:
        if os.getenv("POLYMARKET_COLLATERAL_NORMALIZATION_ENABLED", "0").strip().lower() not in {
            "1", "true", "yes",
        }:
            raise RedemptionError("POLYMARKET_COLLATERAL_NORMALIZATION_ENABLED is not enabled")
        if confirmation != COLLATERAL_CONFIRMATION:
            raise RedemptionError(f"--confirm must equal {COLLATERAL_CONFIRMATION!r}")
        lock_path = Path(str(self.db.path) + ".redemption.lock")
        with _exclusive_execution_lock(lock_path):
            return self._execute_locked()

    def _execute_locked(self) -> dict[str, Any]:
        attempt = self._attempt()
        if attempt is not None and str(attempt["status"]) == "RECONCILED":
            if self.gateway.usdce_balance_units() > 0:
                raise RedemptionError("new USDC.e exists after the recorded normalization")
            return self._result(attempt, idempotent=True)
        if attempt is None:
            pusd_before, usdce_before = self.gateway.collateral_balances()
            amount_units = self.gateway.usdce_balance_units()
            if amount_units <= 0:
                return {
                    "operation": COLLATERAL_OPERATION,
                    "status": "NOT_REQUIRED",
                    "pusd_usdc": round(pusd_before, 6),
                    "usdce_usdc": round(usdce_before, 6),
                }
            target, calldata = self.gateway.build_wrap_call(amount_units)
            request = self.gateway.prepare_calls(((target, calldata),))
            attempt_id = stable_id("account_maintenance_attempt", {
                "operation": COLLATERAL_OPERATION,
                "amount_units": amount_units,
                "wallet": self.gateway.wallet,
            })
            now = utc_now()
            with self.db.transaction() as conn:
                conn.execute(
                    """INSERT INTO account_maintenance_attempt(
                           attempt_id,operation,owner_address,wallet_address,status,
                           request_json,amount_units,pusd_before_usdc,usdce_before_usdc,
                           created_at,updated_at
                       ) VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        attempt_id, COLLATERAL_OPERATION, self.gateway.owner, self.gateway.wallet,
                        "PREPARED", stable_json(request), amount_units, pusd_before, usdce_before,
                        iso_utc(now), iso_utc(now),
                    ),
                )
                self._event(conn, attempt_id, "", "PREPARED", now, {})
            attempt = self._attempt()
        attempt_id = str(attempt["attempt_id"])
        status = str(attempt["status"])
        if status == "FAILED":
            raise RedemptionError("collateral normalization failed and requires operator review")
        if status == "PREPARED":
            current_units = self.gateway.usdce_balance_units()
            if current_units != int(attempt["amount_units"]):
                raise RedemptionError("USDC.e balance changed before normalization submission")
            request = json.loads(str(attempt["request_json"]))
            deadline = int(request.get("depositWalletParams", {}).get("deadline") or 0)
            if deadline <= int(time.time()) + 30:
                target, calldata = self.gateway.build_wrap_call(current_units)
                request = self.gateway.prepare_calls(((target, calldata),))
                self._transition(
                    attempt_id, "PREPARED", {"request_refreshed": True},
                    request_json=stable_json(request), error="",
                )
            self._transition(attempt_id, "SUBMITTING", {})
            try:
                transaction_id = self.gateway.submit(request)
            except Exception as exc:
                self._transition(
                    attempt_id, "SUBMISSION_UNKNOWN", {"error": str(exc)},
                    error=str(exc)[:2000],
                )
                raise
            self._transition(
                attempt_id, "SUBMITTED", {"relayer_transaction_id": transaction_id},
                relayer_transaction_id=transaction_id, submitted_at=utc_now(), error="",
            )
            status = "SUBMITTED"
            attempt = self._attempt()
        if status in {"SUBMITTING", "SUBMISSION_UNKNOWN"}:
            raise RedemptionError("collateral normalization has ambiguous submission state")
        if status == "SUBMITTED":
            try:
                transaction_hash = self.gateway.wait_confirmed(str(attempt["relayer_transaction_id"]))
            except RedemptionPending:
                raise
            except Exception as exc:
                self._transition(attempt_id, "FAILED", {"error": str(exc)}, error=str(exc)[:2000])
                raise
            self._transition(
                attempt_id, "CONFIRMED", {"transaction_hash": transaction_hash},
                transaction_hash=transaction_hash, confirmed_at=utc_now(), error="",
            )
            attempt = self._attempt()
        if str(attempt["status"]) != "CONFIRMED":
            raise RedemptionError(f"unexpected collateral normalization status: {attempt['status']}")
        pusd_after, usdce_after = self.gateway.collateral_balances()
        amount = int(attempt["amount_units"]) / 1e6
        if usdce_after > 0.000001:
            raise RedemptionPending("confirmed wrap still has a USDC.e balance")
        if abs((pusd_after - float(attempt["pusd_before_usdc"])) - amount) > 0.02:
            raise RedemptionError("pUSD increase does not match wrapped USDC.e")
        if abs(
            (pusd_after + usdce_after)
            - (float(attempt["pusd_before_usdc"]) + float(attempt["usdce_before_usdc"]))
        ) > 0.02:
            raise RedemptionError("collateral normalization changed total stablecoin value")
        self._transition(
            attempt_id, "RECONCILED", {"pusd_after_usdc": pusd_after, "usdce_after_usdc": usdce_after},
            pusd_after_usdc=pusd_after, usdce_after_usdc=usdce_after,
            reconciled_at=utc_now(), error="",
        )
        return self._result(self._attempt())

    def _attempt(self):
        conn = self.db.connect_read_only()
        try:
            return conn.execute(
                "SELECT * FROM account_maintenance_attempt WHERE operation=?",
                (COLLATERAL_OPERATION,),
            ).fetchone()
        finally:
            conn.close()

    def _transition(self, attempt_id: str, target: str, details: Mapping[str, Any], **updates) -> None:
        now = utc_now()
        with self.db.transaction() as conn:
            row = conn.execute(
                "SELECT status FROM account_maintenance_attempt WHERE attempt_id=?", (attempt_id,),
            ).fetchone()
            if row is None:
                raise RedemptionError(f"unknown account maintenance attempt {attempt_id}")
            source = str(row["status"])
            assignments = ["status=?", "updated_at=?"]
            values: list[Any] = [target, iso_utc(now)]
            for key, value in updates.items():
                assignments.append(f"{key}=?")
                values.append(iso_utc(value) if hasattr(value, "tzinfo") else value)
            values.append(attempt_id)
            conn.execute(
                f"UPDATE account_maintenance_attempt SET {','.join(assignments)} WHERE attempt_id=?",
                values,
            )
            self._event(conn, attempt_id, source, target, now, details)

    @staticmethod
    def _event(conn, attempt_id: str, source: str, target: str, occurred_at, details) -> None:
        event_id = stable_id("account_maintenance_event", {
            "attempt_id": attempt_id,
            "from": source,
            "to": target,
            "occurred_at": iso_utc(occurred_at),
            "details": dict(details),
        })
        conn.execute(
            """INSERT OR IGNORE INTO account_maintenance_event(
                   event_id,attempt_id,from_status,to_status,occurred_at,details_json
               ) VALUES(?,?,?,?,?,?)""",
            (
                event_id, attempt_id, source, target, iso_utc(occurred_at),
                stable_json(dict(details)),
            ),
        )

    @staticmethod
    def _result(attempt, *, idempotent: bool = False) -> dict[str, Any]:
        return {
            "operation": str(attempt["operation"]),
            "status": str(attempt["status"]),
            "transaction_hash": str(attempt["transaction_hash"]),
            "amount_usdc": round(int(attempt["amount_units"]) / 1e6, 6),
            "pusd_after_usdc": attempt["pusd_after_usdc"],
            "usdce_after_usdc": attempt["usdce_after_usdc"],
            "idempotent": idempotent,
        }


class ExternalRedemptionService:
    def __init__(
        self,
        db: TradingCoreDB,
        *,
        gateway: DepositWalletGateway | None = None,
        api: PolymarketDataAPI | None = None,
    ):
        self.db = db
        self.db.migrate()
        self.gateway = gateway or DepositWalletGateway()
        self.api = api or PolymarketDataAPI()
        self.lifecycle = PositionLifecycleService(db)
        self.ledger = AccountingLedger(db, migrate=False)

    def plans(self) -> list[RedemptionPlan]:
        coverage = self.api.positions(self.gateway.wallet)
        if not coverage.terminal_empty_page:
            raise RedemptionError("official positions pagination is incomplete")
        official = []
        for raw in coverage.rows:
            row = dict(raw)
            if _bool(row.get("redeemable")) and float(row.get("size") or 0) > 1e-9:
                official.append(row)
        conn = self.db.connect_read_only()
        try:
            roots = conn.execute(
                """SELECT * FROM root_position
                    WHERE strategy_version='external_unlinked'"""
            ).fetchall()
            attempts = conn.execute("SELECT * FROM external_redemption_attempt").fetchall()
        finally:
            conn.close()
        by_token = {str(row["token_id"]): row for row in roots}
        by_condition = {str(row["condition_id"]): row for row in attempts}
        grouped: dict[str, list[RedemptionItem]] = {}
        for row in official:
            token_id = str(row.get("asset") or "")
            root = by_token.get(token_id)
            if root is None:
                raise RedemptionError(f"official redeemable token lacks a quarantined root position: {token_id}")
            condition_id = str(row.get("conditionId") or "").lower()
            if len(condition_id) != 66 or not condition_id.startswith("0x"):
                raise RedemptionError(f"invalid condition id for token {token_id}")
            attempt = by_condition.get(condition_id)
            if attempt is not None:
                status = str(attempt["status"])
                if status == "RECONCILED":
                    continue
                if status == "FAILED":
                    raise RedemptionError(
                        f"redemption {condition_id} failed and requires explicit operator review"
                    )
                # The durable attempt below is authoritative after preparation;
                # never rebuild a differently signed transaction from mutable API rows.
                continue
            if str(root["status"]) not in {"REDEEMABLE", "REDEEMING"}:
                raise RedemptionError(
                    f"official redeemable token has incompatible root status {root['status']}: {token_id}"
                )
            units = self.gateway.token_balance(token_id)
            if units <= 0:
                raise RedemptionError(f"official redeemable token has no onchain wallet balance: {token_id}")
            expected = float(row.get("currentValue") or 0)
            if not math.isfinite(expected) or expected < 0:
                raise RedemptionError("invalid official redemption value")
            item = RedemptionItem(
                root_position_id=str(root["root_position_id"]),
                condition_id=condition_id,
                token_id=token_id,
                title=str(row.get("title") or row.get("slug") or ""),
                outcome=str(row.get("outcome") or ""),
                negative_risk=_bool(row.get("negativeRisk")),
                outcome_index=int(row.get("outcomeIndex") or 0),
                token_units=units,
                expected_proceeds_usdc=expected,
                cost_basis_usdc=float(root["cost_basis_usdc"]),
            )
            grouped.setdefault(condition_id, []).append(item)
        plans = []
        for condition_id, items in grouped.items():
            target, calldata = self.gateway.build_call(condition_id, items)
            plans.append(RedemptionPlan(
                condition_id=condition_id,
                target=target,
                calldata=calldata,
                expected_proceeds_usdc=sum(item.expected_proceeds_usdc for item in items),
                items=tuple(items),
            ))
        for attempt in attempts:
            status = str(attempt["status"])
            if status == "RECONCILED":
                continue
            if status == "FAILED":
                # A failed relayer state must be reviewed and deliberately reset;
                # silently signing a fresh request could double-submit real money.
                raise RedemptionError(
                    f"redemption {attempt['condition_id']} failed and requires explicit operator review"
                )
            payload = json.loads(str(attempt["plan_json"]))
            items = tuple(RedemptionItem(**item) for item in json.loads(str(attempt["items_json"])))
            plans.append(RedemptionPlan(
                condition_id=str(attempt["condition_id"]),
                target=str(payload["target"]),
                calldata=str(payload["calldata"]),
                expected_proceeds_usdc=float(attempt["expected_proceeds_usdc"]),
                items=items,
            ))
        return sorted(plans, key=lambda plan: (-plan.expected_proceeds_usdc, plan.condition_id))

    def report(self) -> dict[str, Any]:
        plans = self.plans()
        return {
            "condition_count": len(plans),
            "position_count": sum(len(plan.items) for plan in plans),
            "expected_proceeds_usdc": round(sum(plan.expected_proceeds_usdc for plan in plans), 6),
            "positive_condition_count": sum(plan.expected_proceeds_usdc > 0 for plan in plans),
            "zero_value_condition_count": sum(plan.expected_proceeds_usdc == 0 for plan in plans),
            "conditions": [
                {
                    "condition_id": plan.condition_id,
                    "expected_proceeds_usdc": plan.expected_proceeds_usdc,
                    "positions": [
                        {key: value for key, value in asdict(item).items() if key not in {"token_units"}}
                        for item in plan.items
                    ],
                }
                for plan in plans
            ],
        }

    def execute(self, *, max_conditions: int, confirmation: str) -> dict[str, Any]:
        if os.getenv("POLYMARKET_REDEMPTION_ENABLED", "0").strip().lower() not in {"1", "true", "yes"}:
            raise RedemptionError("POLYMARKET_REDEMPTION_ENABLED is not enabled")
        if confirmation != CONFIRMATION:
            raise RedemptionError(f"--confirm must equal {CONFIRMATION!r}")
        if max_conditions <= 0:
            raise RedemptionError("max_conditions must be positive")
        lock_path = Path(str(self.db.path) + ".redemption.lock")
        with _exclusive_execution_lock(lock_path):
            results = []
            for plan in self.plans()[:max_conditions]:
                results.append(self._execute_plan(plan))
        return {"processed": len(results), "results": results}

    def _execute_plan(self, plan: RedemptionPlan) -> dict[str, Any]:
        existing = self._attempt_for(plan.condition_id)
        if existing is not None and str(existing["status"]) == "RECONCILED":
            return {"condition_id": plan.condition_id, "status": "RECONCILED", "idempotent": True}
        if existing is None:
            before_pusd, before_usdce = self.gateway.collateral_balances()
            request = self.gateway.prepare_request(plan)
            attempt_id = stable_id("external_redemption_attempt", {
                "condition_id": plan.condition_id,
                "items": [asdict(item) for item in plan.items],
            })
            now = utc_now()
            with self.db.transaction() as conn:
                conn.execute(
                    """INSERT INTO external_redemption_attempt(
                           attempt_id,condition_id,owner_address,wallet_address,status,
                           root_position_ids_json,items_json,plan_json,request_json,
                           expected_proceeds_usdc,pusd_before_usdc,usdce_before_usdc,
                           created_at,updated_at
                       ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        attempt_id, plan.condition_id, self.gateway.owner, self.gateway.wallet,
                        "PREPARED", stable_json([item.root_position_id for item in plan.items]),
                        stable_json([asdict(item) for item in plan.items]),
                        stable_json({"target": plan.target, "calldata": plan.calldata}),
                        stable_json(request),
                        plan.expected_proceeds_usdc, before_pusd, before_usdce,
                        iso_utc(now), iso_utc(now),
                    ),
                )
                self._event(conn, attempt_id, "", "PREPARED", now, {})
            existing = self._attempt_for(plan.condition_id)
        attempt_id = str(existing["attempt_id"])
        status = str(existing["status"])
        for item in plan.items:
            position = self.lifecycle.get(item.root_position_id)
            if position.status is PositionStatus.REDEEMABLE:
                self.lifecycle.begin_redeem(item.root_position_id, attempt_id)
            elif position.status not in {PositionStatus.REDEEMING, PositionStatus.SETTLED}:
                raise RedemptionError(f"position {item.root_position_id} is {position.status.value}")
        if status == "PREPARED":
            request = json.loads(str(existing["request_json"]))
            deadline = int(request.get("depositWalletParams", {}).get("deadline") or 0)
            if deadline <= int(time.time()) + 30:
                request = self.gateway.prepare_request(plan)
                self._transition_attempt(
                    attempt_id, "PREPARED", {"request_refreshed": True},
                    request_json=stable_json(request), error="",
                )
            current_balances = {item.token_id: self.gateway.token_balance(item.token_id) for item in plan.items}
            if any(current_balances[item.token_id] != item.token_units for item in plan.items):
                raise RedemptionError(
                    f"prepared redemption token balances changed before submission: {current_balances}"
                )
            self._transition_attempt(attempt_id, "SUBMITTING", {})
            try:
                transaction_id = self.gateway.submit(request)
            except Exception as exc:
                self._transition_attempt(
                    attempt_id, "SUBMISSION_UNKNOWN", {"error": str(exc)}, error=str(exc)[:2000],
                )
                raise
            self._transition_attempt(
                attempt_id, "SUBMITTED", {"relayer_transaction_id": transaction_id},
                relayer_transaction_id=transaction_id, submitted_at=utc_now(), error="",
            )
            status = "SUBMITTED"
            existing = self._attempt_for(plan.condition_id)
        if status in {"SUBMITTING", "SUBMISSION_UNKNOWN"}:
            raise RedemptionError(
                f"redemption {plan.condition_id} has ambiguous submission state; refusing automatic retry"
            )
        if status == "SUBMITTED":
            transaction_id = str(existing["relayer_transaction_id"])
            try:
                transaction_hash = self.gateway.wait_confirmed(transaction_id)
            except RedemptionPending:
                raise
            except Exception as exc:
                self._fail_attempt(attempt_id, plan.items, str(exc))
                raise
            self._transition_attempt(
                attempt_id, "CONFIRMED", {"transaction_hash": transaction_hash},
                transaction_hash=transaction_hash, confirmed_at=utc_now(), error="",
            )
            existing = self._attempt_for(plan.condition_id)
        if str(existing["status"]) == "CONFIRMED":
            return self._reconcile_attempt(existing, plan)
        raise RedemptionError(f"unexpected attempt status: {existing['status']}")

    def _reconcile_attempt(self, attempt, plan: RedemptionPlan) -> dict[str, Any]:
        remaining = {item.token_id: self.gateway.token_balance(item.token_id) for item in plan.items}
        if any(units > 0 for units in remaining.values()):
            raise RedemptionPending(f"confirmed redemption still has token balances: {remaining}")
        after_pusd, after_usdce = self.gateway.collateral_balances()
        actual = (after_pusd + after_usdce) - (
            float(attempt["pusd_before_usdc"]) + float(attempt["usdce_before_usdc"])
        )
        if -0.000001 < actual < 0:
            actual = 0.0
        expected = float(attempt["expected_proceeds_usdc"])
        if abs(actual - expected) > 0.02:
            raise RedemptionError(
                f"redemption proceeds {actual:.6f} differ from official value {expected:.6f}"
            )
        weights = [item.expected_proceeds_usdc for item in plan.items]
        if actual > 0 and sum(weights) <= 0:
            # The Data API rounds tiny resolved payouts to zero.  The adapter's
            # confirmed balance delta is authoritative, but only accept this
            # fallback inside the strict 2-cent reconciliation tolerance above.
            # Token units provide a deterministic neutral allocation when a
            # condition contains more than one such residual position.
            weights = [float(item.token_units) for item in plan.items]
        occurred_at = utc_now()
        allocated = 0.0
        for index, item in enumerate(plan.items):
            if index == len(plan.items) - 1:
                proceeds = actual - allocated
            elif sum(weights) > 0:
                proceeds = actual * item.expected_proceeds_usdc / sum(weights)
                allocated += proceeds
            else:
                proceeds = 0.0
            external_ref = f"deposit_wallet_redeem:{attempt['transaction_hash']}:{item.token_id}"
            self.ledger.post_redemption(
                external_ref=external_ref,
                token_id=item.token_id,
                proceeds_usdc=round(proceeds, 6),
                cost_basis_released_usdc=item.cost_basis_usdc,
                occurred_at=occurred_at,
                mode=ExecutionMode.LIVE,
                root_position_id=item.root_position_id,
                position_cost_asset=item.token_id,
                metadata={"condition_id": plan.condition_id, "attempt_id": attempt["attempt_id"]},
            )
            position = self.lifecycle.get(item.root_position_id)
            if position.status is PositionStatus.REDEEMING:
                self.lifecycle.settle_redeem(
                    item.root_position_id,
                    payout_usdc=round(proceeds, 6),
                    external_ref=str(attempt["transaction_hash"]),
                    occurred_at=occurred_at,
                )
            elif position.status is not PositionStatus.SETTLED:
                raise RedemptionError(f"cannot reconcile position in {position.status.value}")
        self._transition_attempt(
            str(attempt["attempt_id"]), "RECONCILED", {"actual_proceeds_usdc": actual},
            actual_proceeds_usdc=actual, reconciled_at=occurred_at, error="",
        )
        return {
            "condition_id": plan.condition_id,
            "status": "RECONCILED",
            "transaction_hash": str(attempt["transaction_hash"]),
            "actual_proceeds_usdc": round(actual, 6),
            "position_count": len(plan.items),
        }

    def _attempt_for(self, condition_id: str):
        conn = self.db.connect_read_only()
        try:
            return conn.execute(
                "SELECT * FROM external_redemption_attempt WHERE condition_id=?", (condition_id,),
            ).fetchone()
        finally:
            conn.close()

    def _transition_attempt(self, attempt_id: str, target: str, details: Mapping[str, Any], **updates) -> None:
        now = utc_now()
        with self.db.transaction() as conn:
            row = conn.execute(
                "SELECT status FROM external_redemption_attempt WHERE attempt_id=?", (attempt_id,),
            ).fetchone()
            if row is None:
                raise RedemptionError(f"unknown redemption attempt {attempt_id}")
            source = str(row["status"])
            assignments = ["status=?", "updated_at=?"]
            values: list[Any] = [target, iso_utc(now)]
            for key, value in updates.items():
                assignments.append(f"{key}=?")
                values.append(iso_utc(value) if hasattr(value, "tzinfo") else value)
            values.append(attempt_id)
            conn.execute(
                f"UPDATE external_redemption_attempt SET {','.join(assignments)} WHERE attempt_id=?",
                values,
            )
            self._event(conn, attempt_id, source, target, now, details)

    @staticmethod
    def _event(conn, attempt_id: str, source: str, target: str, occurred_at, details: Mapping[str, Any]) -> None:
        event_id = stable_id("external_redemption_event", {
            "attempt_id": attempt_id, "from": source, "to": target,
            "occurred_at": iso_utc(occurred_at), "details": dict(details),
        })
        conn.execute(
            "INSERT OR IGNORE INTO external_redemption_event(event_id,attempt_id,from_status,to_status,occurred_at,details_json) VALUES(?,?,?,?,?,?)",
            (event_id, attempt_id, source, target, iso_utc(occurred_at), stable_json(dict(details))),
        )

    def _fail_attempt(self, attempt_id: str, items: Iterable[RedemptionItem], error: str) -> None:
        self._transition_attempt(attempt_id, "FAILED", {"error": error}, error=error[:2000])
        for item in items:
            position = self.lifecycle.get(item.root_position_id)
            if position.status is PositionStatus.REDEEMING:
                self.lifecycle.redeem_failed(item.root_position_id, error[:500])
