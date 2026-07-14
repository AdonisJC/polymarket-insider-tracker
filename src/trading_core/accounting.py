"""Immutable double-entry accounting for fills, cash flows, and reconciliation.

All journal batches are balanced in USDC before they are committed.  A batch
becomes visible to balance queries only after an immutable seal validates its
line count and debit/credit totals.  Missing economic values are CENSORED facts,
never zero-valued transactions.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_EVEN
import json
from typing import Any, Mapping, Sequence

from .contracts import (
    ContractError,
    ExecutionMode,
    Fill,
    LedgerLine,
    iso_utc,
    stable_id,
    stable_json,
    utc_now,
)
from .database import TradingCoreDB


USDC_QUANTUM = Decimal("0.000001")
BALANCE_TOLERANCE = Decimal("0.000001")

CASH_ACCOUNT = "ASSET:CASH"
POSITION_COST_PREFIX = "ASSET:POSITION_COST:"
EXTERNAL_CAPITAL_ACCOUNT = "EQUITY:EXTERNAL_CAPITAL"
FEE_ACCOUNT = "EXPENSE:FEES"
REALIZED_PNL_ACCOUNT = "INCOME:REALIZED_PNL"
REALIZED_LOSS_ACCOUNT = "EXPENSE:REALIZED_LOSS"


class AccountingConflictError(ContractError):
    """An immutable external reference was reused with different economics."""


class UnbalancedBatchError(ContractError):
    """Debits and credits do not balance in valuation currency."""


class CensoredValueError(ContractError):
    """An unknown economic value was incorrectly offered as a number."""


class ReconciliationBreakError(ContractError):
    """External account truth differs materially from the internal ledger."""


@dataclass(frozen=True, slots=True)
class PostedBatch:
    batch_id: str
    external_ref: str
    batch_hash: str
    inserted: bool
    debit_usdc: Decimal
    credit_usdc: Decimal


@dataclass(frozen=True, slots=True)
class ReconciliationResult:
    snapshot_id: str
    status: str
    cash_difference_usdc: Decimal | None
    positions_difference_usdc: Decimal | None
    equity_difference_usdc: Decimal | None
    break_id: str | None = None
    inserted: bool = True


def _is_censored(value: Any) -> bool:
    return value is None or (
        isinstance(value, str)
        and value.strip().upper() in {"", "CENSORED", "UNKNOWN", "UNAVAILABLE", "N/A"}
    )


def _money(value: Any, name: str, *, allow_zero: bool = True) -> Decimal:
    if _is_censored(value):
        raise CensoredValueError(f"{name} is CENSORED; zero substitution is forbidden")
    try:
        raw = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ContractError(f"{name} is not a decimal amount") from exc
    if not raw.is_finite() or raw < 0 or (not allow_zero and raw == 0):
        raise ContractError(f"{name} must be a finite non-negative amount")
    quantized = raw.quantize(USDC_QUANTUM, rounding=ROUND_HALF_EVEN)
    if abs(raw - quantized) > Decimal("0.0000005"):
        raise ContractError(f"{name} has precision below one micro-USDC")
    return quantized


def _signed_money(value: Any, name: str) -> Decimal:
    if _is_censored(value):
        raise CensoredValueError(f"{name} is CENSORED; zero substitution is forbidden")
    try:
        raw = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ContractError(f"{name} is not a decimal amount") from exc
    if not raw.is_finite():
        raise ContractError(f"{name} must be finite")
    return raw.quantize(USDC_QUANTUM, rounding=ROUND_HALF_EVEN)


def _line_content(line: LedgerLine) -> dict[str, Any]:
    return {
        "account": line.account,
        "asset": line.asset,
        "debit": str(_money(line.debit, "debit")),
        "credit": str(_money(line.credit, "credit")),
        "valuation_usdc": str(_money(line.valuation_usdc, "valuation_usdc")),
        "memo": line.memo,
    }


def _mode_value(mode: ExecutionMode | str) -> str:
    try:
        return ExecutionMode(mode).value
    except ValueError as exc:
        raise ContractError(f"invalid execution mode: {mode}") from exc


class AccountingLedger:
    """Append-only, hash-chained double-entry journal."""

    def __init__(self, db: TradingCoreDB, *, migrate: bool = True):
        self.db = db
        if migrate:
            self.db.migrate()
        self._install_guards()

    def _install_guards(self) -> None:
        with self.db.transaction() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS ledger_batch_seal (
                    seal_seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    batch_id TEXT NOT NULL UNIQUE REFERENCES ledger_batch(batch_id),
                    line_count INTEGER NOT NULL CHECK(line_count > 1),
                    debit_usdc REAL NOT NULL CHECK(debit_usdc >= 0),
                    credit_usdc REAL NOT NULL CHECK(credit_usdc >= 0),
                    sealed_at TEXT NOT NULL,
                    CHECK(abs(debit_usdc-credit_usdc) <= 0.000001)
                );
                DROP TRIGGER IF EXISTS ledger_seal_validate;
                CREATE TRIGGER ledger_seal_validate
                BEFORE INSERT ON ledger_batch_seal BEGIN
                    SELECT CASE WHEN
                        (SELECT COUNT(*) FROM ledger_line WHERE batch_id=NEW.batch_id)
                            != NEW.line_count
                        OR abs((SELECT COALESCE(SUM(CASE WHEN debit>0 THEN valuation_usdc ELSE 0 END),0)
                                FROM ledger_line WHERE batch_id=NEW.batch_id)-NEW.debit_usdc) > 0.000001
                        OR abs((SELECT COALESCE(SUM(CASE WHEN credit>0 THEN valuation_usdc ELSE 0 END),0)
                                FROM ledger_line WHERE batch_id=NEW.batch_id)-NEW.credit_usdc) > 0.000001
                        OR abs((SELECT COALESCE(SUM(CASE WHEN debit>0 THEN valuation_usdc ELSE -valuation_usdc END),0)
                                FROM ledger_line WHERE batch_id=NEW.batch_id)) > 0.000001
                    THEN RAISE(ABORT, 'unbalanced ledger batch') END;
                END;

                CREATE TABLE IF NOT EXISTS account_reconciliation_observation (
                    snapshot_id TEXT PRIMARY KEY,
                    source TEXT NOT NULL,
                    observed_at TEXT NOT NULL,
                    status TEXT NOT NULL CHECK(status IN ('OK','BREAK','CENSORED')),
                    external_cash_usdc REAL,
                    external_positions_usdc REAL,
                    external_equity_usdc REAL,
                    internal_cash_usdc REAL,
                    internal_positions_usdc REAL,
                    internal_equity_usdc REAL,
                    cash_difference_usdc REAL,
                    positions_difference_usdc REAL,
                    equity_difference_usdc REAL,
                    tolerance_usdc REAL NOT NULL,
                    payload_json TEXT NOT NULL DEFAULT '{}',
                    content_hash TEXT NOT NULL UNIQUE
                );

                DROP TRIGGER IF EXISTS ledger_batch_no_update;
                CREATE TRIGGER ledger_batch_no_update
                BEFORE UPDATE ON ledger_batch BEGIN SELECT RAISE(ABORT, 'ledger is append-only'); END;
                DROP TRIGGER IF EXISTS ledger_batch_no_delete;
                CREATE TRIGGER ledger_batch_no_delete
                BEFORE DELETE ON ledger_batch BEGIN SELECT RAISE(ABORT, 'ledger is append-only'); END;
                DROP TRIGGER IF EXISTS ledger_line_no_update;
                CREATE TRIGGER ledger_line_no_update
                BEFORE UPDATE ON ledger_line BEGIN SELECT RAISE(ABORT, 'ledger is append-only'); END;
                DROP TRIGGER IF EXISTS ledger_line_no_delete;
                CREATE TRIGGER ledger_line_no_delete
                BEFORE DELETE ON ledger_line BEGIN SELECT RAISE(ABORT, 'ledger is append-only'); END;
                DROP TRIGGER IF EXISTS ledger_seal_no_update;
                CREATE TRIGGER ledger_seal_no_update
                BEFORE UPDATE ON ledger_batch_seal BEGIN SELECT RAISE(ABORT, 'ledger is append-only'); END;
                DROP TRIGGER IF EXISTS ledger_seal_no_delete;
                CREATE TRIGGER ledger_seal_no_delete
                BEFORE DELETE ON ledger_batch_seal BEGIN SELECT RAISE(ABORT, 'ledger is append-only'); END;
                DROP TRIGGER IF EXISTS account_snapshot_no_update;
                CREATE TRIGGER account_snapshot_no_update
                BEFORE UPDATE ON account_snapshot BEGIN SELECT RAISE(ABORT, 'snapshot is append-only'); END;
                DROP TRIGGER IF EXISTS account_snapshot_no_delete;
                CREATE TRIGGER account_snapshot_no_delete
                BEFORE DELETE ON account_snapshot BEGIN SELECT RAISE(ABORT, 'snapshot is append-only'); END;
                DROP TRIGGER IF EXISTS reconciliation_break_no_update;
                CREATE TRIGGER reconciliation_break_no_update
                BEFORE UPDATE ON reconciliation_break BEGIN SELECT RAISE(ABORT, 'breaks use new evidence, not mutation'); END;
                DROP TRIGGER IF EXISTS reconciliation_break_no_delete;
                CREATE TRIGGER reconciliation_break_no_delete
                BEFORE DELETE ON reconciliation_break BEGIN SELECT RAISE(ABORT, 'reconciliation is append-only'); END;
                DROP TRIGGER IF EXISTS reconciliation_observation_no_update;
                CREATE TRIGGER reconciliation_observation_no_update
                BEFORE UPDATE ON account_reconciliation_observation BEGIN SELECT RAISE(ABORT, 'reconciliation is append-only'); END;
                DROP TRIGGER IF EXISTS reconciliation_observation_no_delete;
                CREATE TRIGGER reconciliation_observation_no_delete
                BEFORE DELETE ON account_reconciliation_observation BEGIN SELECT RAISE(ABORT, 'reconciliation is append-only'); END;
                """
            )

    @staticmethod
    def _validate_lines(lines: Sequence[LedgerLine]) -> tuple[Decimal, Decimal]:
        if len(lines) < 2:
            raise UnbalancedBatchError("a journal batch requires at least two lines")
        debit = Decimal("0")
        credit = Decimal("0")
        for line in lines:
            if not isinstance(line, LedgerLine):
                raise TypeError("all journal lines must be LedgerLine")
            value = _money(line.valuation_usdc, "valuation_usdc", allow_zero=False)
            if line.debit:
                debit += value
            else:
                credit += value
        if abs(debit - credit) > BALANCE_TOLERANCE:
            raise UnbalancedBatchError(f"debits {debit} do not equal credits {credit}")
        return debit, credit

    def post_batch(
        self,
        *,
        external_ref: str,
        event_type: str,
        occurred_at: datetime,
        mode: ExecutionMode | str,
        lines: Sequence[LedgerLine],
        root_position_id: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> PostedBatch:
        if not external_ref or not event_type:
            raise ContractError("external_ref and event_type are required")
        line_items = tuple(lines)
        debit, credit = self._validate_lines(line_items)
        content = {
            "external_ref": external_ref,
            "event_type": event_type,
            "occurred_at": iso_utc(occurred_at),
            "mode": _mode_value(mode),
            "root_position_id": root_position_id or "",
            "lines": [_line_content(line) for line in line_items],
            "metadata": dict(metadata or {}),
        }
        content_hash = stable_id("ledger_content", content)
        with self.db.transaction() as conn:
            existing = conn.execute(
                "SELECT * FROM ledger_batch WHERE external_ref=?", (external_ref,)
            ).fetchone()
            if existing:
                stored_meta = json.loads(existing["metadata_json"])
                if stored_meta.get("content_hash") != content_hash:
                    raise AccountingConflictError(
                        f"external_ref {external_ref} has different economics"
                    )
                return PostedBatch(
                    batch_id=existing["batch_id"], external_ref=external_ref,
                    batch_hash=existing["batch_hash"], inserted=False,
                    debit_usdc=debit, credit_usdc=credit,
                )
            # Asset ledgers may never become negative.  External inventory or
            # cash must first arrive through an explicit adoption/deposit
            # batch; silently allowing a shortfall would hide a ledger break.
            deltas: dict[tuple[str, str], Decimal] = {}
            for line in line_items:
                if line.account == CASH_ACCOUNT or line.account.startswith(POSITION_COST_PREFIX):
                    key = (line.account, line.asset)
                    deltas[key] = deltas.get(key, Decimal("0")) + Decimal(str(line.debit)) - Decimal(str(line.credit))
            for (account, asset), delta in deltas.items():
                row = conn.execute(
                    """SELECT COALESCE(SUM(l.debit-l.credit),0) AS amount
                       FROM ledger_line l JOIN ledger_batch_seal s ON s.batch_id=l.batch_id
                       WHERE l.account=? AND l.asset=?""",
                    (account, asset),
                ).fetchone()
                resulting = Decimal(str(row["amount"])) + delta
                if resulting < -BALANCE_TOLERANCE:
                    raise ContractError(
                        f"batch would make {account}/{asset} negative by {-resulting}"
                    )
            previous = conn.execute(
                """SELECT b.batch_hash FROM ledger_batch b
                   JOIN ledger_batch_seal s ON s.batch_id=b.batch_id
                   ORDER BY s.seal_seq DESC LIMIT 1"""
            ).fetchone()
            previous_hash = previous["batch_hash"] if previous else "GENESIS"
            batch_id = stable_id("ledger_batch", {
                "external_ref": external_ref, "content_hash": content_hash
            })
            batch_hash = stable_id("ledger_hash", {
                "previous_hash": previous_hash, "content_hash": content_hash
            })
            stored_metadata = dict(metadata or {})
            stored_metadata["content_hash"] = content_hash
            conn.execute(
                """INSERT INTO ledger_batch(
                       batch_id,external_ref,event_type,occurred_at,mode,
                       root_position_id,created_at,previous_hash,batch_hash,metadata_json
                   ) VALUES(?,?,?,?,?,?,?,?,?,?)""",
                (
                    batch_id, external_ref, event_type, iso_utc(occurred_at),
                    _mode_value(mode), root_position_id, iso_utc(utc_now()), previous_hash,
                    batch_hash, stable_json(stored_metadata),
                ),
            )
            for line in line_items:
                conn.execute(
                    """INSERT INTO ledger_line(
                           batch_id,account,asset,debit,credit,valuation_usdc,memo
                       ) VALUES(?,?,?,?,?,?,?)""",
                    (
                        batch_id, line.account, line.asset, float(line.debit),
                        float(line.credit), float(line.valuation_usdc), line.memo,
                    ),
                )
            conn.execute(
                """INSERT INTO ledger_batch_seal(
                       batch_id,line_count,debit_usdc,credit_usdc,sealed_at
                   ) VALUES(?,?,?,?,?)""",
                (batch_id, len(line_items), float(debit), float(credit), iso_utc(utc_now())),
            )
        return PostedBatch(
            batch_id=batch_id, external_ref=external_ref, batch_hash=batch_hash,
            inserted=True, debit_usdc=debit, credit_usdc=credit,
        )

    def post_fill(
        self,
        fill: Fill,
        *,
        mode: ExecutionMode | str,
        cost_basis_released_usdc: Any = None,
        root_position_id: str | None = None,
    ) -> PostedBatch:
        if not isinstance(fill, Fill):
            raise TypeError("fill must be Fill")
        gross = _money(fill.notional_usdc, "fill.notional_usdc", allow_zero=False)
        fee = _money(fill.fee_usdc, "fill.fee_usdc")
        position_account = POSITION_COST_PREFIX + fill.token_id
        if fill.side == "BUY":
            lines = [
                LedgerLine(position_account, "USDC", debit=float(gross), valuation_usdc=float(gross), memo="fill cost basis"),
            ]
            if fee:
                lines.append(LedgerLine(FEE_ACCOUNT, "USDC", debit=float(fee), valuation_usdc=float(fee), memo="execution fee"))
            total = gross + fee
            lines.append(LedgerLine(CASH_ACCOUNT, "USDC", credit=float(total), valuation_usdc=float(total), memo="cash paid"))
        else:
            cost = _money(cost_basis_released_usdc, "cost_basis_released_usdc", allow_zero=False)
            if fee > gross:
                raise ContractError("sell fee cannot exceed gross proceeds")
            net_cash = gross - fee
            lines = []
            if net_cash:
                lines.append(LedgerLine(CASH_ACCOUNT, "USDC", debit=float(net_cash), valuation_usdc=float(net_cash), memo="cash received"))
            if fee:
                lines.append(LedgerLine(FEE_ACCOUNT, "USDC", debit=float(fee), valuation_usdc=float(fee), memo="execution fee"))
            if gross >= cost:
                pnl = gross - cost
                lines.append(LedgerLine(position_account, "USDC", credit=float(cost), valuation_usdc=float(cost), memo="cost basis released"))
                if pnl:
                    lines.append(LedgerLine(REALIZED_PNL_ACCOUNT, "USDC", credit=float(pnl), valuation_usdc=float(pnl), memo="realized gain"))
            else:
                loss = cost - gross
                lines.append(LedgerLine(REALIZED_LOSS_ACCOUNT, "USDC", debit=float(loss), valuation_usdc=float(loss), memo="realized loss"))
                lines.append(LedgerLine(position_account, "USDC", credit=float(cost), valuation_usdc=float(cost), memo="cost basis released"))
        return self.post_batch(
            external_ref=fill.fill_id, event_type="FILL", occurred_at=fill.occurred_at,
            mode=mode, lines=lines, root_position_id=root_position_id,
            metadata={
                "intent_id": fill.intent_id, "order_attempt_id": fill.order_attempt_id,
                "exchange_order_id": fill.exchange_order_id, "market_id": fill.market_id,
                "token_id": fill.token_id, "side": fill.side, "shares": fill.shares,
                "price": fill.price, "fee_usdc": fill.fee_usdc,
            },
        )

    def post_cashflow(
        self,
        *,
        external_ref: str,
        kind: str,
        amount_usdc: Any,
        occurred_at: datetime,
        mode: ExecutionMode | str,
        metadata: Mapping[str, Any] | None = None,
    ) -> PostedBatch:
        amount = _money(amount_usdc, "amount_usdc", allow_zero=False)
        kind = kind.upper()
        if kind in {"DEPOSIT", "CAPITAL_IN"}:
            lines = (
                LedgerLine(CASH_ACCOUNT, "USDC", debit=float(amount), valuation_usdc=float(amount), memo=kind),
                LedgerLine(EXTERNAL_CAPITAL_ACCOUNT, "USDC", credit=float(amount), valuation_usdc=float(amount), memo=kind),
            )
        elif kind in {"WITHDRAWAL", "CAPITAL_OUT"}:
            lines = (
                LedgerLine(EXTERNAL_CAPITAL_ACCOUNT, "USDC", debit=float(amount), valuation_usdc=float(amount), memo=kind),
                LedgerLine(CASH_ACCOUNT, "USDC", credit=float(amount), valuation_usdc=float(amount), memo=kind),
            )
        else:
            raise ContractError(f"unsupported external cashflow kind: {kind}")
        return self.post_batch(
            external_ref=external_ref, event_type=kind, occurred_at=occurred_at,
            mode=mode, lines=lines, metadata=metadata,
        )

    def post_redemption(
        self,
        *,
        external_ref: str,
        token_id: str,
        proceeds_usdc: Any,
        cost_basis_released_usdc: Any,
        occurred_at: datetime,
        mode: ExecutionMode | str,
        root_position_id: str | None = None,
        position_cost_asset: str = "USDC",
        metadata: Mapping[str, Any] | None = None,
    ) -> PostedBatch:
        """Derive settlement entries without treating terminal unknown as zero."""
        if not token_id:
            raise ContractError("token_id is required")
        if not position_cost_asset:
            raise ContractError("position_cost_asset is required")
        proceeds = _money(proceeds_usdc, "proceeds_usdc")
        cost = _money(
            cost_basis_released_usdc, "cost_basis_released_usdc", allow_zero=False
        )
        position_account = POSITION_COST_PREFIX + token_id
        lines: list[LedgerLine] = []
        if proceeds:
            lines.append(
                LedgerLine(
                    CASH_ACCOUNT, "USDC", debit=float(proceeds),
                    valuation_usdc=float(proceeds), memo="redemption proceeds",
                )
            )
        if proceeds >= cost:
            lines.append(
                LedgerLine(
                    position_account, position_cost_asset, credit=float(cost),
                    valuation_usdc=float(cost), memo="settled cost basis",
                )
            )
            gain = proceeds - cost
            if gain:
                lines.append(
                    LedgerLine(
                        REALIZED_PNL_ACCOUNT, "USDC", credit=float(gain),
                        valuation_usdc=float(gain), memo="settlement gain",
                    )
                )
        else:
            loss = cost - proceeds
            lines.extend((
                LedgerLine(
                    REALIZED_LOSS_ACCOUNT, "USDC", debit=float(loss),
                    valuation_usdc=float(loss), memo="settlement loss",
                ),
                LedgerLine(
                    position_account, position_cost_asset, credit=float(cost),
                    valuation_usdc=float(cost), memo="settled cost basis",
                ),
            ))
        return self.post_batch(
            external_ref=external_ref, event_type="REDEEM", occurred_at=occurred_at,
            mode=mode, lines=lines, root_position_id=root_position_id,
            metadata={
                **dict(metadata or {}),
                "token_id": token_id,
                "position_cost_asset": position_cost_asset,
            },
        )

    def balance(self, account: str, *, asset: str = "USDC") -> Decimal:
        conn = self.db.connect()
        try:
            row = conn.execute(
                """SELECT COALESCE(SUM(l.debit-l.credit),0) AS amount
                   FROM ledger_line l
                   JOIN ledger_batch_seal s ON s.batch_id=l.batch_id
                   WHERE l.account=? AND l.asset=?""",
                (account, asset),
            ).fetchone()
            return _signed_money(row["amount"], "ledger balance")
        finally:
            conn.close()

    def trial_balance(self, *, asset: str = "USDC") -> Decimal:
        conn = self.db.connect()
        try:
            row = conn.execute(
                """SELECT COALESCE(SUM(l.debit-l.credit),0) AS amount
                   FROM ledger_line l JOIN ledger_batch_seal s ON s.batch_id=l.batch_id
                   WHERE l.asset=?""",
                (asset,),
            ).fetchone()
            raw = Decimal(str(row["amount"])).quantize(USDC_QUANTUM)
            return raw
        finally:
            conn.close()

    def reconcile_snapshot(
        self,
        *,
        snapshot_id: str,
        source: str,
        observed_at: datetime,
        cash_usdc: Any,
        positions_value_usdc: Any,
        equity_usdc: Any,
        internal_positions_value_usdc: Any,
        tolerance_usdc: Any = "0.01",
        payload: Mapping[str, Any] | None = None,
        raise_on_break: bool = False,
    ) -> ReconciliationResult:
        if not snapshot_id or not source:
            raise ContractError("snapshot_id and source are required")
        tolerance = _money(tolerance_usdc, "tolerance_usdc")
        values = (cash_usdc, positions_value_usdc, equity_usdc, internal_positions_value_usdc)
        censored = any(_is_censored(value) for value in values)
        internal_cash = self.balance(CASH_ACCOUNT)
        external_cash = None if _is_censored(cash_usdc) else _money(cash_usdc, "cash_usdc")
        external_positions = (
            None if _is_censored(positions_value_usdc)
            else _money(positions_value_usdc, "positions_value_usdc")
        )
        external_equity = (
            None if _is_censored(equity_usdc) else _money(equity_usdc, "equity_usdc")
        )
        internal_positions = (
            None if _is_censored(internal_positions_value_usdc)
            else _money(internal_positions_value_usdc, "internal_positions_value_usdc")
        )
        cash_delta = position_delta = equity_delta = None
        if not censored:
            if abs(external_equity - (external_cash + external_positions)) > tolerance:
                raise ContractError("external snapshot violates cash + positions = equity")
            cash_delta = external_cash - internal_cash
            position_delta = external_positions - internal_positions
            equity_delta = external_equity - (internal_cash + internal_positions)
            status = "BREAK" if max(map(abs, (cash_delta, position_delta, equity_delta))) > tolerance else "OK"
        else:
            status = "CENSORED"
        content = {
            "snapshot_id": snapshot_id, "source": source, "observed_at": iso_utc(observed_at),
            "status": status,
            "external_cash": None if external_cash is None else str(external_cash),
            "external_positions": None if external_positions is None else str(external_positions),
            "external_equity": None if external_equity is None else str(external_equity),
            "internal_cash": str(internal_cash),
            "internal_positions": None if internal_positions is None else str(internal_positions),
            "tolerance": str(tolerance), "payload": dict(payload or {}),
        }
        content_hash = stable_id("account_reconciliation", content)
        break_explanation = None
        break_signature = None
        if status == "BREAK":
            break_explanation = {
                "cash_difference_usdc": str(cash_delta),
                "positions_difference_usdc": str(position_delta),
                "equity_difference_usdc": str(equity_delta),
            }
            break_signature = tuple(
                abs(Decimal(value)) > tolerance
                for value in break_explanation.values()
            )

        def matching_open_break(conn):
            if break_signature is None:
                return None
            rows = conn.execute(
                """
                SELECT b.break_id,b.explanation FROM reconciliation_break b
                 WHERE b.status='OPEN' AND NOT EXISTS(
                    SELECT 1 FROM reconciliation_break_resolution r WHERE r.break_id=b.break_id
                 )
                 ORDER BY b.detected_at DESC
                """
            ).fetchall()
            for row in rows:
                try:
                    explanation = json.loads(str(row["explanation"]))
                    signature = tuple(
                        abs(Decimal(str(explanation[name]))) > tolerance
                        for name in (
                            "cash_difference_usdc",
                            "positions_difference_usdc",
                            "equity_difference_usdc",
                        )
                    )
                except (KeyError, ValueError, ArithmeticError, json.JSONDecodeError):
                    continue
                if signature == break_signature:
                    return str(row["break_id"])
            return None

        break_id = None
        inserted = True
        with self.db.transaction() as conn:
            existing = conn.execute(
                "SELECT * FROM account_reconciliation_observation WHERE snapshot_id=?",
                (snapshot_id,),
            ).fetchone()
            if existing:
                if existing["content_hash"] != content_hash:
                    raise AccountingConflictError(f"snapshot {snapshot_id} changed after publication")
                inserted = False
                break_row = conn.execute(
                    "SELECT break_id FROM reconciliation_break WHERE snapshot_id=?",
                    (snapshot_id,),
                ).fetchone()
                break_id = break_row["break_id"] if break_row else matching_open_break(conn)
            else:
                if status != "CENSORED":
                    source_hash = stable_id("account_snapshot", content)
                    conn.execute(
                        """INSERT INTO account_snapshot(
                               snapshot_id,source,observed_at,cash_usdc,positions_value_usdc,
                               equity_usdc,payload_json,source_hash
                           ) VALUES(?,?,?,?,?,?,?,?)""",
                        (
                            snapshot_id, source, iso_utc(observed_at), float(external_cash),
                            float(external_positions), float(external_equity),
                            stable_json(dict(payload or {})), source_hash,
                        ),
                    )
                conn.execute(
                    """INSERT INTO account_reconciliation_observation(
                           snapshot_id,source,observed_at,status,external_cash_usdc,
                           external_positions_usdc,external_equity_usdc,internal_cash_usdc,
                           internal_positions_usdc,internal_equity_usdc,cash_difference_usdc,
                           positions_difference_usdc,equity_difference_usdc,tolerance_usdc,
                           payload_json,content_hash
                       ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        snapshot_id, source, iso_utc(observed_at), status,
                        None if external_cash is None else float(external_cash),
                        None if external_positions is None else float(external_positions),
                        None if external_equity is None else float(external_equity),
                        float(internal_cash), None if internal_positions is None else float(internal_positions),
                        None if internal_positions is None else float(internal_cash + internal_positions),
                        None if cash_delta is None else float(cash_delta),
                        None if position_delta is None else float(position_delta),
                        None if equity_delta is None else float(equity_delta),
                        float(tolerance), stable_json(dict(payload or {})), content_hash,
                    ),
                )
                if status == "BREAK":
                    break_id = matching_open_break(conn)
                    if break_id is None:
                        largest = max((cash_delta, position_delta, equity_delta), key=abs)
                        break_id = stable_id("reconciliation_break", {
                            "snapshot_id": snapshot_id, "difference_usdc": str(largest)
                        })
                        conn.execute(
                            """INSERT INTO reconciliation_break(
                                   break_id,snapshot_id,severity,difference_usdc,status,
                                   detected_at,explanation
                               ) VALUES(?,?,?,?,?,?,?)""",
                            (
                                break_id, snapshot_id, "CRITICAL", float(largest), "OPEN",
                                iso_utc(utc_now()), stable_json(break_explanation),
                            ),
                        )
        result = ReconciliationResult(
            snapshot_id=snapshot_id, status=status,
            cash_difference_usdc=cash_delta,
            positions_difference_usdc=position_delta,
            equity_difference_usdc=equity_delta,
            break_id=break_id, inserted=inserted,
        )
        if status == "BREAK" and raise_on_break:
            raise ReconciliationBreakError(
                f"snapshot {snapshot_id} does not reconcile; break_id={break_id}"
            )
        return result
