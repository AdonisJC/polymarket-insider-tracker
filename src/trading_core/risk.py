"""Single-owner portfolio risk budgeting and durable reservations."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Optional

from .contracts import SignalDecision, iso_utc, parse_utc, stable_id
from .database import TradingCoreDB


class RiskViolation(ValueError):
    """Fail-closed rejection from the sole portfolio risk owner."""


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True, slots=True)
class RiskPolicy:
    version: str = "risk_v1"
    max_position_loss_pct: float = 0.005
    max_event_cluster_loss_pct: float = 0.01
    max_total_open_loss_pct: float = 0.02
    max_book_fraction: float = 0.10
    min_order_usdc: float = 0.0
    max_position_loss_usdc: Optional[float] = None
    reservation_ttl_seconds: int = 300

    def __post_init__(self) -> None:
        for name in (
            "max_position_loss_pct",
            "max_event_cluster_loss_pct",
            "max_total_open_loss_pct",
            "max_book_fraction",
        ):
            value = float(getattr(self, name))
            if value <= 0 or value > 1:
                raise ValueError(f"{name} must be in (0, 1]")
        if self.reservation_ttl_seconds <= 0:
            raise ValueError("reservation_ttl_seconds must be positive")


@dataclass(frozen=True, slots=True)
class RiskReservation:
    reservation_id: str
    signal_id: str
    event_cluster_id: str
    amount_usdc: float
    max_loss_usdc: float
    status: str
    created_at: datetime
    expires_at: datetime
    released_at: Optional[datetime] = None


class PortfolioRiskService:
    """Approve risk once and atomically reserve the approved capacity.

    ``ACTIVE`` reservations protect pre-submit cash.  ``CONSUMED`` rows keep
    worst-case loss charged while their resulting position remains open.
    Lifecycle code releases them only after the position is closed or settled.
    """

    OPEN_RISK_STATUSES = ("ACTIVE", "CONSUMED")

    def __init__(self, db: TradingCoreDB, policy: RiskPolicy):
        self.db = db
        self.policy = policy

    def reserve(
        self,
        signal: SignalDecision,
        *,
        amount_usdc: float,
        max_loss_usdc: float,
        account_equity_usdc: float,
        available_cash_usdc: float,
        executable_book_capacity_usdc: float,
        now: Optional[datetime] = None,
    ) -> RiskReservation:
        now = now or utc_now()
        cluster = signal.event_cluster_id or signal.market_id
        self._validate_inputs(
            signal,
            cluster,
            amount_usdc,
            max_loss_usdc,
            account_equity_usdc,
            available_cash_usdc,
            executable_book_capacity_usdc,
            now,
        )
        reservation_id = stable_id(
            "risk",
            {"signal_id": signal.signal_id, "policy_version": self.policy.version},
        )
        expires_at = now + timedelta(seconds=self.policy.reservation_ttl_seconds)

        with self.db.transaction(immediate=True) as conn:
            # Expiry is a state transition, not deletion.
            conn.execute(
                """
                UPDATE risk_reservation
                   SET status='EXPIRED', released_at=?
                 WHERE status='ACTIVE' AND expires_at <= ?
                """,
                (iso_utc(now), iso_utc(now)),
            )
            existing = conn.execute(
                "SELECT * FROM risk_reservation WHERE reservation_id=?",
                (reservation_id,),
            ).fetchone()
            if existing is not None:
                row = self._from_row(existing)
                if (
                    abs(row.amount_usdc - amount_usdc) > 1e-9
                    or abs(row.max_loss_usdc - max_loss_usdc) > 1e-9
                    or row.event_cluster_id != cluster
                ):
                    raise RiskViolation("signal reused with different immutable risk inputs")
                return row

            placeholders = ",".join("?" for _ in self.OPEN_RISK_STATUSES)
            totals = conn.execute(
                f"""
                SELECT COALESCE(SUM(max_loss_usdc),0) AS total_loss,
                       COALESCE(SUM(CASE WHEN event_cluster_id=? THEN max_loss_usdc ELSE 0 END),0) AS cluster_loss,
                       COALESCE(SUM(CASE WHEN status='ACTIVE' THEN amount_usdc ELSE 0 END),0) AS reserved_cash
                  FROM risk_reservation
                 WHERE status IN ({placeholders})
                """,
                (cluster, *self.OPEN_RISK_STATUSES),
            ).fetchone()
            # External/unlinked positions have no reservation to count.  Charge
            # their remaining cost basis conservatively until reconciliation
            # classifies them as closed or redeemable.
            external = conn.execute(
                """
                SELECT COALESCE(SUM(cost_basis_usdc),0) AS total_loss,
                       COALESCE(SUM(CASE WHEN event_cluster_id=? THEN cost_basis_usdc ELSE 0 END),0) AS cluster_loss
                  FROM root_position
                 WHERE strategy_version='external_unlinked'
                   AND status IN ('EXTERNAL_UNLINKED','QUARANTINED_EXIT_ONLY','EXIT_PLANNED','EXIT_SUBMITTING','RECONCILE_REQUIRED')
                """,
                (cluster,),
            ).fetchone()

            position_limit = account_equity_usdc * self.policy.max_position_loss_pct
            if self.policy.max_position_loss_usdc is not None:
                position_limit = min(position_limit, self.policy.max_position_loss_usdc)
            cluster_limit = account_equity_usdc * self.policy.max_event_cluster_loss_pct
            total_limit = account_equity_usdc * self.policy.max_total_open_loss_pct
            book_limit = executable_book_capacity_usdc * self.policy.max_book_fraction

            self._require(max_loss_usdc <= position_limit + 1e-9, "single-position loss limit exceeded")
            self._require(
                float(totals["cluster_loss"]) + float(external["cluster_loss"]) + max_loss_usdc
                <= cluster_limit + 1e-9,
                "event-cluster loss limit exceeded",
            )
            self._require(
                float(totals["total_loss"]) + float(external["total_loss"]) + max_loss_usdc
                <= total_limit + 1e-9,
                "total open loss limit exceeded",
            )
            self._require(
                float(totals["reserved_cash"]) + amount_usdc <= available_cash_usdc + 1e-9,
                "available cash would be over-reserved",
            )
            self._require(amount_usdc <= book_limit + 1e-9, "order-book capacity limit exceeded")

            conn.execute(
                """
                INSERT INTO risk_reservation(
                    reservation_id, signal_id, event_cluster_id, amount_usdc,
                    max_loss_usdc, status, created_at, expires_at, released_at
                ) VALUES(?,?,?,?,?,'ACTIVE',?,?,NULL)
                """,
                (
                    reservation_id,
                    signal.signal_id,
                    cluster,
                    amount_usdc,
                    max_loss_usdc,
                    iso_utc(now),
                    iso_utc(expires_at),
                ),
            )
        return RiskReservation(
            reservation_id,
            signal.signal_id,
            cluster,
            amount_usdc,
            max_loss_usdc,
            "ACTIVE",
            now,
            expires_at,
        )

    def consume(self, reservation_id: str) -> RiskReservation:
        return self._transition(reservation_id, "ACTIVE", "CONSUMED")

    def release(self, reservation_id: str, expected_status: str = "ACTIVE") -> RiskReservation:
        return self._transition(reservation_id, expected_status, "RELEASED")

    def _transition(self, reservation_id: str, expected: str, target: str) -> RiskReservation:
        now = utc_now()
        with self.db.transaction(immediate=True) as conn:
            current = conn.execute(
                "SELECT * FROM risk_reservation WHERE reservation_id=?",
                (reservation_id,),
            ).fetchone()
            if current is None:
                raise RiskViolation("risk reservation does not exist")
            if current["status"] == target:
                return self._from_row(current)
            updated = conn.execute(
                """
                UPDATE risk_reservation SET status=?, released_at=?
                 WHERE reservation_id=? AND status=?
                """,
                (
                    target,
                    iso_utc(now) if target in {"RELEASED", "EXPIRED"} else None,
                    reservation_id,
                    expected,
                ),
            )
            if updated.rowcount != 1:
                raise RiskViolation(f"invalid reservation transition {current['status']} -> {target}")
            row = conn.execute(
                "SELECT * FROM risk_reservation WHERE reservation_id=?",
                (reservation_id,),
            ).fetchone()
            return self._from_row(row)

    def _validate_inputs(
        self,
        signal: SignalDecision,
        cluster: str,
        amount: float,
        loss: float,
        equity: float,
        cash: float,
        capacity: float,
        now: datetime,
    ) -> None:
        self._require(signal.decision == "TRADE", "abstain signal cannot reserve risk")
        self._require(signal.expires_at > now, "signal expired")
        self._require(bool(cluster), "event cluster is required")
        self._require(equity > 0 and cash >= 0, "invalid account truth")
        self._require(amount > 0 and loss > 0, "amount and maximum loss must be positive")
        self._require(loss <= amount + 1e-9, "maximum loss cannot exceed notional")
        self._require(amount + 1e-9 >= self.policy.min_order_usdc, "amount is below minimum order")
        self._require(capacity > 0, "executable order-book capacity is unavailable")
        self._require(amount <= signal.max_executable_usdc + 1e-9, "signal executable capacity exceeded")

    @staticmethod
    def _require(condition: bool, message: str) -> None:
        if not condition:
            raise RiskViolation(message)

    @staticmethod
    def _from_row(row) -> RiskReservation:
        return RiskReservation(
            reservation_id=str(row["reservation_id"]),
            signal_id=str(row["signal_id"]),
            event_cluster_id=str(row["event_cluster_id"]),
            amount_usdc=float(row["amount_usdc"]),
            max_loss_usdc=float(row["max_loss_usdc"]),
            status=str(row["status"]),
            created_at=parse_utc(str(row["created_at"])),
            expires_at=parse_utc(str(row["expires_at"])),
            released_at=parse_utc(str(row["released_at"])) if row["released_at"] else None,
        )
