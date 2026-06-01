from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
import time
import fcntl
from collections import Counter
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple


IN_FLIGHT_STATUSES = {
    "READY",
    "RETRY",
    "PAUSED",
    "CLAIMED",
    "PREFLIGHT_OK",
    "SUBMITTING",
    "SUBMITTED",
    "SUBMITTED_UNKNOWN",
}
TERMINAL_STATUSES = {
    "CONFIRMED",
    "SKIPPED",
    "FAILED_FINAL",
    "DUPLICATE_SUPPRESSED",
    "CANCELLED",
    "EXPIRED",
    "RECONCILED_UNKNOWN",
    "NOT_ACTIONABLE",
    "NOT_ACTIONABLE_MARKET_CLOSED",
    "NOT_ACTIONABLE_NOT_ACCEPTING",
    "NOT_ACTIONABLE_NO_ORDERBOOK",
    "NOT_ACTIONABLE_CONFLICTING_POSITION",
    "NOT_ECONOMIC_SIZE",
}
LARGE_POSITION_EQUITY_PCT = 25.0


def _float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value if value is not None else default)
    except (TypeError, ValueError):
        return default


def _str(value: Any) -> str:
    return str(value or "").strip()


def _iso_timestamp(value: Any) -> float:
    if value in (None, ""):
        return 0.0
    if isinstance(value, (int, float)):
        return float(value)
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return 0.0


class AccountTruthPlane:
    """Read-only account fact projection after execution and reconciliation."""

    def __init__(self, db_path: str):
        self.db_path = db_path
        self.errors: List[str] = []

    @staticmethod
    def _read_json(path: str) -> Dict[str, Any]:
        try:
            with open(path, "r", encoding="utf-8") as handle:
                value = json.load(handle)
                return value if isinstance(value, dict) else {}
        except (OSError, ValueError):
            return {}

    @staticmethod
    def _atomic_write_json(path: str, value: Dict[str, Any]) -> None:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        fd, temp_path = tempfile.mkstemp(prefix=".account-truth-", suffix=".tmp", dir=os.path.dirname(path))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(value, handle, ensure_ascii=False, sort_keys=True, indent=2)
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp_path, path)
            os.chmod(path, 0o644)
        finally:
            if os.path.exists(temp_path):
                os.unlink(temp_path)

    def _load_intents(self) -> List[Dict[str, Any]]:
        if not self.db_path or not os.path.exists(self.db_path):
            self.errors.append("trade_intent database is unavailable")
            return []
        conn: Optional[sqlite3.Connection] = None
        try:
            conn = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True, timeout=2.0)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA busy_timeout=2000")
            existing_columns = {
                row[1] for row in conn.execute("PRAGMA table_info(trade_intent)").fetchall()
            }
            economic_checked = (
                "economic_checked_at" if "economic_checked_at" in existing_columns
                else "NULL AS economic_checked_at"
            )
            economic_result = (
                "economic_gate_result" if "economic_gate_result" in existing_columns
                else "NULL AS economic_gate_result"
            )
            economic_source = (
                "economic_min_source" if "economic_min_source" in existing_columns
                else "NULL AS economic_min_source"
            )
            rows = conn.execute(
                f"""
                SELECT intent_id, decision_id, asset_id, market_slug, outcome, direction,
                       entry_price, amount_usdc, source_addresses, source_pipeline,
                       source_signal_id, source_decision_id, strategy_version,
                       ppi, ppi_size_mult, ppi_action, ppi_reason, base_amount_usdc,
                       status, status_reason, last_error, created_at, submitted_at,
                       executed_at, confirmed_at, order_id, tx_hash, execution_mode,
                       confirmation_status, lease_until, updated_at, executor_version,
                       control_stage, control_reason, actionability_checked_at,
                       economic_min_usdc, {economic_checked}, {economic_result},
                       {economic_source}, reconciled_at, reconciliation_evidence
                FROM trade_intent
                ORDER BY intent_id DESC
                """
            ).fetchall()
            return [dict(row) for row in rows]
        except sqlite3.Error as exc:
            self.errors.append(f"trade_intent read failed: {exc}")
            return []
        finally:
            if conn is not None:
                conn.close()

    @staticmethod
    def _intent_epoch(intent: Dict[str, Any]) -> str:
        if "scheme_g" in _str(intent.get("executor_version")).lower():
            return "scheme_g"
        if (
            "scheme_e" in _str(intent.get("executor_version")).lower()
            or _str(intent.get("control_stage"))
            or intent.get("actionability_checked_at")
            or intent.get("reconciled_at")
        ):
            return "scheme_e"
        return "pre_scheme_e"

    @staticmethod
    def _position_time(position: Dict[str, Any]) -> float:
        return max(
            _iso_timestamp(position.get("entered_at")),
            _iso_timestamp(position.get("closed_at")),
            _iso_timestamp(position.get("date")),
        )

    @staticmethod
    def _intent_time(intent: Dict[str, Any]) -> float:
        return float(
            intent.get("confirmed_at")
            or intent.get("executed_at")
            or intent.get("submitted_at")
            or intent.get("created_at")
            or 0
        )

    @staticmethod
    def _embedded_intent_id(position: Dict[str, Any]) -> Optional[int]:
        candidates = [position.get("intent_id")]
        decision = position.get("trade_decision")
        if isinstance(decision, dict):
            candidates.append(decision.get("intent_id"))
        for value in candidates:
            try:
                if value is not None and int(value) > 0:
                    return int(value)
            except (TypeError, ValueError):
                continue
        return None

    @staticmethod
    def _same_direction(position: Dict[str, Any], intent: Dict[str, Any]) -> bool:
        position_direction = _str(position.get("direction")).upper() or "BUY"
        intent_direction = _str(intent.get("direction")).upper() or "BUY"
        return position_direction == intent_direction

    @staticmethod
    def _similar_amount(position: Dict[str, Any], intent: Dict[str, Any]) -> bool:
        position_amount = _float(position.get("entry_amount"))
        intent_amount = _float(intent.get("amount_usdc"))
        if position_amount <= 0 or intent_amount <= 0:
            return False
        return abs(position_amount - intent_amount) <= max(0.05, intent_amount * 0.05)

    def _link_position(
        self, position: Dict[str, Any], intents: List[Dict[str, Any]]
    ) -> Tuple[Optional[Dict[str, Any]], str, str]:
        embedded_id = self._embedded_intent_id(position)
        if embedded_id is not None:
            for intent in intents:
                if int(intent.get("intent_id") or 0) == embedded_id:
                    return intent, "HIGH", "explicit intent id"

        position_token = _str(position.get("token_id") or position.get("position_id"))
        position_slug = _str(position.get("market_slug")).lower()
        position_outcome = _str(position.get("outcome")).lower()
        position_time = self._position_time(position)
        ranked: List[Tuple[int, float, Dict[str, Any], str, str]] = []
        for intent in intents:
            if _str(intent.get("execution_mode")).lower() not in {"", "live"}:
                continue
            intent_token = _str(intent.get("asset_id"))
            intent_slug = _str(intent.get("market_slug")).lower()
            intent_outcome = _str(intent.get("outcome")).lower()
            same_token = bool(position_token and intent_token and position_token == intent_token)
            same_market = bool(position_slug and position_slug == intent_slug)
            same_outcome = bool(position_outcome and position_outcome == intent_outcome)
            same_direction = self._same_direction(position, intent)
            amount_match = self._similar_amount(position, intent)
            time_gap = abs(position_time - self._intent_time(intent)) if position_time else 10**9
            time_match = time_gap <= 1800
            if same_token and same_market and same_outcome and same_direction and amount_match and time_match:
                ranked.append((3, -time_gap, intent, "MEDIUM", "token, market, amount and time match"))
            elif same_token and same_outcome and same_direction:
                ranked.append((2, -time_gap, intent, "LOW", "token and outcome match"))
            elif same_market and same_outcome and same_direction and amount_match and time_match:
                ranked.append((1, -time_gap, intent, "LOW", "market, amount and time match"))
        if not ranked:
            return None, "NONE", "no credible matching intent"
        ranked.sort(key=lambda row: (row[0], row[1], int(row[2].get("intent_id") or 0)), reverse=True)
        _, _, intent, confidence, reason = ranked[0]
        return intent, confidence, reason

    @staticmethod
    def _position_uid(position: Dict[str, Any]) -> str:
        natural = "|".join(
            [
                _str(position.get("token_id") or position.get("position_id")),
                _str(position.get("market_slug")),
                _str(position.get("outcome")),
                _str(position.get("direction") or "BUY"),
            ]
        )
        digest = hashlib.sha256(natural.encode("utf-8")).hexdigest()[:18]
        return f"live:{digest}"

    @staticmethod
    def _canonical_exposure(
        position: Dict[str, Any], linked_intent: Optional[Dict[str, Any]]
    ) -> Tuple[Optional[float], str, str]:
        # A priced zero is a real mark for terminal positions; replacing it
        # with cost would present a settled loss as current account risk.
        for key in ("market_value_usdc", "current_value_usdc", "estimated_value_usdc"):
            if key in position and position.get(key) not in (None, ""):
                return max(0.0, _float(position.get(key))), key, "mark_to_market"
        for key in ("entry_amount", "amount", "amount_usdc", "initial_cap_usdc"):
            if key in position and _float(position.get(key)) > 0:
                return _float(position.get(key)), key, "cost_basis_fallback"
        shares = _float(position.get("share_size") or position.get("size"))
        if shares > 0 and position.get("current_price") not in (None, ""):
            return max(0.0, shares * _float(position.get("current_price"))), "share_size*current_price", "derived_mark"
        if shares > 0 and _float(position.get("entry_price")) > 0:
            return shares * _float(position.get("entry_price")), "share_size*entry_price", "derived_cost_fallback"
        if linked_intent and _float(linked_intent.get("amount_usdc")) > 0:
            return _float(linked_intent.get("amount_usdc")), "linked_intent.amount_usdc", "intent_fallback"
        return None, "missing", "missing"

    @staticmethod
    def _display_exposure(position: Dict[str, Any]) -> Tuple[float, str]:
        """Return recorded position scale for audit, independently of live exposure."""
        for key in (
            "entry_amount_usdc",
            "amount_usdc",
            "entry_amount",
            "initial_cap_usdc",
            "position_cap_usdc",
            "market_value_usdc",
        ):
            if key in position and _float(position.get(key)) > 0:
                return _float(position.get(key)), key
        return 0.0, "missing"

    @staticmethod
    def _is_dry_run_position(position: Dict[str, Any]) -> bool:
        mode = _str(position.get("execution_mode")).lower()
        order_id = _str(position.get("entry_order_id")).lower()
        tx_hash = _str(position.get("entry_tx_hash")).lower()
        return mode == "dry-run" or order_id.startswith("dryrun-") or tx_hash.startswith("dryrun-")

    def _non_live_position_fact(
        self,
        position: Dict[str, Any],
        equity: Optional[float],
        *,
        provenance_class: str,
        reason: str,
    ) -> Dict[str, Any]:
        row = dict(position)
        display_exposure, display_source = self._display_exposure(row)
        display_pct = (
            round(display_exposure / equity * 100.0, 2)
            if display_exposure > 0 and equity and equity > 0
            else None
        )
        display_large = bool(
            display_pct is not None and display_pct >= LARGE_POSITION_EQUITY_PCT
        )
        row.update(
            {
                "canonical_position_uid": f"{provenance_class}:{self._position_uid(row).split(':', 1)[-1]}",
                "provenance_class": provenance_class,
                "provenance_confidence": "HIGH" if provenance_class == "dry_run_legacy" else "NONE",
                "provenance_reason": reason,
                "is_live_exposure": False,
                "is_dry_run": self._is_dry_run_position(row),
                "is_legacy": True,
                "is_pre_scheme_e": False,
                "execution_epoch": "unlinked",
                "is_orphan": row.get("intent_id") in (None, ""),
                "is_stale": provenance_class == "historical_stale",
                "is_residual": False,
                "is_state_only": False,
                "display_exposure_usdc": round(display_exposure, 2),
                "display_exposure_source": display_source,
                "canonical_exposure_usdc": 0.0,
                "canonical_exposure_source": f"{provenance_class}_excluded_from_live_equity",
                "canonical_exposure_quality": "not_live_exposure",
                "exposure_pct_of_equity": 0.0,
                "display_exposure_pct_of_equity": display_pct,
                "is_large_relative_to_equity": False,
                "is_large_display_relative_to_equity": display_large,
                "large_reason": "",
                "display_large_reason": (
                    f"recorded scale {display_pct:.2f}% >= threshold {LARGE_POSITION_EQUITY_PCT:.2f}%; "
                    "not included in live equity"
                    if display_large else ""
                ),
                "status": provenance_class,
                "status_label": provenance_class.upper(),
                "status_bucket": provenance_class,
                "residual_reason": reason,
                "last_reconciled_at": datetime.now(timezone.utc).isoformat(),
            }
        )
        return row

    def _canonical_position(
        self,
        position: Dict[str, Any],
        intents: List[Dict[str, Any]],
        equity: Optional[float],
        *,
        residual: bool,
        state_only: bool = False,
    ) -> Dict[str, Any]:
        row = dict(position)
        linked, confidence, reason = self._link_position(row, intents)
        intent_id = int(linked.get("intent_id") or 0) if linked else None
        execution_epoch = self._intent_epoch(linked) if linked else "unlinked"
        is_v16_strategy = bool(
            linked
            and _str(linked.get("source_pipeline")).lower() == "scheme_d_ppi"
            and _str(linked.get("strategy_version")).lower() == "v16"
        )
        entry_amount = _float(row.get("entry_amount"))
        market_value = _float(row.get("market_value_usdc"))
        exposure, exposure_source, exposure_quality = self._canonical_exposure(row, linked)
        entry_exposure = round(entry_amount / equity * 100.0, 2) if equity and equity > 0 else None
        market_exposure = round(market_value / equity * 100.0, 2) if equity and equity > 0 else None
        exposure_pct = round(exposure / equity * 100.0, 2) if exposure is not None and equity and equity > 0 else None
        large_current_exposure = bool(exposure_pct is not None and exposure_pct >= LARGE_POSITION_EQUITY_PCT)
        row.update(
            {
                "canonical_position_uid": self._position_uid(row),
                "linked_intent_id": intent_id,
                "intent_id": row.get("intent_id") or intent_id,
                "provenance_confidence": confidence,
                "provenance_reason": reason,
                "is_orphan": linked is None,
                # Strategy provenance and control-plane epoch are distinct facts.
                # A pre-SchemeE V16 intent is still a V16 position, not legacy alpha.
                "is_legacy": not is_v16_strategy,
                "is_pre_scheme_e": execution_epoch == "pre_scheme_e",
                "execution_epoch": execution_epoch,
                "is_residual": bool(residual),
                "is_state_only": bool(state_only),
                "is_live_exposure": not state_only,
                "is_dry_run": False,
                "is_stale": False,
                "display_exposure_usdc": exposure,
                "display_exposure_source": exposure_source,
                "canonical_exposure_usdc": exposure,
                "canonical_exposure_source": exposure_source,
                "canonical_exposure_quality": exposure_quality,
                "exposure_pct_of_equity": exposure_pct,
                "entry_exposure_pct_of_equity": entry_exposure,
                "market_value_pct_of_equity": market_exposure,
                "is_large_relative_to_equity": large_current_exposure,
                "large_reason": (
                    f"exposure {exposure_pct:.2f}% >= threshold {LARGE_POSITION_EQUITY_PCT:.2f}%"
                    if large_current_exposure else ""
                ),
                "last_reconciled_at": datetime.now(timezone.utc).isoformat(),
            }
        )
        row["provenance_class"] = (
            "live_state_only"
            if state_only
            else ("live_residual" if residual else ("live_managed" if linked else "live_orphan"))
        )
        if state_only:
            row.update(
                {
                    "status": "state_only",
                    "status_label": "STATE ONLY",
                    "status_bucket": "state_only",
                    "truth_reconciliation_state": "STATE_ONLY_RECONCILE_REQUIRED",
                    "residual_reason": (
                        "state records ACTIVE_MANAGED exposure absent from live account feed; "
                        "excluded from true equity pending reconciliation"
                    ),
                }
            )
        if linked:
            for output_key, intent_key in (
                ("source_strategy", "source_pipeline"),
                ("strategy_version", "strategy_version"),
                ("decision_id", "source_decision_id"),
                ("signal_id", "source_signal_id"),
                ("ppi", "ppi"),
                ("ppi_action", "ppi_action"),
                ("ppi_size_mult", "ppi_size_mult"),
                ("base_amount_usdc", "base_amount_usdc"),
            ):
                if row.get(output_key) in (None, "") and linked.get(intent_key) not in (None, ""):
                    row[output_key] = linked.get(intent_key)
        return row

    def _classify_intent(
        self, intent: Dict[str, Any], active_intent_ids: set[int], now: int
    ) -> Dict[str, str]:
        status = _str(intent.get("status")).upper() or "UNKNOWN"
        reason = " ".join(
            [_str(intent.get("status_reason")), _str(intent.get("last_error")), _str(intent.get("control_reason"))]
        ).lower()
        epoch = self._intent_epoch(intent)
        if "database is locked" in reason:
            health_class = "transient_db_lock"
        elif status == "CONFIRMED" and (intent.get("reconciled_at") or "reconcil" in reason):
            health_class = "stale_recovered"
        elif status == "RECONCILED_UNKNOWN" or status == "SUBMITTED_UNKNOWN":
            health_class = "stale_unresolved"
        elif status.startswith("NOT_ACTIONABLE"):
            health_class = "actionability_reject"
        elif status == "NOT_ECONOMIC_SIZE":
            health_class = "economic_reject"
        elif status == "DUPLICATE_SUPPRESSED":
            health_class = "duplicate_protection"
        elif status == "CONFIRMED":
            health_class = "execution_success"
        elif status == "SKIPPED":
            health_class = "late_actionability_reject" if "not accepting" in reason else "expected_skip"
        elif status in IN_FLIGHT_STATUSES:
            health_class = "in_flight"
        else:
            health_class = "unknown"

        intent_id = int(intent.get("intent_id") or 0)
        lease_expired = bool(
            status in IN_FLIGHT_STATUSES
            and intent.get("lease_until")
            and int(intent.get("lease_until") or 0) < now
        )
        if health_class == "stale_unresolved" or lease_expired:
            relevance = "needs_attention"
        elif health_class == "in_flight":
            relevance = "still_active"
        elif health_class == "execution_success" and intent_id in active_intent_ids:
            relevance = "still_active"
        elif health_class in {"actionability_reject", "economic_reject", "duplicate_protection"} and epoch in {
            "scheme_e",
            "scheme_g",
        }:
            relevance = "expected_behavior"
        elif epoch == "pre_scheme_e":
            relevance = "historical_only"
        else:
            relevance = "resolved"
        return {
            "execution_epoch": epoch,
            "health_class": health_class,
            "current_relevance": relevance,
            "status": status,
        }

    def build(
        self,
        *,
        current_positions: Iterable[Dict[str, Any]],
        residual_positions: Iterable[Dict[str, Any]],
        managed_positions: Iterable[Dict[str, Any]] = (),
        quarantined_positions: Iterable[Dict[str, Any]] = (),
        equity: Optional[float],
        account_truth: Dict[str, Any],
        account_risk_state: Dict[str, Any],
    ) -> Dict[str, Any]:
        intents = self._load_intents()
        current = [self._canonical_position(row, intents, equity, residual=False) for row in current_positions]
        residual = [self._canonical_position(row, intents, equity, residual=True) for row in residual_positions]
        canonical = current + residual
        observed_tokens = {
            _str(row.get("token_id") or row.get("position_id"))
            for row in canonical
            if _str(row.get("token_id") or row.get("position_id"))
        }
        state_only = []
        dry_run_legacy = []
        historical_stale = []
        runtime_boundary_violations = []
        managed_live_observed_count = 0
        for row in managed_positions:
            if not isinstance(row, dict) or _str(row.get("status")).lower() != "open":
                continue
            if self._is_dry_run_position(row):
                runtime_boundary_violations.append(
                    self._non_live_position_fact(
                        row,
                        equity,
                        provenance_class="runtime_boundary_violation",
                        reason="dry-run position remains in live runtime open_positions and must be quarantined",
                    )
                )
                continue
            if _str(row.get("execution_mode")).lower() not in {"", "live"}:
                historical_stale.append(
                    self._non_live_position_fact(
                        row,
                        equity,
                        provenance_class="historical_stale",
                        reason="non-live historical position is recorded for audit and excluded from live equity",
                    )
                )
                continue
            token = _str(row.get("token_id") or row.get("position_id"))
            if token and token in observed_tokens:
                managed_live_observed_count += 1
            else:
                state_only.append(self._canonical_position(row, intents, equity, residual=False, state_only=True))
        for row in quarantined_positions:
            if not isinstance(row, dict):
                continue
            if self._is_dry_run_position(row) or _str(row.get("quarantine_class")).lower() == "dry_run_legacy":
                dry_run_legacy.append(
                    self._non_live_position_fact(
                        row,
                        equity,
                        provenance_class="dry_run_legacy",
                        reason="quarantined dry-run legacy position; excluded from live runtime and live equity",
                    )
                )
        active_intent_ids = {
            int(row.get("intent_id"))
            for row in canonical
            if row.get("intent_id") not in (None, "")
        }
        now = int(time.time())
        classifications = [self._classify_intent(intent, active_intent_ids, now) for intent in intents]
        by_epoch = Counter(row["execution_epoch"] for row in classifications)
        by_class = Counter(row["health_class"] for row in classifications)
        by_relevance = Counter(row["current_relevance"] for row in classifications)
        scheme_e_rows = [
            (intent, classification)
            for intent, classification in zip(intents, classifications)
            if classification["execution_epoch"] == "scheme_e"
        ]
        scheme_g_rows = [
            (intent, classification)
            for intent, classification in zip(intents, classifications)
            if classification["execution_epoch"] == "scheme_g"
        ]
        pre_scheme_e_rows = [
            (intent, classification)
            for intent, classification in zip(intents, classifications)
            if classification["execution_epoch"] == "pre_scheme_e"
        ]
        objective_small_order_violations = sum(
            1
            for intent, classification in scheme_g_rows
            if classification["status"] == "CONFIRMED"
            and _float(intent.get("economic_min_usdc")) > 0
            and _float(intent.get("amount_usdc")) + 1e-9 < _float(intent.get("economic_min_usdc"))
        )
        high_watermark = _float(account_risk_state.get("high_watermark_usdc"))
        drawdown = account_risk_state.get("drawdown_pct")
        if drawdown is None and equity is not None and high_watermark > 0:
            drawdown = round(max(0.0, (high_watermark - equity) / high_watermark) * 100.0, 2)
        snapshot = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "source": "scheme_i_live_runtime_truth_with_simulation_quarantine",
            "total_equity_usdc": equity,
            "high_watermark_usdc": high_watermark or None,
            "drawdown_pct": drawdown,
            "open_position_count": len(current),
            "large_position_count": sum(1 for row in canonical if row.get("is_large_relative_to_equity")),
            "large_live_position_count": sum(1 for row in canonical if row.get("is_large_relative_to_equity")),
            "state_only_open_position_count": len(state_only),
            "state_only_large_position_count": sum(1 for row in state_only if row.get("is_large_relative_to_equity")),
            "state_only_exposure_usdc": round(
                sum(_float(row.get("canonical_exposure_usdc")) for row in state_only), 2
            ),
            "dry_run_legacy_position_count": len(dry_run_legacy),
            "dry_run_legacy_display_exposure_usdc": round(
                sum(_float(row.get("display_exposure_usdc")) for row in dry_run_legacy), 2
            ),
            "large_dry_run_legacy_count": sum(
                1 for row in dry_run_legacy if row.get("is_large_display_relative_to_equity")
            ),
            "historical_stale_position_count": len(historical_stale),
            "runtime_boundary_violation_count": len(runtime_boundary_violations),
            "managed_state_position_count": sum(
                1
                for row in managed_positions
                if isinstance(row, dict) and _str(row.get("status")).lower() == "open"
            ),
            "managed_live_observed_count": managed_live_observed_count,
            "orphan_position_count": sum(1 for row in canonical if row.get("is_orphan")),
            "orphan_active_position_count": sum(1 for row in current if row.get("is_orphan")),
            "orphan_residual_position_count": sum(1 for row in residual if row.get("is_orphan")),
            "residual_position_count": len(residual),
            "terminal_zero_count": account_truth.get("terminal_zero_count", 0),
            "confirmed_intent_count": sum(1 for row in intents if _str(row.get("status")).upper() == "CONFIRMED"),
            "stale_intent_count": sum(1 for row in classifications if row["health_class"] == "stale_unresolved"),
            "current_attention_count": by_relevance.get("needs_attention", 0) + len(state_only) + len(runtime_boundary_violations),
            "intent_attention_count": by_relevance.get("needs_attention", 0),
            "historical_db_lock_count": sum(
                1 for _, row in pre_scheme_e_rows if row["health_class"] == "transient_db_lock"
            ),
            "new_db_lock_count": sum(
                1
                for _, row in scheme_e_rows + scheme_g_rows
                if row["health_class"] == "transient_db_lock"
            ),
            "historical_late_actionability_count": sum(
                1 for _, row in pre_scheme_e_rows if row["health_class"] == "late_actionability_reject"
            ),
            "scheme_e_actionability_reject_count": sum(
                1 for _, row in scheme_e_rows if row["health_class"] == "actionability_reject"
            ),
            "scheme_g_actionability_reject_count": sum(
                1 for _, row in scheme_g_rows if row["health_class"] == "actionability_reject"
            ),
            "scheme_g_economic_floor_violation_count": objective_small_order_violations,
            "scheme_g_confirmed_without_economic_audit_count": sum(
                1
                for intent, classification in scheme_g_rows
                if classification["status"] == "CONFIRMED" and not intent.get("economic_checked_at")
            ),
        }
        recent_health = []
        for intent, classified in zip(intents[:50], classifications[:50]):
            recent_health.append(
                {
                    "intent_id": intent.get("intent_id"),
                    "market_slug": intent.get("market_slug"),
                    "status": classified["status"],
                    "execution_epoch": classified["execution_epoch"],
                    "health_class": classified["health_class"],
                    "current_relevance": classified["current_relevance"],
                }
            )
        return {
            "version": "scheme_i_v2",
            "read_only": True,
            "snapshot": snapshot,
            "canonical_positions": canonical,
            "current_positions": current,
            "residual_positions": residual,
            "state_only_positions": state_only,
            "dry_run_legacy_positions": dry_run_legacy,
            "historical_stale_positions": historical_stale,
            "runtime_boundary_violations": runtime_boundary_violations,
            "position_groups": {
                "live_exposure": canonical,
                "state_only_reconcile_required": state_only,
                "dry_run_legacy": dry_run_legacy,
                "historical_stale": historical_stale,
                "runtime_boundary_violations": runtime_boundary_violations,
            },
            "execution_health": {
                "by_epoch": dict(by_epoch),
                "by_class": dict(by_class),
                "by_relevance": dict(by_relevance),
                "recent": recent_health,
            },
            "errors": list(self.errors),
        }

    def publish(
        self,
        projection: Dict[str, Any],
        *,
        output_dir: str,
        account_truth: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Serialize publishers so latest/history remain one coherent contract."""
        os.makedirs(output_dir, exist_ok=True)
        lock_path = os.path.join(output_dir, ".publish.lock")
        with open(lock_path, "a+", encoding="utf-8") as lock_handle:
            fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX)
            try:
                return self._publish_under_lock(
                    projection,
                    output_dir=output_dir,
                    account_truth=account_truth,
                )
            finally:
                fcntl.flock(lock_handle.fileno(), fcntl.LOCK_UN)

    def _publish_under_lock(
        self,
        projection: Dict[str, Any],
        *,
        output_dir: str,
        account_truth: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Atomically publish the read-only truth contract without mutating ledgers."""
        os.makedirs(output_dir, exist_ok=True)
        latest_path = os.path.join(output_dir, "latest.json")
        previous = self._read_json(latest_path)
        now_iso = datetime.now(timezone.utc).isoformat()
        snapshot = dict(projection.get("snapshot") or {})
        contract = {
            "version": "scheme_i_account_truth_v2",
            "generated_at": now_iso,
            "source": "account_truth_plane",
            "read_only_projection": True,
            "account": {
                "equity_usdc": snapshot.get("total_equity_usdc"),
                "high_watermark_usdc": snapshot.get("high_watermark_usdc"),
                "drawdown_pct": snapshot.get("drawdown_pct"),
                "cash_usdc": account_truth.get("cash_balance_usdc"),
                "position_value_usdc": account_truth.get("position_value_usdc"),
                "active_market_value_usdc": account_truth.get("active_market_value_usdc"),
                "redeemable_value_usdc": account_truth.get("redeemable_value_usdc"),
                "residual_value_usdc": account_truth.get("residual_value_usdc"),
            },
            "summary": snapshot,
            "canonical_positions": projection.get("canonical_positions", []),
            "state_only_positions": projection.get("state_only_positions", []),
            "dry_run_legacy_positions": projection.get("dry_run_legacy_positions", []),
            "historical_stale_positions": projection.get("historical_stale_positions", []),
            "runtime_boundary_violations": projection.get("runtime_boundary_violations", []),
            "position_groups": projection.get("position_groups", {}),
            "execution_health": projection.get("execution_health", {}),
            "errors": projection.get("errors", []),
        }
        interval_seconds = max(
            60,
            int(float(os.getenv("POLYMARKET_ACCOUNT_TRUTH_HISTORY_INTERVAL_SECONDS", "300"))),
        )
        previous_history_at = _iso_timestamp(previous.get("history_recorded_at"))
        now_ts = _iso_timestamp(now_iso)
        should_append = not previous_history_at or now_ts - previous_history_at >= interval_seconds
        history_recorded_at = now_iso if should_append else previous.get("history_recorded_at")
        contract["history_recorded_at"] = history_recorded_at
        self._atomic_write_json(latest_path, contract)
        history_path = os.path.join(output_dir, f"history-{datetime.now(timezone.utc).strftime('%Y-%m')}.jsonl")
        if should_append:
            compact = {
                "version": contract["version"],
                "generated_at": now_iso,
                "account": contract["account"],
                "summary": snapshot,
                "execution_health": {
                    "by_epoch": (projection.get("execution_health") or {}).get("by_epoch", {}),
                    "by_class": (projection.get("execution_health") or {}).get("by_class", {}),
                    "by_relevance": (projection.get("execution_health") or {}).get("by_relevance", {}),
                },
            }
            with open(history_path, "a", encoding="utf-8") as handle:
                handle.write(json.dumps(compact, ensure_ascii=False, sort_keys=True) + "\n")
            os.chmod(history_path, 0o644)
        return {
            "version": contract["version"],
            "latest_path": latest_path,
            "history_path": history_path,
            "generated_at": now_iso,
            "history_recorded_at": history_recorded_at,
            "fresh": True,
            "published": True,
        }

    def load_published_status(self, output_dir: str, max_age_seconds: int = 300) -> Dict[str, Any]:
        latest_path = os.path.join(output_dir, "latest.json")
        value = self._read_json(latest_path)
        generated_ts = _iso_timestamp(value.get("generated_at"))
        age_seconds = round(max(0.0, time.time() - generated_ts), 1) if generated_ts else None
        return {
            "version": value.get("version"),
            "latest_path": latest_path,
            "generated_at": value.get("generated_at"),
            "age_seconds": age_seconds,
            "fresh": bool(age_seconds is not None and age_seconds <= max_age_seconds),
            "published": bool(value),
        }
