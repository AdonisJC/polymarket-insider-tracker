"""Durable market identity, terminal payout, and resolution projection."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import json
import math
import re
import sqlite3
from typing import Any, Mapping, Sequence

from .contracts import iso_utc, stable_id, stable_json, utc_now
from .database import TradingCoreDB


PROJECTION_VERSION = "market-lifecycle-v2"


class MarketIdentityConflict(RuntimeError):
    """A token was observed under two different market identities."""


@dataclass(frozen=True, slots=True)
class TerminalPayout:
    market_id: str
    token_id: str
    payout_rate: float
    resolution_id: str
    resolved_at: str


@dataclass(frozen=True, slots=True)
class ResolutionProjectionReport:
    scanned: int = 0
    applied: int = 0
    duplicate: int = 0
    conflict: int = 0
    rejected: int = 0

    @property
    def healthy(self) -> bool:
        return self.conflict == 0 and self.rejected == 0


class MarketLifecycleStore:
    """Project immutable market events into durable identities and payouts."""

    def __init__(self, db: TradingCoreDB):
        self.db = db

    def register_active_markets(
        self,
        markets: Sequence[Mapping[str, Any]],
        *,
        observed_at: datetime | None = None,
    ) -> int:
        observed_at = observed_at or utc_now()
        timestamp = iso_utc(observed_at)
        registered = 0
        with self.db.transaction() as conn:
            conn.execute("UPDATE market_registry SET active=0 WHERE resolved=0")
            for market in markets:
                market_id = str(market.get("market_id") or "")
                tokens = tuple(str(token) for token in market.get("token_ids") or () if token)
                if not market_id or len(tokens) != 2 or tokens[0] == tokens[1]:
                    continue
                outcomes = tuple(str(value) for value in market.get("outcomes") or ())
                self._upsert_market(
                    conn,
                    market_id=market_id,
                    event_id=str(market.get("event_id") or ""),
                    question=str(market.get("question") or ""),
                    end_date=str(market.get("end_date") or ""),
                    active=True,
                    resolved=False,
                    observed_at=timestamp,
                )
                for index, token_id in enumerate(tokens):
                    self._upsert_token(
                        conn,
                        market_id=market_id,
                        token_id=token_id,
                        outcome_index=index,
                        outcome_label=outcomes[index] if index < len(outcomes) else "",
                    )
                registered += 1
        return registered

    def project_resolutions(
        self,
        *,
        worker_name: str = PROJECTION_VERSION,
        limit: int = 1000,
    ) -> ResolutionProjectionReport:
        counts = {"APPLIED": 0, "DUPLICATE": 0, "CONFLICT": 0, "REJECTED": 0}
        scanned = 0
        with self.db.transaction() as conn:
            cursor_row = conn.execute(
                "SELECT event_rowid FROM market_lifecycle_cursor WHERE worker_name=?",
                (worker_name,),
            ).fetchone()
            cursor = int(cursor_row[0]) if cursor_row else 0
            rows = conn.execute(
                """SELECT rowid,* FROM canonical_event
                     WHERE rowid>? AND event_type='MARKET_RESOLVED'
                     ORDER BY rowid LIMIT ?""",
                (cursor, max(1, int(limit))),
            ).fetchall()
            for row in rows:
                status = self._project_resolution_row(conn, row)
                counts[status] += 1
                scanned += 1
                cursor = int(row["rowid"])
            if rows:
                conn.execute(
                    """INSERT INTO market_lifecycle_cursor(worker_name,event_rowid,updated_at)
                       VALUES(?,?,?) ON CONFLICT(worker_name) DO UPDATE SET
                       event_rowid=excluded.event_rowid,updated_at=excluded.updated_at""",
                    (worker_name, cursor, iso_utc(utc_now())),
                )
        return ResolutionProjectionReport(
            scanned=scanned,
            applied=counts["APPLIED"],
            duplicate=counts["DUPLICATE"],
            conflict=counts["CONFLICT"],
            rejected=counts["REJECTED"],
        )

    def terminal_payouts(self, token_ids: Sequence[str] | None = None) -> dict[str, TerminalPayout]:
        conn = self.db.connect_read_only()
        try:
            if token_ids is None:
                rows = conn.execute(
                    "SELECT * FROM market_terminal_payout ORDER BY token_id"
                ).fetchall()
            else:
                unique = sorted({str(token) for token in token_ids if token})
                if not unique:
                    return {}
                placeholders = ",".join("?" for _ in unique)
                rows = conn.execute(
                    f"SELECT * FROM market_terminal_payout WHERE token_id IN ({placeholders})",
                    unique,
                ).fetchall()
        finally:
            conn.close()
        return {
            str(row["token_id"]): TerminalPayout(
                market_id=str(row["market_id"]),
                token_id=str(row["token_id"]),
                payout_rate=float(row["payout_rate"]),
                resolution_id=str(row["resolution_id"]),
                resolved_at=str(row["resolved_at"]),
            )
            for row in rows
        }

    def condition_tokens(self) -> dict[str, tuple[str, ...]]:
        """Return durable condition identities, including inactive markets."""

        conn = self.db.connect_read_only()
        try:
            rows = conn.execute(
                """SELECT market_id,token_id,outcome_index
                     FROM market_registry_token
                     ORDER BY market_id,outcome_index,token_id"""
            ).fetchall()
        finally:
            conn.close()
        grouped: dict[str, list[str]] = {}
        for row in rows:
            grouped.setdefault(str(row["market_id"]), []).append(str(row["token_id"]))
        return {market_id: tuple(tokens) for market_id, tokens in grouped.items()}

    def blocking_issue_count(self, token_ids: Sequence[str]) -> int:
        unique = sorted({str(token) for token in token_ids if token})
        if not unique:
            return 0
        placeholders = ",".join("?" for _ in unique)
        conn = self.db.connect_read_only()
        try:
            return int(conn.execute(
                f"""SELECT COUNT(DISTINCT r.resolution_id)
                       FROM market_resolution r
                       JOIN market_registry_token t ON t.market_id=r.market_id
                      WHERE r.status IN ('CONFLICT','REJECTED')
                        AND t.token_id IN ({placeholders})
                        AND NOT EXISTS (
                            SELECT 1 FROM market_terminal_payout p
                             WHERE p.market_id=r.market_id AND p.token_id=t.token_id
                        )""",
                unique,
            ).fetchone()[0])
        finally:
            conn.close()

    def _project_resolution_row(self, conn: sqlite3.Connection, row: sqlite3.Row) -> str:
        original_source_event_id = str(row["event_id"])
        existing_source = conn.execute(
            "SELECT status FROM market_resolution WHERE source_event_id=?",
            (original_source_event_id,),
        ).fetchone()
        if existing_source is not None and str(existing_source["status"]) != "REJECTED":
            return "DUPLICATE"

        # A parser upgrade may make a previously rejected immutable source
        # event actionable.  Preserve the rejected attempt and append one
        # versioned projection instead of rewriting history.
        source_event_id = (
            f"{original_source_event_id}#{PROJECTION_VERSION}"
            if existing_source is not None else original_source_event_id
        )
        if source_event_id != original_source_event_id and conn.execute(
            "SELECT 1 FROM market_resolution WHERE source_event_id=?",
            (source_event_id,),
        ).fetchone() is not None:
            return "DUPLICATE"

        try:
            payload = json.loads(str(row["payload_json"]))
        except json.JSONDecodeError:
            payload = {}
        message = payload.get("message") if isinstance(payload, Mapping) else None
        if not isinstance(message, Mapping):
            message = payload if isinstance(payload, Mapping) else {}
        market_id = str(message.get("market") or message.get("condition_id") or row["market_id"] or "")
        assets = tuple(str(token) for token in (
            message.get("assets_ids") or message.get("asset_ids") or message.get("assets")
            or message.get("clob_token_ids") or ()
        ) if token)
        outcomes = tuple(str(value) for value in message.get("outcomes") or ())
        if len(outcomes) != len(assets) or any(not label for label in outcomes):
            registered = {
                str(value["token_id"]): str(value["outcome_label"])
                for value in conn.execute(
                    """SELECT token_id,outcome_label FROM market_registry_token
                         WHERE market_id=? ORDER BY outcome_index""",
                    (market_id,),
                ).fetchall()
            }
            registered_outcomes = tuple(registered.get(token, "") for token in assets)
            if len(registered_outcomes) == len(assets) and all(registered_outcomes):
                outcomes = registered_outcomes
        payout_map = self._payout_map(message, assets, outcomes)
        resolution_id = stable_id(
            "market_resolution",
            {"source_event_id": source_event_id, "market_id": market_id, "payouts": payout_map},
        )
        now = iso_utc(utc_now())
        resolved_at = str(row["event_time"])
        status = "REJECTED"
        conflict_with = ""

        if market_id and len(assets) == 2 and payout_map is not None:
            existing_rows = conn.execute(
                "SELECT token_id,payout_rate,resolution_id FROM market_terminal_payout WHERE market_id=?",
                (market_id,),
            ).fetchall()
            existing = {str(value["token_id"]): float(value["payout_rate"]) for value in existing_rows}
            if existing:
                same = set(existing) == set(payout_map) and all(
                    math.isclose(existing[token], payout_map[token], abs_tol=1e-12)
                    for token in payout_map
                )
                status = "DUPLICATE" if same else "CONFLICT"
                conflict_with = str(existing_rows[0]["resolution_id"])
            else:
                status = "APPLIED"

        conn.execute(
            """INSERT INTO market_resolution(
                   resolution_id,source_event_id,source,market_id,resolved_at,payout_json,
                   status,conflict_with,payload_json,created_at
               ) VALUES(?,?,?,?,?,?,?,?,?,?)""",
            (
                resolution_id,
                source_event_id,
                str(row["source"]),
                market_id,
                resolved_at,
                stable_json(payout_map or {}),
                status,
                conflict_with,
                stable_json({
                    **dict(message),
                    "_projection_version": PROJECTION_VERSION,
                    "_reprocess_of": (
                        original_source_event_id
                        if source_event_id != original_source_event_id else ""
                    ),
                }),
                now,
            ),
        )
        if status == "APPLIED":
            self._upsert_market(
                conn,
                market_id=market_id,
                event_id=str(message.get("event_message", {}).get("id") or "")
                if isinstance(message.get("event_message"), Mapping) else "",
                question=str(message.get("question") or ""),
                end_date="",
                active=False,
                resolved=True,
                observed_at=resolved_at,
            )
            assert payout_map is not None
            for index, token_id in enumerate(assets):
                self._upsert_token(
                    conn,
                    market_id=market_id,
                    token_id=token_id,
                    outcome_index=index,
                    outcome_label=outcomes[index] if index < len(outcomes) else "",
                )
                conn.execute(
                    """INSERT INTO market_terminal_payout(
                           market_id,token_id,payout_rate,resolution_id,resolved_at
                       ) VALUES(?,?,?,?,?)""",
                    (market_id, token_id, payout_map[token_id], resolution_id, resolved_at),
                )
        return status

    @staticmethod
    def _payout_map(
        message: Mapping[str, Any],
        assets: tuple[str, ...],
        outcomes: tuple[str, ...],
    ) -> dict[str, float] | None:
        if len(assets) != 2 or assets[0] == assets[1]:
            return None
        raw = message.get("payouts") or message.get("payout_vector")
        values: list[float] | None = None
        if isinstance(raw, Mapping):
            try:
                values = [float(raw[token]) for token in assets]
            except (KeyError, TypeError, ValueError):
                values = None
        elif isinstance(raw, (list, tuple)) and len(raw) == len(assets):
            try:
                values = [float(value) for value in raw]
            except (TypeError, ValueError):
                values = None
        if values is None:
            winner = str(message.get("winning_asset_id") or "")
            if not winner and message.get("winning_outcome") is not None:
                winning_label = str(message.get("winning_outcome")).strip()
                if outcomes:
                    winner = next(
                        (
                            assets[index] for index, label in enumerate(outcomes)
                            if label.strip().casefold() == winning_label.casefold()
                        ),
                        "",
                    )
                if not winner and outcomes:
                    weighted = MarketLifecycleStore._weighted_outcome_values(
                        winning_label, outcomes,
                    )
                    if weighted is not None:
                        values = weighted
                if values is None and not winner:
                    values = MarketLifecycleStore._equal_split_values(
                        winning_label, len(assets),
                    )
            if values is None:
                if winner not in assets:
                    return None
                values = [1.0 if token == winner else 0.0 for token in assets]
        if any(not math.isfinite(value) or value < 0 or value > 1 for value in values):
            return None
        if not math.isclose(sum(values), 1.0, abs_tol=1e-9):
            return None
        return dict(zip(assets, values))

    @staticmethod
    def _weighted_outcome_values(
        text: str,
        outcomes: tuple[str, ...],
    ) -> list[float] | None:
        """Parse Polymarket's ``Outcome: 0.5, Other: 0.5`` tie form."""

        if len(outcomes) != 2 or not all(label.strip() for label in outcomes):
            return None
        values: list[float] = []
        for label in outcomes:
            pattern = re.compile(
                rf"(?:^|,\s*){re.escape(label.strip())}\s*:\s*"
                r"([0-9]+(?:\.[0-9]+)?|\.[0-9]+)(?=\s*(?:,|$))",
                re.IGNORECASE,
            )
            match = pattern.search(text.strip())
            if match is None:
                return None
            try:
                values.append(float(match.group(1)))
            except ValueError:
                return None
        return values

    @staticmethod
    def _equal_split_values(text: str, outcome_count: int) -> list[float] | None:
        """Accept an unambiguous equal split even when labels are unavailable."""

        if outcome_count < 2:
            return None
        matches = re.findall(
            r"(?:^|,)\s*[^,:]+\s*:\s*"
            r"([0-9]+(?:\.[0-9]+)?|\.[0-9]+)(?=\s*(?:,|$))",
            text.strip(),
        )
        if len(matches) != outcome_count:
            return None
        try:
            values = [float(value) for value in matches]
        except ValueError:
            return None
        expected = 1.0 / outcome_count
        if not all(math.isclose(value, expected, abs_tol=1e-9) for value in values):
            return None
        return values

    @staticmethod
    def _upsert_market(
        conn: sqlite3.Connection,
        *,
        market_id: str,
        event_id: str,
        question: str,
        end_date: str,
        active: bool,
        resolved: bool,
        observed_at: str,
    ) -> None:
        conn.execute(
            """INSERT INTO market_registry(
                   market_id,event_id,question,end_date,active,resolved,first_seen_at,last_seen_at
               ) VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(market_id) DO UPDATE SET
                   event_id=CASE WHEN excluded.event_id<>'' THEN excluded.event_id ELSE market_registry.event_id END,
                   question=CASE WHEN excluded.question<>'' THEN excluded.question ELSE market_registry.question END,
                   end_date=CASE WHEN excluded.end_date<>'' THEN excluded.end_date ELSE market_registry.end_date END,
                   active=CASE WHEN market_registry.resolved=1 OR excluded.resolved=1 THEN 0 ELSE excluded.active END,
                   resolved=MAX(market_registry.resolved,excluded.resolved),
                   last_seen_at=excluded.last_seen_at""",
            (
                market_id,
                event_id,
                question,
                end_date,
                int(active),
                int(resolved),
                observed_at,
                observed_at,
            ),
        )

    @staticmethod
    def _upsert_token(
        conn: sqlite3.Connection,
        *,
        market_id: str,
        token_id: str,
        outcome_index: int,
        outcome_label: str,
    ) -> None:
        existing = conn.execute(
            "SELECT market_id FROM market_registry_token WHERE token_id=?",
            (token_id,),
        ).fetchone()
        if existing is not None and str(existing["market_id"]) != market_id:
            raise MarketIdentityConflict(
                f"token {token_id} belongs to both {existing['market_id']} and {market_id}"
            )
        conn.execute(
            """INSERT INTO market_registry_token(market_id,token_id,outcome_index,outcome_label)
               VALUES(?,?,?,?) ON CONFLICT(market_id,token_id) DO UPDATE SET
               outcome_index=excluded.outcome_index,
               outcome_label=CASE WHEN excluded.outcome_label<>'' THEN excluded.outcome_label
                                  ELSE market_registry_token.outcome_label END""",
            (market_id, token_id, int(outcome_index), outcome_label),
        )
