"""Read-only CLOB transport health projected from persisted shard watermarks.

The market stream remains the owner of connection state.  This module maps
that state back to subscribed tokens without treating the aggregate watermark
as proof that every token has a usable order-book snapshot.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
import json
from pathlib import Path
from typing import Iterable

from .clob_stream import token_membership_id, token_shard_index
from .contracts import iso_utc, parse_utc, stable_id, utc_now
from .database import TradingCoreDB


@dataclass(frozen=True, slots=True)
class TokenTransportHealth:
    token_id: str
    transport_healthy: bool
    gap_open: bool
    connection_epoch: str = ""
    shard_index: int | None = None
    reason: str = ""


class CLOBFeedHealth:
    """Map current CLOB shard watermarks to individual subscribed tokens."""

    def __init__(
        self,
        db: TradingCoreDB,
        token_file: str | Path,
        *,
        shard_size: int,
        stale_seconds: int,
    ) -> None:
        self.db = db
        self.token_file = Path(token_file)
        self.shard_size = max(1, int(shard_size))
        self.stale_seconds = max(1, int(stale_seconds))

    def _tokens(self) -> tuple[str, ...]:
        if not self.token_file.exists():
            return ()
        values = (
            line.strip()
            for line in self.token_file.read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.lstrip().startswith("#")
        )
        return tuple(dict.fromkeys(values))

    @staticmethod
    def _failed(tokens: Iterable[str], reason: str) -> dict[str, TokenTransportHealth]:
        return {
            token: TokenTransportHealth(token, False, True, reason=reason)
            for token in tokens
        }

    def snapshot(
        self,
        wanted_tokens: Iterable[str],
        *,
        now: datetime | None = None,
    ) -> dict[str, TokenTransportHealth]:
        wanted = tuple(dict.fromkeys(str(token) for token in wanted_tokens if token))
        if not wanted:
            return {}
        subscribed = self._tokens()
        if not subscribed:
            return self._failed(wanted, "CLOB token subscription file is missing or empty")

        conn = self.db.connect()
        try:
            aggregate = conn.execute(
                """SELECT cursor,details_json FROM source_watermark
                      WHERE source='clob_market_ws' AND stream='market'"""
            ).fetchone()
            if aggregate is None or not str(aggregate["cursor"]):
                return self._failed(wanted, "CLOB aggregate watermark has no active generation")
            generation = str(aggregate["cursor"])
            try:
                aggregate_details = json.loads(str(aggregate["details_json"] or "{}"))
                shard_count = int(aggregate_details["shard_count"])
                if shard_count < 1:
                    raise ValueError
            except (KeyError, TypeError, ValueError, json.JSONDecodeError):
                return self._failed(wanted, "CLOB aggregate shard contract is malformed")
            rows = conn.execute(
                """SELECT stream,covered_from,complete,checked_at,details_json
                     FROM source_watermark
                     WHERE source='clob_market_ws' AND stream LIKE ?""",
                (f"market:{generation}:%",),
            ).fetchall()
        finally:
            conn.close()

        shard_rows: dict[int, tuple[object, dict]] = {}
        for row in rows:
            try:
                details = json.loads(str(row["details_json"] or "{}"))
                index = int(details.get("shard", str(row["stream"]).rsplit(":", 1)[-1]))
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
            shard_rows[index] = (row, details)

        checked_now = now or utc_now()
        stale_before = checked_now - timedelta(seconds=self.stale_seconds)
        modern_membership = any(
            bool(details.get("membership_token_ids"))
            for _, details in shard_rows.values()
        )
        legacy_generation = stable_id(
            "clob_subscription",
            {"tokens": sorted(subscribed), "shard_size": self.shard_size},
        )[-12:]
        legacy_positions = {token: index for index, token in enumerate(subscribed)}
        result: dict[str, TokenTransportHealth] = {}
        for token in wanted:
            if token not in subscribed:
                result[token] = TokenTransportHealth(
                    token, False, True, reason="token is absent from current CLOB subscription",
                )
                continue
            if modern_membership:
                shard_index = token_shard_index(token, shard_count)
            else:
                if generation != legacy_generation:
                    result[token] = TokenTransportHealth(
                        token, False, True,
                        reason="CLOB subscription generation does not match token file",
                    )
                    continue
                shard_index = legacy_positions[token] // self.shard_size
            shard_state = shard_rows.get(shard_index)
            if shard_state is None:
                result[token] = TokenTransportHealth(
                    token, False, True, shard_index=shard_index,
                    reason="token shard has no watermark",
                )
                continue
            row, details = shard_state
            membership_ids = details.get("membership_token_ids") or []
            membership_matches = (
                not modern_membership
                or (
                    isinstance(membership_ids, list)
                    and token_membership_id(token) in {str(value) for value in membership_ids}
                )
            )
            try:
                checked_at = parse_utc(str(row["checked_at"]))
                complete = bool(int(row["complete"]))
                overrides = details.get("token_epoch_overrides") or {}
                epoch_raw = overrides.get(token) if isinstance(overrides, dict) else None
                epoch = iso_utc(parse_utc(str(epoch_raw or row["covered_from"])))
            except (TypeError, ValueError):
                result[token] = TokenTransportHealth(
                    token, False, True, shard_index=shard_index,
                    reason="token shard watermark is malformed",
                )
                continue
            fresh = checked_at >= stale_before
            healthy = complete and fresh and membership_matches
            reason = ""
            if not complete:
                reason = "token shard reports an open CLOB gap"
            elif not fresh:
                reason = "token shard watermark is stale"
            elif not membership_matches:
                reason = "token shard membership has not applied the current token file"
            result[token] = TokenTransportHealth(
                token, healthy, not healthy, connection_epoch=epoch,
                shard_index=shard_index, reason=reason,
            )
        return result
