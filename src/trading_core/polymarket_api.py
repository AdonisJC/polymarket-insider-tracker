"""Primary-source Polymarket adapters with completeness-aware pagination."""

from __future__ import annotations

import csv
from dataclasses import dataclass
from hashlib import sha256
from io import BytesIO, TextIOWrapper
import json
import re
from typing import Any, Mapping, MutableMapping, Sequence
from zipfile import ZipFile

import requests


DATA_API = "https://data-api.polymarket.com"
CLOB_API = "https://clob.polymarket.com"
ADDRESS_RE = re.compile(r"^0x[a-fA-F0-9]{40}$")


class SourceCoverageError(RuntimeError):
    """The source response cannot prove complete, non-repeating coverage."""


@dataclass(frozen=True, slots=True)
class PageCoverage:
    rows: tuple[Mapping[str, Any], ...]
    page_count: int
    requested_page_size: int
    terminal_empty_page: bool
    fingerprints: tuple[str, ...]


class PolymarketDataAPI:
    def __init__(self, session: requests.Session | None = None, timeout: float = 20.0):
        self.session = session or requests.Session()
        self.timeout = timeout

    @staticmethod
    def validate_address(address: str) -> str:
        if not ADDRESS_RE.fullmatch(address):
            raise ValueError("wallet address must be 0x-prefixed with 40 hex characters")
        return address.lower()

    @staticmethod
    def _fingerprint(rows: Sequence[Mapping[str, Any]]) -> str:
        encoded = json.dumps(rows, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
        return sha256(encoded).hexdigest()

    def paginate(
        self,
        path: str,
        *,
        params: Mapping[str, Any],
        page_size: int,
        max_offset: int = 10_000,
    ) -> PageCoverage:
        """Continue until an empty page; a short page is not proof of EOF.

        The API may return fewer rows than requested.  Offset therefore moves
        by the actual row count.  Repeated pages and a full max-offset boundary
        fail closed rather than silently publishing a truncated dataset.
        """

        if page_size <= 0:
            raise ValueError("page_size must be positive")
        offset = 0
        pages = 0
        rows: list[Mapping[str, Any]] = []
        fingerprints: list[str] = []
        seen: set[str] = set()
        while offset <= max_offset:
            query: MutableMapping[str, Any] = dict(params)
            query.update({"limit": page_size, "offset": offset})
            response = self.session.get(f"{DATA_API}{path}", params=query, timeout=self.timeout)
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, list):
                raise SourceCoverageError(f"{path} returned a non-list payload")
            pages += 1
            if not payload:
                return PageCoverage(tuple(rows), pages, page_size, True, tuple(fingerprints))
            if not all(isinstance(row, Mapping) for row in payload):
                raise SourceCoverageError(f"{path} returned a malformed row")
            fingerprint = self._fingerprint(payload)
            if fingerprint in seen:
                raise SourceCoverageError(f"{path} repeated a page at offset {offset}")
            seen.add(fingerprint)
            fingerprints.append(fingerprint)
            rows.extend(payload)
            offset += len(payload)
        raise SourceCoverageError(f"{path} reached offset limit without an empty terminal page")

    def positions(self, address: str) -> PageCoverage:
        return self.paginate("/positions", params={"user": self.validate_address(address)}, page_size=500)

    def closed_positions(self, address: str) -> PageCoverage:
        return self.paginate("/closed-positions", params={"user": self.validate_address(address)}, page_size=50)

    def activity(self, address: str) -> PageCoverage:
        return self.paginate("/activity", params={"user": self.validate_address(address)}, page_size=500)

    def accounting_snapshot(self, address: str) -> dict[str, list[dict[str, str]]]:
        response = self.session.get(
            f"{DATA_API}/v1/accounting/snapshot",
            params={"user": self.validate_address(address)},
            timeout=self.timeout,
        )
        response.raise_for_status()
        try:
            archive = ZipFile(BytesIO(response.content))
        except Exception as exc:
            raise SourceCoverageError("accounting snapshot is not a valid ZIP") from exc
        expected = {"positions.csv", "equity.csv"}
        names = set(archive.namelist())
        if not expected.issubset(names):
            raise SourceCoverageError(f"accounting snapshot missing files: {sorted(expected - names)}")
        result: dict[str, list[dict[str, str]]] = {}
        with archive:
            for name in sorted(expected):
                with archive.open(name) as raw:
                    wrapper = TextIOWrapper(raw, encoding="utf-8-sig", newline="")
                    result[name] = [dict(row) for row in csv.DictReader(wrapper)]
        return result


class PolymarketCLOBAPI:
    def __init__(self, session: requests.Session | None = None, timeout: float = 10.0):
        self.session = session or requests.Session()
        self.timeout = timeout

    def order_book(self, token_id: str) -> dict[str, Any]:
        if not token_id:
            raise ValueError("token_id is required")
        response = self.session.get(f"{CLOB_API}/book", params={"token_id": token_id}, timeout=self.timeout)
        if getattr(response, "status_code", None) == 404:
            raise SourceCoverageError("CLOB book is unavailable for this token")
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, Mapping):
            raise SourceCoverageError("CLOB book returned a malformed payload")
        bids = self._levels(payload.get("bids"))
        asks = self._levels(payload.get("asks"))
        if not bids or not asks:
            raise SourceCoverageError("CLOB book is missing executable two-sided depth")
        return {"token_id": token_id, "bids": bids, "asks": asks, "raw": dict(payload)}

    def market(self, condition_id: str) -> dict[str, Any]:
        """Return one official CLOB market record by condition ID."""

        if not condition_id:
            raise ValueError("condition_id is required")
        return self._market_payload(f"/markets/{condition_id}")

    def market_by_token(self, token_id: str) -> dict[str, Any]:
        """Return the official CLOB market record containing ``token_id``."""

        if not token_id:
            raise ValueError("token_id is required")
        return self._market_payload(f"/markets-by-token/{token_id}")

    def _market_payload(self, path: str) -> dict[str, Any]:
        response = self.session.get(f"{CLOB_API}{path}", timeout=self.timeout)
        if getattr(response, "status_code", None) == 404:
            raise SourceCoverageError("CLOB market is unavailable")
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, Mapping):
            raise SourceCoverageError("CLOB market returned a malformed payload")
        return dict(payload)

    @staticmethod
    def _levels(value: Any) -> tuple[dict[str, float], ...]:
        if not isinstance(value, list):
            return ()
        result = []
        for row in value:
            if not isinstance(row, Mapping):
                continue
            try:
                price = float(row.get("price"))
                size = float(row.get("size"))
            except (TypeError, ValueError):
                continue
            if 0 < price < 1 and size > 0:
                result.append({"price": price, "shares": size})
        return tuple(result)
