"""
SQLite cache for raw Polymarket API records.

The cache is deliberately record-oriented: it stores raw trades, per-address
activity, and closed positions so the pipeline can fall back to known data when
external APIs are temporarily slow or unavailable.
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import time
from typing import Dict, Iterable, List


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


class PolymarketDataCache:
    """Thread-safe SQLite cache used by the fetcher."""

    GLOBAL_MAX_RECORDS = _env_int("POLYMARKET_CACHE_GLOBAL_MAX_RECORDS", 500000)
    ACTIVITY_MAX_PER_ADDRESS = _env_int("POLYMARKET_CACHE_ACTIVITY_MAX_PER_ADDRESS", 750)
    CLOSED_MAX_PER_ADDRESS = _env_int("POLYMARKET_CACHE_CLOSED_MAX_PER_ADDRESS", 1500)
    ONCHAIN_MAX_RECORDS = _env_int("POLYMARKET_CACHE_ONCHAIN_MAX_RECORDS", 3000000)
    PRUNE_BATCH_SIZE = max(100, _env_int("POLYMARKET_CACHE_PRUNE_BATCH_SIZE", 2000))

    def __init__(self, db_path: str):
        self.db_path = db_path
        self._lock = threading.RLock()
        os.makedirs(os.path.dirname(db_path), exist_ok=True)
        self._init_db()

    @classmethod
    def default(cls) -> "PolymarketDataCache":
        project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        db_path = os.getenv(
            "POLYMARKET_CACHE_DB",
            os.path.join(project_root, "data", "cache", "polymarket_cache.sqlite"),
        )
        return cls(db_path)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30)
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _init_db(self) -> None:
        with self._lock, self._connect() as conn:
            required_tables = {
                "global_trades",
                "activity_trades",
                "closed_positions",
                "onchain_order_fills",
                "onchain_indexer_state",
                "token_market_map",
                "latest_market_prices",
                "latest_asset_prices",
            }
            required_indexes = {
                "idx_global_trades_address_ts",
                "idx_global_trades_ts",
                "idx_activity_trades_address_ts",
                "idx_activity_trades_ts",
                "idx_closed_positions_address_ts",
                "idx_closed_positions_ts",
                "idx_onchain_order_fills_block",
                "idx_onchain_order_fills_asset_ts",
                "idx_onchain_order_fills_trader_ts",
                "idx_onchain_order_fills_maker_ts",
                "idx_onchain_order_fills_taker_ts",
                "idx_onchain_order_fills_ts",
                "idx_latest_market_prices_ts",
                "idx_latest_asset_prices_ts",
            }
            schema_rows = conn.execute(
                "SELECT type, name FROM sqlite_master WHERE type IN ('table', 'index')"
            ).fetchall()
            tables = {name for kind, name in schema_rows if kind == "table"}
            indexes = {name for kind, name in schema_rows if kind == "index"}
            if required_tables.issubset(tables) and required_indexes.issubset(indexes):
                return

            conn.execute("PRAGMA journal_mode=WAL")
            for table in ("global_trades", "activity_trades", "closed_positions"):
                conn.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS {table} (
                        record_id TEXT PRIMARY KEY,
                        address TEXT,
                        timestamp INTEGER,
                        fetched_at INTEGER NOT NULL,
                        payload_json TEXT NOT NULL
                    )
                    """
                )
                conn.execute(
                    f"CREATE INDEX IF NOT EXISTS idx_{table}_address_ts "
                    f"ON {table}(address, timestamp DESC)"
                )
                conn.execute(
                    f"CREATE INDEX IF NOT EXISTS idx_{table}_ts "
                    f"ON {table}(timestamp DESC)"
                )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS onchain_order_fills (
                    record_id TEXT PRIMARY KEY,
                    exchange_address TEXT NOT NULL,
                    block_number INTEGER NOT NULL,
                    log_index INTEGER NOT NULL,
                    transaction_hash TEXT NOT NULL,
                    timestamp INTEGER,
                    order_hash TEXT,
                    maker TEXT,
                    taker TEXT,
                    trader TEXT,
                    side TEXT,
                    asset_id TEXT,
                    maker_asset_id TEXT,
                    taker_asset_id TEXT,
                    maker_amount_filled TEXT,
                    taker_amount_filled TEXT,
                    price REAL,
                    size REAL,
                    usdc_size REAL,
                    fee TEXT,
                    payload_json TEXT NOT NULL
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_onchain_order_fills_block "
                "ON onchain_order_fills(block_number DESC, log_index DESC)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_onchain_order_fills_asset_ts "
                "ON onchain_order_fills(asset_id, timestamp DESC)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_onchain_order_fills_trader_ts "
                "ON onchain_order_fills(trader, timestamp DESC)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_onchain_order_fills_maker_ts "
                "ON onchain_order_fills(maker, timestamp DESC)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_onchain_order_fills_taker_ts "
                "ON onchain_order_fills(taker, timestamp DESC)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_onchain_order_fills_ts "
                "ON onchain_order_fills(timestamp DESC)"
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS onchain_indexer_state (
                    name TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    updated_at INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS token_market_map (
                    asset_id TEXT PRIMARY KEY,
                    market_slug TEXT,
                    market_title TEXT,
                    outcome TEXT,
                    condition_id TEXT,
                    updated_at INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS latest_market_prices (
                    market_slug TEXT NOT NULL,
                    outcome TEXT NOT NULL,
                    price REAL NOT NULL,
                    timestamp INTEGER NOT NULL,
                    fetched_at INTEGER NOT NULL,
                    source TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    PRIMARY KEY (market_slug, outcome)
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS latest_asset_prices (
                    asset_id TEXT PRIMARY KEY,
                    market_slug TEXT,
                    outcome TEXT,
                    price REAL NOT NULL,
                    timestamp INTEGER NOT NULL,
                    fetched_at INTEGER NOT NULL,
                    source TEXT NOT NULL,
                    payload_json TEXT NOT NULL
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_latest_market_prices_ts "
                "ON latest_market_prices(timestamp DESC)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_latest_asset_prices_ts "
                "ON latest_asset_prices(timestamp DESC)"
            )

    @staticmethod
    def _as_int(value) -> int:
        try:
            return int(value or 0)
        except (TypeError, ValueError):
            return 0

    @staticmethod
    def _address(record: Dict) -> str:
        return (record.get("proxyWallet") or record.get("user") or "").lower()

    @staticmethod
    def _record_id(prefix: str, record: Dict, address: str = "") -> str:
        parts = [
            prefix,
            address or PolymarketDataCache._address(record),
            str(record.get("id") or ""),
            str(record.get("transactionHash") or ""),
            str(record.get("timestamp") or ""),
            str(record.get("asset") or ""),
            str(record.get("conditionId") or ""),
            str(record.get("slug") or ""),
            str(record.get("side") or ""),
            str(record.get("size") or ""),
            str(record.get("price") or ""),
            str(record.get("totalBought") or ""),
            str(record.get("realizedPnl") or ""),
        ]
        digest = hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()
        return f"{prefix}:{digest}"

    @staticmethod
    def _market_price_row(record: Dict, source: str, fetched_at: int) -> tuple | None:
        slug = str(record.get("slug") or record.get("market_slug") or "").strip()
        outcome = str(record.get("outcome") or "").strip()
        if not slug or not outcome:
            return None
        try:
            price = float(record.get("price"))
        except (TypeError, ValueError):
            return None
        if price < 0 or price > 1:
            return None
        timestamp = PolymarketDataCache._as_int(record.get("timestamp")) or fetched_at
        payload = {
            "slug": slug,
            "outcome": outcome,
            "price": price,
            "timestamp": timestamp,
            "title": record.get("title") or record.get("market") or record.get("eventTitle") or "",
            "asset": record.get("asset") or record.get("asset_id") or "",
            "transactionHash": record.get("transactionHash") or record.get("transaction_hash") or "",
        }
        return (
            slug,
            outcome,
            price,
            timestamp,
            fetched_at,
            source,
            json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
        )

    @staticmethod
    def _asset_price_row(record: Dict, source: str, fetched_at: int) -> tuple | None:
        asset_id = str(record.get("asset") or record.get("asset_id") or record.get("token_id") or "").strip()
        if not asset_id:
            return None
        try:
            price = float(record.get("price"))
        except (TypeError, ValueError):
            return None
        if price < 0 or price > 1:
            return None
        timestamp = PolymarketDataCache._as_int(record.get("timestamp")) or fetched_at
        payload = {
            "asset_id": asset_id,
            "slug": record.get("slug") or record.get("market_slug") or "",
            "outcome": record.get("outcome") or "",
            "price": price,
            "timestamp": timestamp,
            "title": record.get("title") or record.get("market") or record.get("eventTitle") or "",
            "transactionHash": record.get("transactionHash") or record.get("transaction_hash") or "",
        }
        return (
            asset_id,
            payload["slug"],
            payload["outcome"],
            price,
            timestamp,
            fetched_at,
            source,
            json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
        )

    @staticmethod
    def _normalize_outcome(value: str) -> str:
        return str(value or "").strip().lower()

    def _upsert_latest_market_prices(self, conn: sqlite3.Connection, rows: List[tuple]) -> None:
        if not rows:
            return
        conn.executemany(
            """
            INSERT INTO latest_market_prices(
                market_slug, outcome, price, timestamp, fetched_at, source, payload_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(market_slug, outcome) DO UPDATE SET
                price = excluded.price,
                timestamp = excluded.timestamp,
                fetched_at = excluded.fetched_at,
                source = excluded.source,
                payload_json = excluded.payload_json
            WHERE excluded.timestamp >= latest_market_prices.timestamp
            """,
            rows,
        )

    def _upsert_latest_asset_prices(self, conn: sqlite3.Connection, rows: List[tuple]) -> None:
        if not rows:
            return
        conn.executemany(
            """
            INSERT INTO latest_asset_prices(
                asset_id, market_slug, outcome, price, timestamp, fetched_at, source, payload_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(asset_id) DO UPDATE SET
                market_slug = excluded.market_slug,
                outcome = excluded.outcome,
                price = excluded.price,
                timestamp = excluded.timestamp,
                fetched_at = excluded.fetched_at,
                source = excluded.source,
                payload_json = excluded.payload_json
            WHERE excluded.timestamp >= latest_asset_prices.timestamp
            """,
            rows,
        )

    def _store(self, table: str, prefix: str, records: Iterable[Dict], address: str | None = None) -> int:
        rows = []
        price_rows = []
        asset_price_rows = []
        fetched_at = int(time.time())
        for record in records:
            if not isinstance(record, dict):
                continue
            row_address = (address or self._address(record)).lower()
            timestamp = self._as_int(record.get("timestamp"))
            record_id = self._record_id(prefix, record, row_address)
            rows.append(
                (
                    record_id,
                    row_address,
                    timestamp,
                    fetched_at,
                    json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
                )
            )
            price_row = self._market_price_row(record, table, fetched_at)
            if price_row:
                price_rows.append(price_row)
            asset_price_row = self._asset_price_row(record, table, fetched_at)
            if asset_price_row:
                asset_price_rows.append(asset_price_row)

        if not rows:
            return 0

        with self._lock, self._connect() as conn:
            conn.executemany(
                f"""
                INSERT OR REPLACE INTO {table}
                    (record_id, address, timestamp, fetched_at, payload_json)
                VALUES (?, ?, ?, ?, ?)
                """,
                rows,
            )
            self._upsert_latest_market_prices(conn, price_rows)
            self._upsert_latest_asset_prices(conn, asset_price_rows)
        return len(rows)

    def _query(
        self,
        table: str,
        start_ts: int,
        end_ts: int | None = None,
        address: str | None = None,
        limit: int | None = None,
    ) -> List[Dict]:
        clauses = ["timestamp >= ?"]
        params: List[object] = [start_ts]
        if end_ts is not None:
            clauses.append("timestamp <= ?")
            params.append(end_ts)
        if address:
            clauses.append("address = ?")
            params.append(address.lower())

        sql = f"SELECT payload_json FROM {table} WHERE {' AND '.join(clauses)} ORDER BY timestamp DESC"
        if limit is not None:
            sql += " LIMIT ?"
            params.append(limit)

        with self._lock, self._connect() as conn:
            rows = conn.execute(sql, params).fetchall()

        records = []
        for (payload_json,) in rows:
            try:
                records.append(json.loads(payload_json))
            except json.JSONDecodeError:
                continue
        return records

    def _prune_table(self, table: str, max_records: int) -> int:
        if max_records <= 0:
            return 0
        with self._lock, self._connect() as conn:
            count = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        excess = max(0, count - max_records)
        deleted_total = 0
        while excess > 0:
            batch = min(excess, self.PRUNE_BATCH_SIZE)
            with self._lock, self._connect() as conn:
                deleted = conn.execute(
                    f"""
                    DELETE FROM {table}
                    WHERE record_id IN (
                        SELECT record_id FROM {table}
                        ORDER BY timestamp ASC, fetched_at ASC
                        LIMIT ?
                    )
                    """,
                    (batch,),
                ).rowcount
            if deleted <= 0:
                break
            deleted_total += deleted
            excess -= deleted
            time.sleep(0.02)
        return deleted_total

    def _prune_address(self, table: str, address: str, max_records: int) -> int:
        with self._lock, self._connect() as conn:
            deleted = conn.execute(
                f"""
                DELETE FROM {table}
                WHERE address = ?
                  AND record_id NOT IN (
                    SELECT record_id FROM {table}
                    WHERE address = ?
                    ORDER BY timestamp DESC, fetched_at DESC
                    LIMIT ?
                  )
                """,
                (address.lower(), address.lower(), max_records),
            ).rowcount
        return deleted

    def _prune_onchain(self, max_records: int) -> int:
        if max_records <= 0:
            return 0
        with self._lock, self._connect() as conn:
            count = conn.execute("SELECT COUNT(*) FROM onchain_order_fills").fetchone()[0]
        excess = max(0, count - max_records)
        deleted_total = 0
        while excess > 0:
            batch = min(excess, self.PRUNE_BATCH_SIZE)
            with self._lock, self._connect() as conn:
                deleted = conn.execute(
                    """
                    DELETE FROM onchain_order_fills
                    WHERE record_id IN (
                        SELECT record_id FROM onchain_order_fills
                        ORDER BY block_number ASC, log_index ASC
                        LIMIT ?
                    )
                    """,
                    (batch,),
                ).rowcount
            if deleted <= 0:
                break
            deleted_total += deleted
            excess -= deleted
            time.sleep(0.02)
        return deleted_total

    def table_stats(self, table: str) -> Dict[str, int | None]:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                f"SELECT COUNT(*), MAX(timestamp), MAX(fetched_at) FROM {table}"
            ).fetchone()
        return {
            "count": int(row[0] or 0),
            "max_event_ts": int(row[1]) if row[1] else None,
            "max_fetched_at": int(row[2]) if row[2] else None,
        }

    def stats(self) -> Dict[str, Dict[str, int | None]]:
        stats = {
            table: self.table_stats(table)
            for table in ("global_trades", "activity_trades", "closed_positions")
        }
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT COUNT(*), MAX(timestamp), MAX(block_number) FROM onchain_order_fills"
            ).fetchone()
        stats["onchain_order_fills"] = {
            "count": int(row[0] or 0),
            "max_event_ts": int(row[1]) if row[1] else None,
            "max_block_number": int(row[2]) if row[2] else None,
        }
        return stats

    def get_state(self, name: str, default: str | None = None) -> str | None:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT value FROM onchain_indexer_state WHERE name = ?",
                (name,),
            ).fetchone()
        return row[0] if row else default

    def set_state(self, name: str, value: str) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO onchain_indexer_state(name, value, updated_at)
                VALUES (?, ?, ?)
                """,
                (name, str(value), int(time.time())),
            )

    def summarize_onchain_order_fills(
        self,
        from_block: int,
        to_block: int,
        min_buy_usdc: float = 100.0,
    ) -> Dict[str, object]:
        """Return cached fill volume and newly relevant BUY assets for a block range."""
        lower = max(0, int(from_block))
        upper = max(lower, int(to_block))
        with self._lock, self._connect() as conn:
            fill_count = int(
                conn.execute(
                    """
                    SELECT COUNT(*)
                    FROM onchain_order_fills
                    WHERE block_number BETWEEN ? AND ?
                    """,
                    (lower, upper),
                ).fetchone()[0]
                or 0
            )
            rows = conn.execute(
                """
                SELECT DISTINCT asset_id
                FROM onchain_order_fills
                WHERE block_number BETWEEN ? AND ?
                  AND side = 'BUY'
                  AND usdc_size > ?
                  AND asset_id != ''
                """,
                (lower, upper, float(min_buy_usdc)),
            ).fetchall()
        return {
            "fill_count": fill_count,
            "asset_ids": [str(row[0]) for row in rows if row[0]],
        }

    def upsert_token_map(self, records: Iterable[Dict]) -> int:
        rows = []
        now_ts = int(time.time())
        for record in records:
            asset_id = str(record.get("asset") or record.get("asset_id") or record.get("token_id") or "")
            if not asset_id:
                continue
            rows.append(
                (
                    asset_id,
                    record.get("slug") or record.get("market_slug") or record.get("eventSlug") or "",
                    record.get("title") or record.get("eventTitle") or record.get("market") or "",
                    str(record.get("outcome") or ""),
                    record.get("conditionId") or record.get("condition_id") or "",
                    now_ts,
                )
            )
        if not rows:
            return 0
        with self._lock, self._connect() as conn:
            conn.executemany(
                """
                INSERT OR REPLACE INTO token_market_map(
                    asset_id, market_slug, market_title, outcome, condition_id, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
        return len(rows)

    def get_token_map(self, asset_ids: Iterable[str]) -> Dict[str, Dict]:
        ids = [str(item) for item in asset_ids if item]
        if not ids:
            return {}
        output: Dict[str, Dict] = {}
        with self._lock, self._connect() as conn:
            for idx in range(0, len(ids), 500):
                chunk = ids[idx : idx + 500]
                placeholders = ",".join("?" for _ in chunk)
                rows = conn.execute(
                    f"""
                    SELECT asset_id, market_slug, market_title, outcome, condition_id, updated_at
                    FROM token_market_map
                    WHERE asset_id IN ({placeholders})
                    """,
                    chunk,
                ).fetchall()
                for row in rows:
                    output[row[0]] = {
                        "asset_id": row[0],
                        "market_slug": row[1],
                        "market_title": row[2],
                        "outcome": row[3],
                        "condition_id": row[4],
                        "updated_at": row[5],
                    }
        return output

    def _query_recent_price_fallback(
        self,
        conn: sqlite3.Connection,
        slug: str,
        outcome: str,
        cutoff_ts: int,
    ) -> Dict:
        outcome_key = self._normalize_outcome(outcome)
        for table in ("global_trades", "activity_trades"):
            rows = conn.execute(
                f"""
                SELECT payload_json, timestamp, fetched_at
                FROM {table}
                WHERE timestamp >= ? AND payload_json LIKE ?
                ORDER BY timestamp DESC, fetched_at DESC
                LIMIT 1200
                """,
                (cutoff_ts, f"%{slug}%"),
            ).fetchall()
            for payload_json, timestamp, fetched_at in rows:
                try:
                    payload = json.loads(payload_json)
                except json.JSONDecodeError:
                    continue
                if str(payload.get("slug") or "") != slug:
                    continue
                if self._normalize_outcome(payload.get("outcome") or "") != outcome_key:
                    continue
                try:
                    price = float(payload.get("price"))
                except (TypeError, ValueError):
                    continue
                if price < 0 or price > 1:
                    continue
                return {
                    "market_slug": slug,
                    "outcome": outcome,
                    "price": price,
                    "timestamp": int(timestamp or 0),
                    "fetched_at": int(fetched_at or 0),
                    "source": f"{table}:scan",
                    "payload": payload,
                }
        return {}

    def get_latest_market_price(
        self,
        market_slug: str,
        outcome: str,
        max_age_seconds: int = 1800,
    ) -> Dict:
        slug = str(market_slug or "").strip()
        outcome_key = self._normalize_outcome(outcome)
        if not slug or not outcome_key:
            return {}

        now_ts = int(time.time())
        cutoff_ts = max(0, now_ts - max(0, int(max_age_seconds or 0)))
        with self._lock, self._connect() as conn:
            row = conn.execute(
                """
                SELECT market_slug, outcome, price, timestamp, fetched_at, source, payload_json
                FROM latest_market_prices
                WHERE market_slug = ? AND lower(outcome) = ? AND timestamp >= ?
                ORDER BY timestamp DESC, fetched_at DESC
                LIMIT 1
                """,
                (slug, outcome_key, cutoff_ts),
            ).fetchone()
            if row:
                payload = {}
                try:
                    payload = json.loads(row[6])
                except json.JSONDecodeError:
                    pass
                return {
                    "market_slug": row[0],
                    "outcome": row[1],
                    "price": float(row[2]),
                    "timestamp": int(row[3] or 0),
                    "fetched_at": int(row[4] or 0),
                    "source": row[5],
                    "payload": payload,
                }
            return self._query_recent_price_fallback(conn, slug, outcome, cutoff_ts)

    def get_latest_asset_price(
        self,
        asset_id: str,
        max_age_seconds: int = 1800,
    ) -> Dict:
        asset = str(asset_id or "").strip()
        if not asset:
            return {}
        now_ts = int(time.time())
        cutoff_ts = max(0, now_ts - max(0, int(max_age_seconds or 0)))
        with self._lock, self._connect() as conn:
            row = conn.execute(
                """
                SELECT asset_id, market_slug, outcome, price, timestamp, fetched_at, source, payload_json
                FROM latest_asset_prices
                WHERE asset_id = ? AND timestamp >= ?
                LIMIT 1
                """,
                (asset, cutoff_ts),
            ).fetchone()
            if row:
                payload = {}
                try:
                    payload = json.loads(row[7])
                except json.JSONDecodeError:
                    pass
                return {
                    "asset_id": row[0],
                    "market_slug": row[1],
                    "outcome": row[2],
                    "price": float(row[3]),
                    "timestamp": int(row[4] or 0),
                    "fetched_at": int(row[5] or 0),
                    "source": row[6],
                    "payload": payload,
                }

            rows = conn.execute(
                """
                SELECT payload_json, timestamp, fetched_at
                FROM global_trades
                WHERE timestamp >= ? AND payload_json LIKE ?
                ORDER BY timestamp DESC, fetched_at DESC
                LIMIT 1200
                """,
                (cutoff_ts, f"%{asset}%"),
            ).fetchall()
            for payload_json, timestamp, fetched_at in rows:
                try:
                    payload = json.loads(payload_json)
                except json.JSONDecodeError:
                    continue
                if str(payload.get("asset") or payload.get("asset_id") or "") != asset:
                    continue
                try:
                    price = float(payload.get("price"))
                except (TypeError, ValueError):
                    continue
                if price < 0 or price > 1:
                    continue
                return {
                    "asset_id": asset,
                    "market_slug": payload.get("slug") or payload.get("market_slug") or "",
                    "outcome": payload.get("outcome") or "",
                    "price": price,
                    "timestamp": int(timestamp or 0),
                    "fetched_at": int(fetched_at or 0),
                    "source": "global_trades:asset_scan",
                    "payload": payload,
                }
        return {}

    def store_onchain_order_fills(self, fills: Iterable[Dict]) -> int:
        rows = []
        asset_price_rows = []
        fetched_at = int(time.time())
        for fill in fills:
            if not isinstance(fill, dict):
                continue
            record_id = fill.get("record_id")
            if not record_id:
                continue
            rows.append(
                (
                    record_id,
                    str(fill.get("exchange_address") or "").lower(),
                    self._as_int(fill.get("block_number")),
                    self._as_int(fill.get("log_index")),
                    str(fill.get("transaction_hash") or "").lower(),
                    self._as_int(fill.get("timestamp")),
                    str(fill.get("order_hash") or ""),
                    str(fill.get("maker") or "").lower(),
                    str(fill.get("taker") or "").lower(),
                    str(fill.get("trader") or "").lower(),
                    str(fill.get("side") or ""),
                    str(fill.get("asset_id") or ""),
                    str(fill.get("maker_asset_id") or ""),
                    str(fill.get("taker_asset_id") or ""),
                    str(fill.get("maker_amount_filled") or ""),
                    str(fill.get("taker_amount_filled") or ""),
                    float(fill.get("price") or 0.0),
                    float(fill.get("size") or 0.0),
                    float(fill.get("usdc_size") or 0.0),
                    str(fill.get("fee") or ""),
                    "{}",
                )
            )
            asset_price_row = self._asset_price_row(fill, "onchain_order_fills", fetched_at)
            if asset_price_row:
                asset_price_rows.append(asset_price_row)
        if not rows:
            return 0
        with self._lock, self._connect() as conn:
            conn.executemany(
                """
                INSERT OR REPLACE INTO onchain_order_fills(
                    record_id, exchange_address, block_number, log_index, transaction_hash,
                    timestamp, order_hash, maker, taker, trader, side, asset_id,
                    maker_asset_id, taker_asset_id, maker_amount_filled, taker_amount_filled,
                    price, size, usdc_size, fee, payload_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
            self._upsert_latest_asset_prices(conn, asset_price_rows)
        # Keep the hard retention bound on ingest, using the short-batch
        # deleter so fresh fills are not held behind one monolithic write.
        self._prune_onchain(self.ONCHAIN_MAX_RECORDS)
        return len(rows)

    @staticmethod
    def _opposite_side(side: str) -> str:
        side = (side or "").upper()
        if side == "BUY":
            return "SELL"
        if side == "SELL":
            return "BUY"
        return side or "UNKNOWN"

    @staticmethod
    def _ignored_onchain_actors(exchange_address: str) -> set[str]:
        configured = os.getenv("POLYMARKET_ONCHAIN_EXCHANGE_ADDRESSES", "")
        values = {exchange_address.lower()} if exchange_address else set()
        values.update(item.strip().lower() for item in configured.split(",") if item.strip())
        return values

    @classmethod
    def _onchain_row_to_action(cls, row: sqlite3.Row, actor: str, role: str) -> Dict:
        side = str(row["side"] or "").upper() or "UNKNOWN"
        actor_side = side if role == "maker" else cls._opposite_side(side)
        slug = row["market_slug"] or row["condition_id"] or row["asset_id"] or ""
        title = row["market_title"] or str(slug).replace("-", " ").title()
        timestamp = int(row["timestamp"] or 0)
        tx_hash = str(row["transaction_hash"] or "")
        asset_id = str(row["asset_id"] or "")
        return {
            "id": f"{row['record_id']}:{role}:{actor}",
            "source": "onchain_order_fills",
            "proxyWallet": actor,
            "address": actor,
            "user": actor,
            "timestamp": timestamp,
            "eventSlug": row["market_slug"] or "",
            "slug": slug,
            "title": title,
            "eventTitle": title,
            "outcome": row["outcome"] or asset_id or "Unknown outcome",
            "side": actor_side,
            "type": actor_side,
            "price": float(row["price"] or 0.0),
            "size": float(row["size"] or 0.0),
            "usdcSize": float(row["usdc_size"] or 0.0),
            "asset": asset_id,
            "conditionId": row["condition_id"] or "",
            "transactionHash": tx_hash,
            "maker": str(row["maker"] or ""),
            "taker": str(row["taker"] or ""),
            "onchainRole": role,
            "blockNumber": int(row["block_number"] or 0),
            "logIndex": int(row["log_index"] or 0),
        }

    def get_onchain_actions(
        self,
        start_ts: int,
        end_ts: int | None = None,
        address: str | None = None,
        limit: int | None = None,
        include_taker: bool = True,
        require_market_map: bool = True,
    ) -> List[Dict]:
        clauses = ["f.timestamp >= ?", "f.timestamp IS NOT NULL", "f.usdc_size > 0"]
        params: List[object] = [start_ts]
        if end_ts is not None:
            clauses.append("f.timestamp <= ?")
            params.append(end_ts)
        address = (address or "").lower()
        if address:
            clauses.append("(f.maker = ? OR f.taker = ?)")
            params.extend([address, address])
        if require_market_map:
            clauses.append("COALESCE(m.market_slug, '') != ''")

        sql = f"""
            SELECT
                f.record_id, f.exchange_address, f.block_number, f.log_index,
                f.transaction_hash, f.timestamp, f.order_hash, f.maker, f.taker,
                f.side, f.asset_id, f.maker_asset_id, f.taker_asset_id,
                f.maker_amount_filled, f.taker_amount_filled, f.price, f.size,
                f.usdc_size, f.fee,
                m.market_slug, m.market_title, m.outcome, m.condition_id
            FROM onchain_order_fills f
            LEFT JOIN token_market_map m ON m.asset_id = f.asset_id
            WHERE {' AND '.join(clauses)}
            ORDER BY f.timestamp DESC, f.block_number DESC, f.log_index DESC
        """
        if limit is not None:
            sql += " LIMIT ?"
            params.append(limit)

        with self._lock, self._connect() as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(sql, params).fetchall()

        actions: List[Dict] = []
        for row in rows:
            maker = str(row["maker"] or "").lower()
            taker = str(row["taker"] or "").lower()
            ignored_actors = self._ignored_onchain_actors(str(row["exchange_address"] or ""))
            if address:
                if maker == address and maker not in ignored_actors:
                    actions.append(self._onchain_row_to_action(row, maker, "maker"))
                if include_taker and taker == address and taker != maker and taker not in ignored_actors:
                    actions.append(self._onchain_row_to_action(row, taker, "taker"))
            else:
                if maker and maker not in ignored_actors:
                    actions.append(self._onchain_row_to_action(row, maker, "maker"))
                if include_taker and taker and taker != maker and taker not in ignored_actors:
                    actions.append(self._onchain_row_to_action(row, taker, "taker"))

        actions.sort(key=lambda item: (self._as_int(item.get("timestamp")), self._as_int(item.get("blockNumber")), self._as_int(item.get("logIndex"))), reverse=True)
        return actions[:limit] if limit is not None else actions

    def prune_all(self, vacuum: bool = False) -> Dict[str, int]:
        deleted = {"global_trades": self._prune_table("global_trades", self.GLOBAL_MAX_RECORDS)}
        with self._lock, self._connect() as conn:
            activity_addresses = [
                row[0] for row in conn.execute("SELECT DISTINCT address FROM activity_trades WHERE address != ''")
            ]
            closed_addresses = [
                row[0] for row in conn.execute("SELECT DISTINCT address FROM closed_positions WHERE address != ''")
            ]

        deleted["activity_trades"] = sum(
            self._prune_address("activity_trades", address, self.ACTIVITY_MAX_PER_ADDRESS)
            for address in activity_addresses
        )
        deleted["closed_positions"] = sum(
            self._prune_address("closed_positions", address, self.CLOSED_MAX_PER_ADDRESS)
            for address in closed_addresses
        )
        deleted["onchain_order_fills"] = self._prune_onchain(self.ONCHAIN_MAX_RECORDS)

        if vacuum:
            with self._lock, self._connect() as conn:
                conn.execute("VACUUM")
        return deleted

    def store_global_trades(self, trades: Iterable[Dict]) -> int:
        stored = self._store("global_trades", "global", trades)
        if stored:
            # Maintain the hard cap immediately; pruning now yields between
            # short delete batches instead of holding a long write lock.
            self._prune_table("global_trades", self.GLOBAL_MAX_RECORDS)
        return stored

    def get_global_trades(self, start_ts: int, end_ts: int | None = None, limit: int | None = None) -> List[Dict]:
        return self._query("global_trades", start_ts, end_ts=end_ts, limit=limit)

    def store_activity(self, address: str, records: Iterable[Dict]) -> int:
        stored = self._store("activity_trades", "activity", records, address=address)
        if stored:
            self._prune_address("activity_trades", address, self.ACTIVITY_MAX_PER_ADDRESS)
        return stored

    def get_activity(
        self,
        address: str,
        start_ts: int,
        end_ts: int | None = None,
        limit: int | None = None,
    ) -> List[Dict]:
        return self._query("activity_trades", start_ts, end_ts=end_ts, address=address, limit=limit)

    def store_closed_positions(self, address: str, records: Iterable[Dict]) -> int:
        stored = self._store("closed_positions", "closed", records, address=address)
        if stored:
            self._prune_address("closed_positions", address, self.CLOSED_MAX_PER_ADDRESS)
        return stored

    def get_closed_positions(
        self,
        address: str,
        start_ts: int,
        end_ts: int | None = None,
        limit: int | None = None,
    ) -> List[Dict]:
        return self._query("closed_positions", start_ts, end_ts=end_ts, address=address, limit=limit)

    def counts(self) -> Dict[str, int]:
        with self._lock, self._connect() as conn:
            return {
                table: conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                for table in (
                    "global_trades",
                    "activity_trades",
                    "closed_positions",
                    "onchain_order_fills",
                    "latest_market_prices",
                    "latest_asset_prices",
                )
            }
