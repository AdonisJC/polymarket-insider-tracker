"""Durable, event-driven Polymarket market-maker worker."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import logging
import math
import os
from pathlib import Path
import signal
import time
from typing import Any, Mapping, Sequence

from .book_builder import LiveOrderBookManager, OrderBook
from .config import CoreConfig
from .contracts import ExecutionMode, iso_utc, parse_utc, stable_id, utc_now
from .database import TradingCoreDB
from .event_store import _row_to_event
from .maker_gate import MakerLiveGate
from .maker_store import MakerStore
from .market_maker import MarketMakerStrategy, estimate_sigma
from .polymarket_api import PolymarketCLOBAPI
from .venues import PyClobVenue, ShadowVenue


LOGGER = logging.getLogger(__name__)
_REST_RECONCILE_INTERVAL = 60.0


@dataclass(frozen=True, slots=True)
class TargetMarket:
    market_id: str
    token_ids: tuple[str, str]
    liquidity_usdc: float
    end_date: str
    reward_pool_usdc: float
    min_incentive_size: float
    max_incentive_spread: float


@dataclass(slots=True)
class MakerCycleResult:
    timestamp: str
    tokens_evaluated: int
    orders_submitted: int
    orders_canceled: int
    resting_count: int
    errors: int
    inventory_total_usdc: float
    details: list[dict[str, Any]]
    fills_recorded: int = 0
    gate_status: str = "shadow"
    metrics: dict[str, Any] | None = None


class MarketMakerWorker:
    """One durable lifecycle for shadow and live maker orders."""

    def __init__(
        self,
        config: CoreConfig,
        venue: ShadowVenue | PyClobVenue,
        *,
        db: TradingCoreDB | None = None,
        book_manager: LiveOrderBookManager | None = None,
        token_file: str | Path | None = None,
        catalog_file: str | Path | None = None,
        rest_reconcile_interval: float = _REST_RECONCILE_INTERVAL,
        state_file: str | Path | None = None,
    ):
        self.config = config
        self.venue = venue
        self.db = db or TradingCoreDB(config.core_db_path)
        self.db.migrate()
        self.store = MakerStore(self.db)
        self.gate = MakerLiveGate(
            self.db, config.maker_strategy_version,
            max_arm_ttl_seconds=config.live_arm_max_ttl_seconds,
        )
        self.book_manager = book_manager or LiveOrderBookManager()
        self.token_file = Path(token_file or os.getenv("POLYMARKET_CORE_TOKEN_FILE", "data/runtime/active-token-ids.txt"))
        self.catalog_file = Path(catalog_file or config.maker_market_catalog_path)
        self.strategy = MarketMakerStrategy(
            gamma=config.maker_gamma,
            min_spread=config.maker_min_spread,
            max_spread=config.maker_max_spread,
            order_size_usdc=config.maker_order_size_usdc,
            max_inventory_usdc=config.maker_max_inventory_usdc,
        )
        self.rest_reconcile_interval = max(5.0, rest_reconcile_interval)
        self._clob_api = PolymarketCLOBAPI()
        self._last_rest_reconcile = 0.0
        self._state_file = Path(state_file or os.getenv("POLYMARKET_CORE_MAKER_STATE", "data/runtime/maker-state.json"))
        self._running = False
        self._worker_name = f"maker:{config.mode.value}:{config.maker_strategy_version}"
        self._trade_history: dict[str, list[tuple[float, str, float]]] = {}
        self._hydrated = False

    def _load_targets(self) -> list[TargetMarket]:
        if not self.catalog_file.exists():
            return []
        try:
            payload = json.loads(self.catalog_file.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return []
        now = utc_now()
        conn = self.db.connect()
        try:
            inventory_tokens = {
                str(row[0]) for row in conn.execute(
                    "SELECT token_id FROM maker_inventory WHERE mode=? AND ABS(shares)>1e-9",
                    (self.config.mode.value,),
                )
            }
        finally:
            conn.close()
        candidates: list[TargetMarket] = []
        for row in payload.get("markets", []):
            tokens = tuple(str(v) for v in row.get("token_ids", []) if v)
            if len(tokens) != 2:
                continue
            liquidity = float(row.get("liquidity_usdc") or 0)
            if liquidity < self.config.maker_min_market_liquidity_usdc:
                continue
            end_date = str(row.get("end_date") or "")
            try:
                end = datetime.fromisoformat(end_date.replace("Z", "+00:00"))
                if end.tzinfo is None:
                    end = end.replace(tzinfo=timezone.utc)
                if (
                    (end - now).total_seconds() < self.config.maker_min_time_to_resolution_seconds
                    and not inventory_tokens.intersection(tokens)
                ):
                    continue
            except ValueError:
                continue
            candidates.append(TargetMarket(
                str(row.get("market_id") or ""), (tokens[0], tokens[1]), liquidity,
                end_date, float(row.get("reward_pool_usdc") or 0),
                float(row.get("min_incentive_size") or 0),
                float(row.get("max_incentive_spread") or 0),
            ))
        candidates.sort(key=lambda m: (
            0 if inventory_tokens.intersection(m.token_ids) else 1,
            -m.reward_pool_usdc, -m.liquidity_usdc, m.market_id,
        ))
        return candidates[: self.config.maker_max_markets]

    def _reconcile_books(self, tokens: Sequence[str]) -> None:
        now = time.monotonic()
        if now - self._last_rest_reconcile < self.rest_reconcile_interval:
            return
        needed = [
            token_id for token_id in tokens
            if (book := self.book_manager.book(token_id)) is None or not book.is_two_sided()
        ]
        if not needed:
            self._last_rest_reconcile = time.monotonic()
            return

        def fetch(token_id: str):
            return token_id, PolymarketCLOBAPI(timeout=10).order_book(token_id)

        with ThreadPoolExecutor(max_workers=min(6, max(1, len(needed)))) as pool:
            futures = {pool.submit(fetch, token_id): token_id for token_id in needed}
            results = []
            for future in as_completed(futures):
                try:
                    results.append(future.result())
                except Exception as exc:
                    LOGGER.warning("book reconcile failed for %s: %s", futures[future][:16], exc)
        for token_id, data in results:
            try:
                self.book_manager.reconcile_from_rest(token_id, list(data["bids"]), list(data["asks"]))
                raw = data.get("raw", {})
                book = self.book_manager.book(token_id)
                if book is not None:
                    try:
                        tick = float(raw.get("tick_size") or raw.get("minimum_tick_size") or book.tick_size)
                        if tick in {0.1, 0.01, 0.001, 0.0001}:
                            book.tick_size = tick
                    except (TypeError, ValueError):
                        pass
            except Exception as exc:
                LOGGER.warning("book reconcile failed for %s: %s", token_id[:16], exc)
        self._last_rest_reconcile = time.monotonic()

    def _hydrate_recent_events(self, allowed_tokens: set[str]) -> None:
        if self._hydrated or not allowed_tokens:
            return
        self._hydrated = True
        placeholders = ",".join("?" for _ in allowed_tokens)
        since = iso_utc(utc_now() - timedelta(minutes=90))
        conn = self.db.connect()
        try:
            rows = conn.execute(
                f"""SELECT rowid,* FROM canonical_event
                     WHERE source='clob_market_ws' AND available_at>=?
                       AND token_id IN ({placeholders})
                       AND (event_type='BOOK_SNAPSHOT' OR event_type LIKE 'BOOK_DELTA:%'
                            OR event_type IN ('BEST_BID_ASK','TICK_SIZE_CHANGE','CLOB_TRADE'))
                     ORDER BY rowid LIMIT 200000""",
                (since, *sorted(allowed_tokens)),
            ).fetchall()
        finally:
            conn.close()
        for row in rows:
            event = _row_to_event(row)
            if event.event_type == "CLOB_TRADE" and event.price is not None:
                history = self._trade_history.setdefault(event.token_id, [])
                history.append((float(event.price), event.economic_side, float(event.notional_usdc)))
                del history[:-50]
            self.book_manager.apply_event(event)

    def _market_feed_healthy(self) -> bool:
        if not self.config.maker_require_ws:
            return True
        conn = self.db.connect()
        try:
            row = conn.execute(
                """SELECT complete,checked_at FROM source_watermark
                     WHERE source='clob_market_ws' AND stream='market'"""
            ).fetchone()
        finally:
            conn.close()
        healthy = bool(
            row is not None
            and int(row["complete"])
            and parse_utc(str(row["checked_at"])) >= utc_now() - timedelta(seconds=90)
        )
        if healthy:
            checked_at = str(row["checked_at"])
            for token_id in self.book_manager.all_tokens():
                book = self.book_manager.book(token_id)
                if book is not None and book.is_two_sided():
                    book.last_update_ts = checked_at
        return healthy

    def _consume_market_events(self, allowed_tokens: set[str]) -> int:
        cursor = self.store.cursor(self._worker_name)
        conn = self.db.connect()
        try:
            if cursor < 0:
                latest = conn.execute("SELECT COALESCE(MAX(rowid),0) FROM canonical_event").fetchone()[0]
                self.store.set_cursor(self._worker_name, int(latest))
                return 0
            rows = conn.execute(
                """SELECT rowid,* FROM canonical_event
                     WHERE rowid>? AND source='clob_market_ws'
                     ORDER BY rowid LIMIT 10000""",
                (cursor,),
            ).fetchall()
        finally:
            conn.close()
        fills = 0
        last = cursor
        for row in rows:
            last = int(row["rowid"])
            event = _row_to_event(row)
            if event.token_id not in allowed_tokens:
                continue
            if event.event_type == "CLOB_TRADE" and self.config.mode is ExecutionMode.SHADOW:
                fills += self._apply_shadow_trade(event)
            if event.event_type == "CLOB_TRADE" and event.price is not None:
                history = self._trade_history.setdefault(event.token_id, [])
                history.append((float(event.price), event.economic_side, float(event.notional_usdc)))
                del history[:-50]
            self.book_manager.apply_event(event)
        if rows:
            self.store.set_cursor(self._worker_name, last)
        return fills

    def _apply_shadow_trade(self, event) -> int:
        if event.price is None or event.shares <= 0:
            return 0
        recorded = 0
        for order in self.store.active_orders(event.token_id):
            if order["mode"] != "shadow" or parse_utc(str(order["created_at"])) >= event.available_at:
                continue
            side = str(order["side"])
            price = float(order["price"])
            compatible = (
                side == "BUY" and event.economic_side in {"", "SELL"} and event.price <= price + 1e-12
            ) or (
                side == "SELL" and event.economic_side in {"", "BUY"} and event.price >= price - 1e-12
            )
            if not compatible:
                continue
            trade_size = float(event.shares)
            queue = float(order["queue_ahead"])
            strictly_through = (side == "BUY" and event.price < price) or (side == "SELL" and event.price > price)
            if not strictly_through and queue > 0:
                consumed = min(queue, trade_size)
                queue -= consumed
                trade_size -= consumed
                with self.db.transaction() as conn:
                    conn.execute("UPDATE maker_order SET queue_ahead=? WHERE order_id=?", (queue, order["order_id"]))
            if strictly_through:
                trade_size = max(trade_size, float(order["size"]) - float(order["filled_size"]))
            fill_id = self.store.record_fill(
                str(order["order_id"]), fill_size=trade_size, fill_price=price,
                occurred_at=event.available_at, source_event_id=event.event_id,
                metadata={"model": "trade-through-queue-v1", "market_trade_price": event.price},
            )
            recorded += int(fill_id is not None)
        return recorded

    @staticmethod
    def _is_fresh(book: OrderBook, max_age: int) -> bool:
        if not book.last_update_ts:
            return False
        try:
            return (utc_now() - parse_utc(book.last_update_ts)).total_seconds() <= max_age
        except ValueError:
            return False

    def _book_eligible(self, book: OrderBook | None) -> bool:
        if book is None or not book.is_two_sided() or not self._is_fresh(book, self.config.maker_book_stale_seconds):
            return False
        mid = book.mid_price()
        if not self.config.maker_min_probability <= mid <= 1.0 - self.config.maker_min_probability:
            return False
        return min(book.depth_usdc("BUY"), book.depth_usdc("SELL")) >= self.config.maker_min_book_depth_usdc

    def _market_state(self, token_id: str) -> tuple[list[float], float, float]:
        rows = self._trade_history.get(token_id, [])
        prices = [row[0] for row in rows]
        buy = sum(row[2] for row in rows if row[1] == "BUY")
        sell = sum(row[2] for row in rows if row[1] == "SELL")
        toxicity = abs(buy - sell) / (buy + sell) if buy + sell > 0 else 0.0
        # Cold-start conservatism belongs in the explicit spread and toxicity
        # terms. A low k would mechanically produce unusably wide 10c quotes.
        arrival_sensitivity = max(80.0, min(300.0, 80.0 + 4.0 * len(rows)))
        return prices, toxicity, arrival_sensitivity

    def _queue_at_price(self, book: OrderBook, side: str, price: float) -> float:
        levels = book.bids if side == "BUY" else book.asks
        return sum(level.size for level in levels if abs(level.price - price) <= book.tick_size / 2) * self.config.maker_shadow_queue_fraction

    def _cancel_orders(self, token_id: str) -> tuple[int, int]:
        canceled = errors = 0
        for order in self.store.active_orders(token_id):
            ok = self._cancel_one(order)
            canceled += int(ok)
            errors += int(not ok)
        return canceled, errors

    def _cancel_one(self, order: Mapping[str, Any]) -> bool:
        try:
            self.store.transition(str(order["order_id"]), "CANCEL_PENDING", "requote requested")
            response = self.venue.cancel_order(str(order["exchange_order_id"] or order["client_order_id"]))
            self.store.transition(
                str(order["order_id"]), "CANCELED", "venue cancel acknowledged", details=dict(response)
            )
            return True
        except Exception as exc:
            try:
                self.store.transition(str(order["order_id"]), "ACK_UNKNOWN", "cancel outcome unknown", error=str(exc))
            except Exception:
                pass
            return False

    def _reconcile_existing_quotes(
        self,
        token_id: str,
        desired: Sequence[tuple[str, float, float]],
        tick: float,
    ) -> tuple[set[str], int, int]:
        kept: set[str] = set()
        canceled = errors = 0
        by_side = {side: (price, size) for side, price, size in desired if size > 0}
        for order in self.store.active_orders(token_id):
            side = str(order["side"])
            target = by_side.get(side)
            unchanged = (
                target is not None
                and str(order["status"]) in {"RESTING", "PARTIAL"}
                and abs(float(order["price"]) - target[0]) <= tick / 2
                and abs(float(order["size"]) - target[1]) <= max(0.01, target[1] * 0.001)
            )
            if unchanged and side not in kept:
                kept.add(side)
                continue
            ok = self._cancel_one(order)
            canceled += int(ok)
            errors += int(not ok)
        return kept, canceled, errors

    def _cancel_orphan_orders(self, allowed_tokens: set[str]) -> tuple[int, int]:
        canceled = errors = 0
        for order in self.store.active_orders():
            if str(order["token_id"]) in allowed_tokens:
                continue
            one, failed = self._cancel_orders(str(order["token_id"]))
            canceled += one
            errors += failed
        return canceled, errors

    @staticmethod
    def _order_risk(order: Mapping[str, Any]) -> float:
        remaining = max(0.0, float(order["size"]) - float(order["filled_size"]))
        price = float(order["price"])
        return (price if str(order["side"]) == "BUY" else 1.0 - price) * remaining

    def _trim_order_exposure(self, token_priority: Sequence[str]) -> tuple[float, int, int]:
        priority = {token: index for index, token in enumerate(token_priority)}
        orders = sorted(
            self.store.active_orders(),
            key=lambda row: (priority.get(str(row["token_id"]), len(priority)), str(row["side"])),
        )
        kept_risk = 0.0
        canceled = errors = 0
        for order in orders:
            risk = self._order_risk(order)
            if kept_risk + risk <= self.config.maker_max_total_exposure_usdc + 1e-9:
                kept_risk += risk
                continue
            ok = self._cancel_one(order)
            canceled += int(ok)
            errors += int(not ok)
        return kept_risk, canceled, errors

    def _submit(self, market: TargetMarket, token_id: str, complement: str, side: str, price: float, size: float, book: OrderBook) -> tuple[bool, str]:
        notional = price * size
        arm_id = ""
        if self.config.mode is ExecutionMode.LIVE:
            inventory = self.store.inventory(ExecutionMode.LIVE, token_id)
            if side == "SELL":
                size = min(size, max(0.0, inventory.shares))
                notional = price * size
                if size < 1.0 or notional < self.config.clob_min_order_usdc:
                    return False, "insufficient confirmed maker inventory"
            decision = self.gate.evaluate(notional)
            if not decision.allowed:
                return False, decision.reason
            arm_id = decision.arm_id
        client_order_id = stable_id(
            "maker_client", {"market": market.market_id, "token": token_id, "side": side, "price": price, "cycle": iso_utc(utc_now())}
        )
        order_id = self.store.create_order(
            client_order_id=client_order_id, mode=self.config.mode,
            strategy_version=self.config.maker_strategy_version, market_id=market.market_id,
            token_id=token_id, complement_token_id=complement, side=side, price=price,
            size=size, queue_ahead=self._queue_at_price(book, side, price),
            metadata={"post_only": True, "arm_id": arm_id},
        )
        try:
            if arm_id:
                self.gate.consume(arm_id, notional)
            response = self.venue.submit_limit(
                token_id=token_id, side=side, price=price, size=size,
                post_only=True, attempt_id=client_order_id,
            )
            exchange_id = str(response.get("order_id") or response.get("orderID") or response.get("id") or "")
            raw = str(response.get("status") or "").upper()
            if raw in {"LIVE", "RESTING"} and exchange_id:
                self.store.transition(order_id, "RESTING", "venue accepted post-only order", exchange_order_id=exchange_id, details=dict(response))
                return True, "ok"
            self.store.transition(order_id, "REJECTED", "venue rejected order", error=str(response), details=dict(response))
            return False, str(response.get("errorMsg") or raw or "rejected")
        except Exception as exc:
            self.store.transition(order_id, "ACK_UNKNOWN", "submission outcome unknown", error=str(exc))
            try:
                self.venue.cancel_all(token_id)
            except Exception:
                pass
            return False, str(exc)

    def _kill_switch(self, reason: str) -> None:
        orders = self.store.active_orders()
        try:
            response = self.venue.cancel_all()
        except Exception as exc:
            for order in orders:
                try:
                    self.store.transition(
                        str(order["order_id"]), "ACK_UNKNOWN", reason,
                        error=f"cancel-all failed: {exc}",
                    )
                except Exception:
                    pass
            raise
        for order in orders:
            try:
                self.store.transition(
                    str(order["order_id"]), "CANCELED", reason, details=dict(response),
                )
            except Exception:
                pass

    def run_once(self) -> MakerCycleResult:
        now = utc_now()
        targets = self._load_targets()
        tokens = [token for market in targets for token in market.token_ids]
        if not targets:
            canceled = errors = 0
            for token in {str(row["token_id"]) for row in self.store.active_orders()}:
                one, failed = self._cancel_orders(token)
                canceled += one
                errors += failed
            return MakerCycleResult(
                iso_utc(now), 0, 0, canceled, len(self.store.active_orders()),
                errors + 1, 0.0,
                [{"reason": "market catalog missing or no eligible markets; all known orders canceled"}],
                gate_status="blocked",
            )
        self._hydrate_recent_events(set(tokens))
        self._reconcile_books(tokens)
        fills = self._consume_market_events(set(tokens))
        if not self._market_feed_healthy():
            canceled, failed = self._cancel_orphan_orders(set())
            return MakerCycleResult(
                iso_utc(now), len(tokens), 0, canceled, len(self.store.active_orders()),
                failed + 1, 0.0,
                [{"reason": "CLOB WebSocket aggregate watermark is stale; all orders canceled"}],
                fills_recorded=fills, gate_status="blocked",
            )
        targets = [
            market for market in targets
            if all(self._book_eligible(self.book_manager.book(token)) for token in market.token_ids)
        ]
        eligible_tokens = {token for market in targets for token in market.token_ids}
        if len(targets) < self.config.maker_min_markets:
            canceled, failed = self._cancel_orphan_orders(set())
            return MakerCycleResult(
                iso_utc(now), len(tokens), 0, canceled, len(self.store.active_orders()),
                failed + 1, 0.0,
                [{"reason": f"eligible markets {len(targets)} < required {self.config.maker_min_markets}; all orders canceled"}],
                fills_recorded=fills, gate_status="blocked",
            )
        submitted = canceled = errors = 0
        orphan_canceled, orphan_errors = self._cancel_orphan_orders(eligible_tokens)
        canceled += orphan_canceled
        errors += orphan_errors
        inventory_total = 0.0
        committed_notional, trimmed, trim_errors = self._trim_order_exposure(
            [token for market in targets for token in market.token_ids]
        )
        canceled += trimmed
        errors += trim_errors
        details: list[dict[str, Any]] = []
        for market in targets:
            for index, token_id in enumerate(market.token_ids):
                complement = market.token_ids[1 - index]
                book = self.book_manager.book(token_id)
                if book is None:
                    continue
                inventory = self.store.inventory(self.config.mode, token_id)
                inventory_total += abs(inventory.shares * book.mid_price())
                prices, toxicity, arrival_sensitivity = self._market_state(token_id)
                sigma = estimate_sigma(prices)
                quote = self.strategy.quote(
                    book, inventory_shares=inventory.shares,
                    inventory_cost_usdc=inventory.cost_basis_usdc, sigma=sigma,
                    horizon_seconds=self.config.maker_requote_interval_seconds,
                    k=arrival_sensitivity, toxicity=toxicity,
                )
                if quote is None:
                    continue
                desired = (
                    ("BUY", quote.bid_price, quote.bid_size),
                    ("SELL", quote.ask_price, quote.ask_size),
                )
                kept, old_canceled, old_errors = self._reconcile_existing_quotes(
                    token_id, desired, book.tick_size
                )
                canceled += old_canceled
                errors += old_errors
                for side, price, size in desired:
                    if size <= 0:
                        continue
                    if side in kept:
                        continue
                    incremental_risk = price * size if side == "BUY" else (1.0 - price) * size
                    if inventory_total + committed_notional + incremental_risk > self.config.maker_max_total_exposure_usdc:
                        continue
                    ok, reason = self._submit(market, token_id, complement, side, price, size, book)
                    submitted += int(ok)
                    if ok:
                        committed_notional += incremental_risk
                    errors += int(not ok and reason not in {"insufficient confirmed maker inventory"})
                details.append({
                    "market_id": market.market_id, "token_id": token_id,
                    "bid": quote.bid_price, "ask": quote.ask_price,
                    "spread": quote.spread, "sigma": sigma,
                    "toxicity": toxicity,
                    "inventory_shares": inventory.shares,
                })
        resting = len(self.store.active_orders())
        gate_status = "shadow"
        if self.config.mode is ExecutionMode.LIVE:
            gate_status = self.gate.evaluate(self.config.maker_order_size_usdc).reason
        mids = {
            token: book.mid_price()
            for token in tokens
            if (book := self.book_manager.book(token)) is not None
        }
        metrics = self.store.snapshot_metrics(self.config.mode, mids)
        return MakerCycleResult(
            iso_utc(now), len(tokens), submitted, canceled, resting, errors,
            inventory_total, details[:20], fills, gate_status, metrics,
        )

    def _write_state(self, result: MakerCycleResult) -> None:
        payload = {
            "running": self._running, "last_cycle": result.timestamp,
            "strategy_version": self.config.maker_strategy_version,
            "mode": self.config.mode.value, "tokens_evaluated": result.tokens_evaluated,
            "orders_submitted": result.orders_submitted, "orders_canceled": result.orders_canceled,
            "resting_count": result.resting_count, "fills_recorded": result.fills_recorded,
            "errors": result.errors, "inventory_total_usdc": result.inventory_total_usdc,
            "gate_status": result.gate_status, "details": result.details,
            "metrics": result.metrics or {},
        }
        self._state_file.parent.mkdir(parents=True, exist_ok=True)
        temporary = self._state_file.with_suffix(".tmp")
        temporary.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(temporary, self._state_file)

    def run_loop(self, *, interval_seconds: int | None = None) -> None:
        interval = interval_seconds or self.config.maker_requote_interval_seconds
        self._running = True
        stop_requested = False

        def request_stop(_signum, _frame):
            nonlocal stop_requested
            stop_requested = True

        previous_term = signal.signal(signal.SIGTERM, request_stop)
        previous_int = signal.signal(signal.SIGINT, request_stop)
        try:
            while not stop_requested:
                started = time.monotonic()
                try:
                    result = self.run_once()
                    self._write_state(result)
                except Exception:
                    LOGGER.exception("maker cycle failed")
                    try:
                        self._kill_switch("cycle failure kill switch")
                    except Exception:
                        LOGGER.exception("maker kill-switch cancellation failed")
                time.sleep(max(self.config.maker_event_poll_seconds, interval - (time.monotonic() - started)))
        finally:
            self._running = False
            signal.signal(signal.SIGTERM, previous_term)
            signal.signal(signal.SIGINT, previous_int)
            try:
                self._kill_switch("worker shutdown")
            except Exception:
                pass


def build_venue(config: CoreConfig) -> ShadowVenue | PyClobVenue:
    if config.mode is ExecutionMode.LIVE and config.live_enabled:
        from .client_builder import build_clob_client
        return PyClobVenue(build_clob_client())
    return ShadowVenue()
