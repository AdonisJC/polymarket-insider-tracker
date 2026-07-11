"""Polygon pUSD transfer ingestion for cashflow-complete account evidence."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Iterable, Mapping

from .contracts import CanonicalEvent, stable_id, utc_now
from .event_store import EventStore


PUSD_CONTRACT = "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB"
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"


def _topic_address(address: str) -> str:
    return "0x" + "0" * 24 + address.lower().removeprefix("0x")


def normalize_transfer_log(log: Mapping[str, Any], *, block_time: datetime, wallet: str) -> CanonicalEvent:
    topics = [value.hex() if hasattr(value, "hex") else str(value) for value in log["topics"]]
    sender = "0x" + topics[1][-40:]
    receiver = "0x" + topics[2][-40:]
    wallet = wallet.lower()
    raw_data = log["data"].hex() if hasattr(log["data"], "hex") else str(log["data"])
    amount = int(raw_data, 16) / 1_000_000
    direction = "IN" if receiver.lower() == wallet else "OUT"
    tx_hash = log["transactionHash"].hex() if hasattr(log["transactionHash"], "hex") else str(log["transactionHash"])
    block_number = int(log["blockNumber"])
    log_index = int(log["logIndex"])
    source_id = f"{tx_hash}:{log_index}"
    return CanonicalEvent(
        event_id=stable_id("event", {"source": "polygon_pusd_transfer", "source_id": source_id}),
        source="polygon_pusd_transfer",
        source_id=source_id,
        event_time=block_time,
        available_at=block_time,
        ingested_at=utc_now(),
        event_type="COLLATERAL_TRANSFER",
        actor=wallet,
        actor_role="account",
        economic_side=direction,
        notional_usdc=amount,
        block_number=block_number,
        tx_hash=tx_hash,
        log_index=log_index,
        normalizer_version="polygon-pusd-transfer-v1",
        quality="onchain_confirmed",
        payload={
            "contract": PUSD_CONTRACT,
            "from": sender.lower(),
            "to": receiver.lower(),
            "amount_usdc": amount,
            "direction": direction,
        },
    )


class PolygonCollateralTransferSync:
    def __init__(self, web3: Any, event_store: EventStore, *, chunk_size: int = 20_000):
        self.web3 = web3
        self.events = event_store
        self.chunk_size = max(1, int(chunk_size))

    def run(
        self,
        wallet: str,
        *,
        start_block: int,
        end_block: int | None = None,
        lifetime_start_confirmed: bool = False,
    ) -> Mapping[str, Any]:
        end_block = int(self.web3.eth.block_number if end_block is None else end_block)
        if start_block < 0 or end_block < start_block:
            raise ValueError("invalid block range")
        wallet_topic = _topic_address(wallet)
        inserted = observed = 0
        first_time = last_time = None
        block_times: dict[int, datetime] = {}
        for first in range(start_block, end_block + 1, self.chunk_size):
            last = min(end_block, first + self.chunk_size - 1)
            base = {"address": PUSD_CONTRACT, "fromBlock": first, "toBlock": last}
            outbound = self.web3.eth.get_logs({**base, "topics": [TRANSFER_TOPIC, wallet_topic]})
            inbound = self.web3.eth.get_logs({**base, "topics": [TRANSFER_TOPIC, None, wallet_topic]})
            by_identity = {}
            for log in (*outbound, *inbound):
                tx = log["transactionHash"].hex() if hasattr(log["transactionHash"], "hex") else str(log["transactionHash"])
                by_identity[(tx, int(log["logIndex"]))] = log
            normalized = []
            for log in by_identity.values():
                block = int(log["blockNumber"])
                if block not in block_times:
                    timestamp = int(self.web3.eth.get_block(block)["timestamp"])
                    block_times[block] = datetime.fromtimestamp(timestamp, tz=timezone.utc)
                normalized.append(normalize_transfer_log(log, block_time=block_times[block], wallet=wallet))
            results = self.events.append_many(normalized)
            inserted += sum(result.inserted for result in results)
            observed += len(normalized)
            if normalized:
                first_time = min(first_time or normalized[0].event_time, *(event.event_time for event in normalized))
                last_time = max(last_time or normalized[0].event_time, *(event.event_time for event in normalized))
        checked_at = utc_now()
        watermark = self.events.record_watermark(
            source="polygon",
            stream="pusd_account_transfers",
            covered_from=first_time or checked_at,
            covered_until=last_time or checked_at,
            observed_count=observed,
            cursor=str(end_block),
            complete=True,
            checked_at=checked_at,
            details={
                "start_block": start_block,
                "end_block": end_block,
                "lifetime_start_confirmed": bool(lifetime_start_confirmed),
                "wallet": wallet.lower(),
            },
        )
        return {
            "inserted": inserted,
            "observed": observed,
            "start_block": start_block,
            "end_block": end_block,
            "watermark_id": watermark.watermark_id,
            "lifetime_start_confirmed": bool(lifetime_start_confirmed),
        }
