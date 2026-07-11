from datetime import datetime, timezone
import unittest

from trading_core.collateral_sync import normalize_transfer_log


class TradingCoreCollateralTests(unittest.TestCase):
    def test_transfer_is_normalized_from_wallet_perspective(self):
        wallet = "0x" + "a" * 40
        sender = "0x" + "b" * 40
        event = normalize_transfer_log(
            {
                "topics": ["0x" + "0" * 64, "0x" + "0" * 24 + sender[2:], "0x" + "0" * 24 + wallet[2:]],
                "data": hex(12_500_000),
                "transactionHash": "0xtx",
                "blockNumber": 100,
                "logIndex": 2,
            },
            block_time=datetime(2026, 7, 11, tzinfo=timezone.utc),
            wallet=wallet,
        )
        self.assertEqual(event.economic_side, "IN")
        self.assertEqual(event.notional_usdc, 12.5)
        self.assertEqual(event.payload["from"], sender)


if __name__ == "__main__":
    unittest.main()
