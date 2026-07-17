from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import math
import unittest

from trading_core.maker_market_phase import MarketPhase
from trading_core.maker_quote_intent import PriceTickRange, QuoteIntent, QuotePurpose


NOW = datetime(2026, 7, 17, 0, 0, tzinfo=timezone.utc)


def make_intent(**changes) -> QuoteIntent:
    values = {
        "market_id": "condition-1",
        "event_id": "event-1",
        "token_id": "yes-token",
        "complement_token_id": "no-token",
        "side": "BUY",
        "purpose": QuotePurpose.ENTRY,
        "price_range": PriceTickRange(0.46, 0.48, 0.01),
        "minimum_remaining_size": 8.0,
        "target_remaining_size": 10.0,
        "maximum_remaining_size": 12.0,
        "expected_net_ev_lcb_usdc": 0.03,
        "condition_risk_permitted": True,
        "portfolio_risk_permitted": True,
        "market_phase": MarketPhase.NORMAL,
        "issued_at": NOW,
        "valid_until": NOW + timedelta(minutes=30),
        "strategy_version": "maker-condition-v5",
        "evidence_version": "maker-evidence-v5",
        "watermark_identity": "watermark-42",
    }
    values.update(changes)
    return QuoteIntent(**values)


class PriceTickRangeTests(unittest.TestCase):
    def test_closed_tick_set_and_boundaries(self) -> None:
        band = PriceTickRange(0.46, 0.48, 0.01)
        self.assertEqual(band.ticks, (0.46, 0.47, 0.48))
        self.assertTrue(band.contains(0.46))
        self.assertTrue(band.contains(0.48))
        self.assertFalse(band.contains(0.465))
        self.assertFalse(band.contains(0.49))
        self.assertFalse(band.contains(math.nan))

    def test_rejects_invalid_or_off_tick_ranges(self) -> None:
        invalid = (
            (0.48, 0.46, 0.01),
            (0.0, 0.48, 0.01),
            (0.46, 1.0, 0.01),
            (0.465, 0.48, 0.01),
            (0.46, 0.48, 0.0),
            (math.inf, 0.48, 0.01),
        )
        for values in invalid:
            with self.subTest(values=values), self.assertRaises(ValueError):
                PriceTickRange(*values)


class QuoteIntentTests(unittest.TestCase):
    def test_contains_existing_order_requires_all_boundaries_and_identity(self) -> None:
        intent = make_intent()
        valid = {
            "side": "buy",
            "price": 0.47,
            "remaining_size": 9.5,
            "observed_at": NOW + timedelta(minutes=10),
            "strategy_version": "maker-condition-v5",
            "evidence_version": "maker-evidence-v5",
            "watermark_identity": "watermark-42",
        }
        self.assertTrue(intent.contains_existing_order(**valid))
        for key, value in (
            ("side", "SELL"),
            ("price", 0.45),
            ("price", 0.465),
            ("remaining_size", 7.99),
            ("remaining_size", 12.01),
            ("strategy_version", "old-strategy"),
            ("evidence_version", "old-evidence"),
            ("watermark_identity", "old-watermark"),
            ("observed_at", NOW + timedelta(minutes=30)),
        ):
            candidate = dict(valid)
            candidate[key] = value
            with self.subTest(key=key, value=value):
                self.assertFalse(intent.contains_existing_order(**candidate))

    def test_boundaries_are_inclusive_except_safety_expiry(self) -> None:
        intent = make_intent()
        base = {
            "side": "BUY",
            "observed_at": NOW,
            "strategy_version": intent.strategy_version,
            "evidence_version": intent.evidence_version,
            "watermark_identity": intent.watermark_identity,
        }
        self.assertTrue(intent.contains_existing_order(price=0.46, remaining_size=8.0, **base))
        self.assertTrue(intent.contains_existing_order(price=0.48, remaining_size=12.0, **base))
        self.assertFalse(intent.contains_existing_order(
            price=0.48,
            remaining_size=12.0,
            **{**base, "observed_at": intent.valid_until},
        ))

    def test_intent_id_is_stable_while_revision_commits_to_safety_inputs(self) -> None:
        original = make_intent()
        identical = make_intent(
            price_range=PriceTickRange(0.460, 0.480, 0.010),
            target_remaining_size=10.00,
        )
        revised = replace(
            original,
            price_range=PriceTickRange(0.45, 0.48, 0.01),
            watermark_identity="watermark-43",
            valid_until=NOW + timedelta(minutes=45),
        )
        self.assertEqual(original.intent_id, identical.intent_id)
        self.assertEqual(original.revision_id, identical.revision_id)
        self.assertEqual(original.intent_id, revised.intent_id)
        self.assertNotEqual(original.revision_id, revised.revision_id)
        self.assertEqual(original.revision_payload()["watermark_identity"], "watermark-42")

    def test_logical_identity_changes_intent_id(self) -> None:
        original = make_intent()
        exit_intent = make_intent(
            side="SELL",
            purpose=QuotePurpose.EXIT,
            market_phase=MarketPhase.EXIT_ONLY,
            expected_net_ev_lcb_usdc=-0.25,
        )
        self.assertNotEqual(original.intent_id, exit_intent.intent_id)

    def test_fresh_order_placement_is_derived_from_the_intent(self) -> None:
        buy = make_intent(price_range=PriceTickRange(0.56, 0.57, 0.01))
        sell = make_intent(
            side="SELL",
            purpose=QuotePurpose.EXIT,
            market_phase=MarketPhase.REDUCE_ONLY,
            expected_net_ev_lcb_usdc=-0.01,
            price_range=PriceTickRange(0.40, 0.41, 0.01),
        )
        self.assertEqual(buy.placement_price, 0.57)
        self.assertEqual(sell.placement_price, 0.40)
        self.assertEqual(buy.placement_size, buy.target_remaining_size)
        self.assertTrue(buy.price_range.contains(buy.placement_price))
        self.assertTrue(sell.price_range.contains(sell.placement_price))

        interior = make_intent(
            price_range=PriceTickRange(0.46, 0.49, 0.01),
            placement_price=0.48,
        )
        self.assertEqual(interior.placement_price, 0.48)
        self.assertEqual(interior.revision_payload()["placement_price"], "0.48")
        self.assertAlmostEqual(interior.maximum_notional_usdc, 4.8)
        self.assertEqual(
            interior.revision_payload()["maximum_notional_usdc"], "4.8",
        )
        with self.assertRaises(ValueError):
            make_intent(
                price_range=PriceTickRange(0.46, 0.49, 0.01),
                placement_price=0.485,
            )

    def test_buy_notional_authority_covers_fresh_order_and_sell_cannot_add_it(self) -> None:
        authorized = make_intent(
            placement_price=0.47,
            maximum_notional_usdc=5.0,
        )
        self.assertEqual(authorized.maximum_notional_usdc, 5.0)
        with self.assertRaises(ValueError):
            make_intent(placement_price=0.47, maximum_notional_usdc=4.69)
        with self.assertRaises(ValueError):
            make_intent(
                side="SELL",
                purpose=QuotePurpose.EXIT,
                market_phase=MarketPhase.EXIT_ONLY,
                expected_net_ev_lcb_usdc=-0.01,
                maximum_notional_usdc=5.0,
            )

    def test_rejects_unsafe_entry_or_invalid_sizes(self) -> None:
        invalid = (
            {"side": "SELL"},
            {"market_phase": MarketPhase.REDUCE_ONLY},
            {"market_phase": MarketPhase.TERMINAL},
            {"expected_net_ev_lcb_usdc": 0.0},
            {"condition_risk_permitted": False},
            {"minimum_remaining_size": 11.0},
            {"target_remaining_size": math.nan},
            {"valid_until": NOW},
            {"issued_at": datetime(2026, 7, 17)},
            {"token_id": "no-token"},
            {"watermark_identity": ""},
        )
        for changes in invalid:
            with self.subTest(changes=changes), self.assertRaises((ValueError, TypeError)):
                make_intent(**changes)

        with self.assertRaises(ValueError):
            make_intent(
                side="SELL",
                purpose=QuotePurpose.EXIT,
                portfolio_risk_permitted=False,
                expected_net_ev_lcb_usdc=-0.25,
            )

    def test_exit_can_be_negative_ev_and_use_non_normal_phase(self) -> None:
        intent = make_intent(
            side="sell",
            purpose="exit",
            market_phase="reduce_only",
            expected_net_ev_lcb_usdc=-0.25,
        )
        self.assertEqual(intent.side, "SELL")
        self.assertIs(intent.purpose, QuotePurpose.EXIT)
        self.assertEqual(intent.market_phase, MarketPhase.REDUCE_ONLY.value)


if __name__ == "__main__":
    unittest.main()
