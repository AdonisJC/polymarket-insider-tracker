"""Pure condition-level maker planning and terminal-scenario risk."""

from __future__ import annotations

from dataclasses import dataclass
from itertools import combinations
import math
from typing import Sequence

from .maker_market_phase import MarketPhase, MarketPhaseDecision


_RISK_TOLERANCE_USDC = 1e-6


@dataclass(frozen=True, slots=True)
class ConditionTokenState:
    token_id: str
    complement_token_id: str
    inventory_shares: float
    inventory_cost_usdc: float
    bid_price: float
    bid_size: float
    ask_price: float
    ask_size: float
    buy_allowed: bool
    sell_allowed: bool
    expected_net_ev_lcb_usdc: float | None = None
    economics_score: float = 0.0
    buy_notional_budget_usdc: float | None = None


@dataclass(frozen=True, slots=True)
class ConditionOrderIntent:
    token_id: str
    complement_token_id: str
    side: str
    price: float
    size: float
    purpose: str
    maximum_notional_usdc: float | None = None

    @property
    def risk_size(self) -> float:
        if self.side != "BUY" or self.maximum_notional_usdc is None:
            return self.size
        return max(self.size, self.maximum_notional_usdc / self.price)


@dataclass(frozen=True, slots=True)
class ConditionRiskSnapshot:
    market_id: str
    token_ids: tuple[str, str]
    total_cost_usdc: float
    first_outcome_shares: float
    second_outcome_shares: float
    loss_if_first_wins_usdc: float
    loss_if_second_wins_usdc: float
    worst_case_loss_usdc: float
    risk_version: str = "binary-condition-terminal-scenarios-v1"


@dataclass(frozen=True, slots=True)
class ConditionPlan:
    market_id: str
    event_id: str
    phase: MarketPhase
    intents: tuple[ConditionOrderIntent, ...]
    risk_before: ConditionRiskSnapshot
    risk_after: ConditionRiskSnapshot
    complete_set_bid_edge: float | None
    reasons: tuple[str, ...]
    planner_version: str = "maker-condition-planner-v1"


class ConditionPlanner:
    def __init__(self, *, max_condition_loss_usdc: float, min_complete_set_edge: float):
        if max_condition_loss_usdc <= 0:
            raise ValueError("condition loss limit must be positive")
        if not 0 <= min_complete_set_edge < 1:
            raise ValueError("complete-set edge must be within [0,1)")
        self.max_condition_loss_usdc = float(max_condition_loss_usdc)
        self.min_complete_set_edge = float(min_complete_set_edge)

    def plan(
        self,
        *,
        market_id: str,
        event_id: str,
        phase: MarketPhaseDecision,
        token_states: Sequence[ConditionTokenState],
        neg_risk: bool = False,
    ) -> ConditionPlan:
        if len(token_states) != 2 or token_states[0].token_id == token_states[1].token_id:
            raise ValueError("condition planner requires two distinct outcome tokens")
        states = tuple(token_states)
        before = self.risk(market_id, states)
        intents: list[ConditionOrderIntent] = []
        reasons = list(phase.reasons)

        if phase.phase is MarketPhase.TERMINAL:
            return ConditionPlan(
                market_id, event_id, phase.phase, (), before, before, None,
                tuple(reasons + ["terminal markets cannot submit orders"]),
            )

        # Covered exits never consume new terminal risk.  Their possible fill is
        # not credited in risk_after, so the approval remains conservative.
        for state in states:
            sell_size = min(max(0.0, state.ask_size), max(0.0, state.inventory_shares))
            if state.sell_allowed and sell_size > 1e-12:
                intents.append(ConditionOrderIntent(
                    state.token_id, state.complement_token_id, "SELL",
                    state.ask_price, sell_size, "inventory_reduce",
                ))

        accepted_buys: list[ConditionOrderIntent] = []
        candidates = [state for state in states if state.buy_allowed and state.bid_size > 1e-12]
        pair_edge: float | None = None
        if not neg_risk and len(candidates) == 2:
            pair_edge = 1.0 - candidates[0].bid_price - candidates[1].bid_price
            if pair_edge + 1e-12 >= self.min_complete_set_edge:
                # A complete set is only terminally hedged when both outcomes
                # are acquired in the same number of shares.  Per-token quote
                # sizing is normally expressed in dollars, so blindly using
                # both sizes would leave a directional residual.
                pair_size = min(state.bid_size for state in candidates)
                # Target shares remain exchange-rounded.  The hard keep budget
                # is the largest common-share pair explicitly covered by both
                # lane budgets, and risk_after evaluates that budget rather
                # than silently granting a global ticket to either leg.
                pair_risk_size = max(
                    pair_size,
                    min(
                        self._buy_notional_budget(state) / state.bid_price
                        for state in candidates
                    ),
                )
                pair = [
                    ConditionOrderIntent(
                        state.token_id, state.complement_token_id, "BUY",
                        state.bid_price, pair_size, "complete_set_pair",
                        state.bid_price * pair_risk_size,
                    )
                    for state in candidates
                ]
                paired_risk = self.risk(market_id, states, pair)
                phase_allows_pair = phase.phase is MarketPhase.NORMAL
                if phase.phase is MarketPhase.REDUCE_ONLY:
                    paired_if_filled = self._risk_for_filled_subset(
                        market_id, states, pair,
                    )
                    phase_allows_pair = (
                        paired_risk.worst_case_loss_usdc
                        <= before.worst_case_loss_usdc + _RISK_TOLERANCE_USDC
                        and paired_if_filled.worst_case_loss_usdc + _RISK_TOLERANCE_USDC
                        < before.worst_case_loss_usdc
                    )
                if (
                    phase_allows_pair
                    and (
                        paired_risk.worst_case_loss_usdc
                        <= self.max_condition_loss_usdc + _RISK_TOLERANCE_USDC
                        or (
                            phase.phase is MarketPhase.REDUCE_ONLY
                            and paired_risk.worst_case_loss_usdc
                            <= before.worst_case_loss_usdc + _RISK_TOLERANCE_USDC
                        )
                    )
                ):
                    accepted_buys.extend(pair)
                elif phase_allows_pair:
                    reasons.append("complete-set pair exceeds condition worst-case loss limit")
            else:
                reasons.append("combined outcome bids do not provide the required complete-set edge")

        if not accepted_buys:
            ranked = sorted(
                candidates,
                key=lambda state: (
                    -float(state.expected_net_ev_lcb_usdc if state.expected_net_ev_lcb_usdc is not None else -math.inf),
                    -float(state.economics_score),
                    state.token_id,
                ),
            )
            for state in ranked:
                proposal = self._buy_intent(
                    state,
                    "risk_add" if phase.phase is MarketPhase.NORMAL else "risk_reduce_pair",
                )
                proposed = [*accepted_buys, proposal]
                after = self.risk(market_id, states, proposed)
                allowed = phase.phase is MarketPhase.NORMAL
                if phase.phase is MarketPhase.REDUCE_ONLY:
                    filled = self._risk_for_filled_subset(market_id, states, proposed)
                    allowed = (
                        after.worst_case_loss_usdc
                        <= before.worst_case_loss_usdc + _RISK_TOLERANCE_USDC
                        and filled.worst_case_loss_usdc + _RISK_TOLERANCE_USDC
                        < before.worst_case_loss_usdc
                    )
                if phase.phase is MarketPhase.EXIT_ONLY:
                    allowed = False
                if (
                    allowed
                    and (
                        after.worst_case_loss_usdc
                        <= self.max_condition_loss_usdc + _RISK_TOLERANCE_USDC
                        or (
                            phase.phase is MarketPhase.REDUCE_ONLY
                            and after.worst_case_loss_usdc
                            <= before.worst_case_loss_usdc + _RISK_TOLERANCE_USDC
                        )
                    )
                ):
                    accepted_buys.append(proposal)
                elif allowed:
                    reasons.append(f"BUY {state.token_id} exceeds condition worst-case loss limit")

        intents.extend(accepted_buys)
        after = self.risk(market_id, states, accepted_buys)
        if phase.phase is not MarketPhase.NORMAL and not accepted_buys:
            reasons.append("market phase forbids risk-increasing BUY orders")
        return ConditionPlan(
            market_id=market_id,
            event_id=event_id or market_id,
            phase=phase.phase,
            intents=tuple(intents),
            risk_before=before,
            risk_after=after,
            complete_set_bid_edge=pair_edge,
            reasons=tuple(dict.fromkeys(reasons)),
        )

    @staticmethod
    def _buy_intent(state: ConditionTokenState, purpose: str) -> ConditionOrderIntent:
        return ConditionOrderIntent(
            state.token_id, state.complement_token_id, "BUY",
            state.bid_price, state.bid_size, purpose,
            ConditionPlanner._buy_notional_budget(state),
        )

    @staticmethod
    def _buy_notional_budget(state: ConditionTokenState) -> float:
        exact = max(0.0, float(state.bid_price) * float(state.bid_size))
        if state.buy_notional_budget_usdc is None:
            return exact
        budget = float(state.buy_notional_budget_usdc)
        if not math.isfinite(budget) or budget < 0:
            raise ValueError("BUY notional budget must be finite and non-negative")
        return max(exact, budget)

    @staticmethod
    def risk(
        market_id: str,
        token_states: Sequence[ConditionTokenState],
        pending_buys: Sequence[ConditionOrderIntent] = (),
    ) -> ConditionRiskSnapshot:
        """Worst terminal loss over every subset of pending BUY fills."""
        if len(token_states) != 2:
            raise ValueError("binary condition risk requires two outcomes")
        buys = tuple(intent for intent in pending_buys if intent.side == "BUY")
        scenarios = [
            ConditionPlanner._risk_for_filled_subset(market_id, token_states, subset)
            for count in range(len(buys) + 1)
            for subset in combinations(buys, count)
        ]
        return max(
            scenarios,
            key=lambda snapshot: (
                snapshot.worst_case_loss_usdc,
                snapshot.total_cost_usdc,
                snapshot.first_outcome_shares,
                snapshot.second_outcome_shares,
            ),
        )

    @staticmethod
    def _risk_for_filled_subset(
        market_id: str,
        token_states: Sequence[ConditionTokenState],
        filled_buys: Sequence[ConditionOrderIntent],
    ) -> ConditionRiskSnapshot:
        if len(token_states) != 2:
            raise ValueError("binary condition risk requires two outcomes")
        states = tuple(token_states)
        shares = [max(0.0, float(state.inventory_shares)) for state in states]
        total_cost = sum(max(0.0, float(state.inventory_cost_usdc)) for state in states)
        index = {state.token_id: position for position, state in enumerate(states)}
        for intent in filled_buys:
            if intent.side != "BUY" or intent.token_id not in index:
                continue
            position = index[intent.token_id]
            risk_size = float(intent.risk_size)
            shares[position] += risk_size
            total_cost += float(intent.price) * risk_size
        loss_first = max(0.0, total_cost - shares[0])
        loss_second = max(0.0, total_cost - shares[1])
        return ConditionRiskSnapshot(
            market_id=market_id,
            token_ids=(states[0].token_id, states[1].token_id),
            total_cost_usdc=total_cost,
            first_outcome_shares=shares[0],
            second_outcome_shares=shares[1],
            loss_if_first_wins_usdc=loss_first,
            loss_if_second_wins_usdc=loss_second,
            worst_case_loss_usdc=max(loss_first, loss_second),
        )
