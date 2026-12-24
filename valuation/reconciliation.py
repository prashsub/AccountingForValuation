"""Compare enterprise methods on one dated common claim, without averaging."""

from dataclasses import asdict, dataclass
from math import fsum

from .accounting import bridge
from .cashflow import Operations, fcff, residual
from .history import digest
from .model import numbers


@dataclass(frozen=True)
class CapitalStructure:
    issuer: str
    anchor: str
    currency: str
    claim: str
    debt: float
    excess_cash: float
    preferred: float
    minority: float
    ending: float
    diluted: float

    @property
    def dilution_base(self):
        return self.ending

    def validate(self, path):
        if self.claim != "common" or (self.issuer, self.anchor, self.currency) != (
            path.issuer,
            path.anchor,
            path.currency,
        ):
            raise ValueError("align issuer, common claim, date and currency")
        numbers(
            self.debt,
            self.excess_cash,
            self.preferred,
            self.minority,
            self.ending,
            self.diluted,
            self.dilution_base,
        )
        if (
            min(self.debt, self.excess_cash, self.preferred, self.minority) < 0
            or self.ending <= 0
            or not 0 < self.dilution_base <= self.diluted
        ):
            raise ValueError("verify financing and dilution basis")

    def convert(self, result):
        other = self.preferred + self.minority
        common = bridge(result.value, self.debt, self.excess_cash, 1, other)
        return dict(
            asdict(result),
            flows=list(result.flows),
            common=common,
            ending_per_share=common / self.ending,
            diluted_per_share=common / self.diluted,
        )


@dataclass(frozen=True)
class WeightedCapitalStructure(CapitalStructure):
    """The EPS sensitivity compares two period averages, independent of closing shares."""

    basic: float

    @property
    def dilution_base(self):
        return self.basic


def reconcile(path: Operations, claims: CapitalStructure):
    claims.validate(path)
    re = residual(path)
    capital = fsum([path.capital] + [p.net_investment for p in path.periods])
    implied = path.rate + re.next_flow / capital
    report = dict(
        forecast_id=path.id,
        claim_id=digest(["common-v1", asdict(claims)]),
        claims=asdict(claims),
        residual=claims.convert(re),
        terminal_return=path.terminal_return,
        implied_terminal_return=implied,
        closing_capital=capital,
        rate=path.rate,
        growth=path.growth,
        periods=len(path.periods),
    )
    if path.terminal_return is None:
        return dict(
            report,
            status="withheld",
            reason="missing terminal operating return",
            fcff=None,
            difference=None,
            unexplained=None,
            tail_effect=None,
        )
    cash = fcff(path)
    diff = (cash.value - re.value) / claims.diluted
    tail_effect = (
        capital
        * (path.terminal_return - implied)
        / (path.rate - path.growth)
        / (1 + path.rate) ** len(path.periods)
        / claims.diluted
    )
    unexplained = diff - tail_effect
    numbers(tail_effect, diff, unexplained)
    if abs(unexplained) > 1e-9:
        status = "unexplained difference"
    elif abs(tail_effect) > 1e-9:
        status = "terminal mismatch"
    else:
        status = "matched"
    return dict(
        report,
        status=status,
        fcff=claims.convert(cash),
        difference=diff,
        tail_effect=tail_effect,
        unexplained=unexplained,
    )
