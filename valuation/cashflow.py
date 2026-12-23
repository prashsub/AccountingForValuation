"""Experimental unlevered annual forecasts. All flows occur at period end."""

from dataclasses import asdict, dataclass
from datetime import date
from math import fsum

from .accounting import operating_value
from .history import digest
from .model import MIN_SPREAD, numbers


@dataclass(frozen=True)
class Period:
    operating_profit: float
    operating_tax: float
    net_investment: float

    @property
    def nopat(self):
        return self.operating_profit - self.operating_tax


@dataclass(frozen=True)
class Operations:
    issuer: str
    anchor: str
    currency: str
    capital: float
    periods: tuple[Period, ...]
    rate: float
    growth: float
    terminal_return: float | None

    def __post_init__(self):
        object.__setattr__(self, "periods", tuple(self.periods))
        numbers(self.capital, self.rate, self.growth)
        if (
            not self.issuer
            or not self.currency
            or date.fromisoformat(self.anchor).isoformat() != self.anchor
        ):
            raise ValueError("identify issuer, currency and date")
        if (
            self.capital <= 0
            or not self.periods
            or self.rate <= 0
            or self.growth <= -1
            or self.rate - self.growth <= MIN_SPREAD
        ):
            raise ValueError("require positive capital, explicit flows and a convergent tail")
        opening = self.capital
        for p in self.periods:
            numbers(p.operating_profit, p.operating_tax, p.net_investment)
            opening += p.net_investment
            numbers(opening, p.nopat)
            if opening <= 0:
                raise ValueError("nonpositive operating capital")

    @property
    def id(self):
        return digest(["unlevered-annual-v1", asdict(self)])


@dataclass(frozen=True)
class Enterprise:
    method: str
    forecast_id: str
    flows: tuple[float, ...]
    next_flow: float
    terminal: float
    value: float


def fcff(path: Operations):
    """Discount operating cash. Terminal reinvestment grows capital at constant return."""
    numbers(path.terminal_return)
    flows = tuple(p.nopat - p.net_investment for p in path.periods)
    capital = fsum([path.capital] + [p.net_investment for p in path.periods])
    next_cash = capital * (path.terminal_return - path.growth)
    terminal = next_cash / (path.rate - path.growth)
    explicit = fsum(c / (1 + path.rate) ** i for i, c in enumerate(flows, 1))
    value = explicit + terminal / (1 + path.rate) ** len(flows)
    numbers(next_cash, terminal, value)
    return Enterprise("fcff-v1", path.id, flows, next_cash, terminal, value)


def residual(path: Operations):
    """Grow the last operating residual. This tail only matches some cash forecasts."""
    p = operating_value(
        path.capital,
        [(x.nopat, x.net_investment) for x in path.periods],
        path.rate,
        growth=path.growth,
    )
    flows = tuple(y.residual for y in p.years)
    return Enterprise("reoi-v1", path.id, flows, flows[-1] * (1 + path.growth), p.cv, p.value)
