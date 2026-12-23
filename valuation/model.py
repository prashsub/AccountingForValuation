"""Clean surplus for a single claim. All amounts share the same unit."""

from dataclasses import dataclass
from math import fsum, isclose, isfinite

MIN_SPREAD = 1e-6


def numbers(*xs):
    if any(type(x) not in (int, float) or not isfinite(x) for x in xs):
        raise ValueError("missing or nonfinite number")


@dataclass(frozen=True)
class Year:
    t: int
    opening: float
    earnings: float
    payout: float
    closing: float
    residual: float
    pv: float


@dataclass(frozen=True)
class Projection:
    book: float
    rate: float
    years: tuple[Year, ...]
    terminal_policy: str
    growth: float | None
    cv: float
    pv_tail: float
    value: float
    dividend_value: float


def project(book, flows, rate, growth=0.0, *, expire=False):
    """flows = annual pairs (common income, net distributions).
    Continuation premium excludes the last explicit residual.
    """
    numbers(book, rate, growth)
    if book <= 0 or rate <= 0 or not -1 < growth < rate or (expire and growth):
        raise ValueError(
            "require positive book and hurdle, -1 < growth < hurdle, or expiry at zero growth"
        )
    opening, years = book, []
    for t, (earnings, payout) in enumerate(flows, 1):
        numbers(earnings, payout)
        closing = opening + earnings - payout
        if closing < 0 or (closing == 0 and not expire) or opening <= 0:
            raise ValueError("nonpositive forecast equity")
        re = earnings - rate * opening
        years.append(Year(t, opening, earnings, payout, closing, re, re / (1 + rate) ** t))
        opening = closing
    if not years:
        raise ValueError("forecast required")
    discount = (1 + rate) ** len(years)
    cv = 0.0 if expire else years[-1].residual * (1 + growth) / (rate - growth)
    value = book + fsum(y.pv for y in years) + cv / discount
    ddm = fsum(y.payout / (1 + rate) ** y.t for y in years) + (opening + cv) / discount
    numbers(value, ddm, cv)
    if not isclose(ddm, value, rel_tol=1e-10, abs_tol=1e-9):
        raise ValueError("distribution bridge failed")
    return Projection(
        book,
        rate,
        tuple(years),
        "expiry" if expire else "perpetuity",
        None if expire else growth,
        cv,
        cv / discount,
        value,
        ddm,
    )


def chapter3(book, e1, d1, e2, rate, g=0.0):
    """Two known residuals. Year two begins the growing perpetuity."""
    numbers(book, e1, d1, e2, rate, g)
    if book <= 0 or book + e1 - d1 <= 0 or rate <= 0 or not -1 < g < rate:
        raise ValueError("invalid two-year assumptions")
    re1 = e1 - rate * book
    re2 = e2 - rate * (book + e1 - d1)
    return book + (re1 + re2 / (rate - g)) / (1 + rate)


def implied(p, price, lower=-0.50, upper=0.20):
    """Solve g only. Fold final explicit residual into the growing perpetuity."""
    if p.terminal_policy != "perpetuity":
        raise ValueError("expiry has no growth parameter")
    numbers(price, lower, upper)
    if price <= 0 or not -1 < lower < upper:
        raise ValueError("invalid quote or search interval")
    anchor = p.book + fsum(y.pv for y in p.years[:-1])
    gap = price - anchor
    last = p.years[-1]
    scaled = last.residual / (1 + p.rate) ** (last.t - 1)
    eps = max(price, p.book, abs(anchor)) * 1e-8
    if gap == scaled == 0:
        raise ValueError("unidentified growth (multiple solutions)")
    if not gap or not scaled:
        raise ValueError("no solution at zero anchor gap or zero final residual")
    if min(abs(gap), abs(scaled)) <= eps:
        raise ValueError("numerically unstable anchor gap or final residual")
    # Test the ratio directly to avoid losing precision in r - (r - spread).
    spread = scaled / gap
    if spread <= 0:
        raise ValueError("no convergent solution")
    if spread <= MIN_SPREAD or isclose(spread, MIN_SPREAD, rel_tol=1e-12):
        raise ValueError("spread policy requires r - g above 0.000001")
    g = p.rate - spread
    if not lower <= g <= upper:
        raise ValueError("outside growth policy interval")
    check = project(p.book, [(y.earnings, y.payout) for y in p.years], p.rate, g)
    if not isclose(check.value, price, rel_tol=1e-10, abs_tol=1e-9):
        raise ValueError("growth failed repricing")
    return g


def compare(price, reference, cushion):
    numbers(price, reference, cushion)
    if min(price, reference) <= 0 or not 0 <= cushion < 1:
        raise ValueError("positive price and value, cushion in [0,1) required")
    return dict(
        margin=1 - price / reference, upside=reference / price - 1, review=reference * (1 - cushion)
    )


def per_share(amount, shares):
    numbers(amount, shares)
    if shares <= 0:
        raise ValueError("positive share count required")
    return amount / shares
