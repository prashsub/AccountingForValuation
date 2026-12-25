"""Conditional equity requirements, with the first residual fixed."""

from math import fsum

from .bundles import check
from .model import MIN_SPREAD, numbers


def funding(a, growth, incremental):
    """Year-one USD invested at close earns its first full return in year two."""
    r = a["rate"]
    numbers(growth, incremental)
    check(-1 < growth < r and incremental > 0, "invalid perpetuity or return")
    t = a["total"]
    book, e, re = t["book"], t["earnings"], t["residual"]
    retained = t["closing"] - book
    delta = growth * re
    x = dict(incremental=incremental, spread=incremental - r, change=delta, available=retained)
    if re <= 0 or growth < 0:
        return dict(x, reason="Contraction or nonpositive residual. Expansion model inapplicable.")
    if incremental - r <= MIN_SPREAD:
        return dict(x, reason="Insufficient or unstable excess return on new equity.")
    invested = delta / (incremental - r)
    distribution = e - invested
    earnings = e + incremental * invested
    closing = book + invested
    numbers(earnings, closing, distribution)
    check(
        abs(earnings - r * closing - re - delta) < 0.01
        and abs(book + e - distribution - closing) < 0.01,
        "funding identity",
    )
    return dict(
        x,
        investment=invested,
        retention=invested / e,
        limit=growth / incremental,
        closing=closing,
        next_earnings=earnings,
        distribution=distribution,
        external=max(0, -distribution),
        payout_shortfall=max(0, invested - retained),
        required_return=r + delta / retained if retained > 0 else None,
    )


def explicit(a, g, n):
    s, r = a["per_share"], a["rate"]
    # Years 1 to n inclusive, then capitalize year n+1 at the end of year n.
    flows = [s["residual"] * (1 + g) ** j / (1 + r) ** (j + 1) for j in range(n)]
    tail = s["residual"] * (1 + g) ** n / r / (1 + r) ** n
    return (s["book"] + fsum([*flows, tail])) * a["factor"] - a.get("detached", 0)


def duration(a, price, g, limit=100):
    numbers(price, g)
    check(price > 0 and g >= 0 and type(limit) is int and limit > 0, "invalid finite phase")
    r, s, f = a["rate"], a["per_share"], a["factor"]
    check(s["residual"] > 0, "positive first residual required")
    x = dict(growth=g, limit=limit)
    if price <= a["dated"]:
        return dict(x, status="anchor sufficient", years=0, after=a["dated"])
    if g < r:
        x["ceiling"] = (s["book"] + s["residual"] / (r - g)) * f - a.get("detached", 0)
        if not g or price >= x["ceiling"]:
            return dict(x, status="impossible")
    # One more step adds a level incremental stream beginning the year after investment.
    value = a["dated"]
    increment = s["residual"] * g * f / (r * (1 + r))
    for n in range(1, limit + 1):
        value += increment
        if value >= price:
            before = explicit(a, g, n - 1)
            after = explicit(a, g, n)
            if not before < price <= after or abs(value - after) >= 0.01:
                return dict(x, status="numerically unresolved")
            return dict(x, status="crossing", years=n, before=before, after=after)
        increment *= (1 + g) / (1 + r)
    return dict(x, status="search limit", last=value)


def challenge(a, x, price):
    if "growth" in x:
        x["funding"] = [funding(a, x["growth"], v) for v in (a["rate"], 0.15, 0.20, 0.25)]
    if a["per_share"]["residual"] > 0:
        x["duration"] = [duration(a, price, g) for g in (0.05, 0.08, 0.10, 0.12, 0.15, 0.20, 0.25)]
