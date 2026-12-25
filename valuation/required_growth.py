"""Invert the one-year stream only after the accounting snapshot is stored."""

from math import nextafter

from .bundles import check
from .model import implied, numbers, project
from .screen_context import dated_price, observation


def solve(a, price):
    numbers(price)
    check(price > 0, "positive price required")
    s, r, f = a["per_share"], a["rate"], a["factor"]
    detached = a.get("detached", 0)
    opening = (price + detached) / f
    gap = price - a["dated"]
    row = dict(rate=r, opening_price=opening, gap=gap, gap_fraction=gap / price, dated=a["dated"])
    check(abs(s["book"] + s["capitalized"] + a["timing"] + gap - price) < 0.01, "price bridge")
    try:
        check(s["residual"] > 0, "Nonpositive first residual. A growth premium is unsupported.")
        check(opening > s["book"], "Price at or below book cannot capitalize positive residuals.")
        check(price + detached - s["book"] * f > 0.005, "Half-cent quote uncertainty reaches book.")
        flows = [(s["earnings"], s["book"] + s["earnings"] - s["closing"])]
        base = project(s["book"], flows, r)
        g = implied(base, opening, lower=nextafter(-1, 0), upper=nextafter(r, 0))
        check(-1 < g < r, "No convergent growth above -100% and below the hurdle.")
        # Independent payout route, including terminal book, after restoring the carry.
        value = project(s["book"], flows, r, g).dividend_value * f - detached
        check(abs(value - price) < 0.01, "Dated payout reprice misses by at least one cent.")
        row.update(growth=g, spread=r - g, repriced=value, error=value - price)
    except (ArithmeticError, ValueError) as exc:
        row["reason"] = str(exc)
    return row


def match(cfg, report, *, split=None, verified_quote=None):
    from .evaluate import ERRORS
    from .funding import challenge

    check(report["freeze"] if split is None else report["snapshot"], "freeze first")
    try:
        q = observation(cfg, report) if verified_quote is None else verified_quote
        a = report["anchors"]
        price = dated_price(report, q, a["decision"], split=split)
        report["market"] = dict(quote=q, rows=[solve(x, price) for x in a["rows"]])
    except ERRORS:
        report["warnings"].append(
            "Price comparison unavailable. Check local permission, close evidence, raw common shares, splits and cutoff."
        )
        return
    try:
        for row, x in zip(a["rows"], report["market"]["rows"], strict=True):
            challenge(row, x, price)
    except ERRORS:
        report["warnings"].append(
            "Funding or duration unresolved. Check return spreads and numerical stability."
        )
        return


def conditional(report, split):
    """Compare reviewed bounds on the same claim. Publish only the complete set."""
    from .funding import challenge

    price = dated_price(report, report["raw_quote"], report["anchors"]["decision"], split=split)
    outputs = []
    for case in report["alternatives"]:
        rows = []
        for a in case["rows"]:
            x = solve(a, price)
            challenge(a, x, price)
            rows.append(x)
        outputs.append(dict(case, comparison=rows))
    report["alternatives"] = outputs
