"""Separate year-six residual-growth question on a fixed five-year business path."""

from decimal import Context, localcontext
from decimal import Decimal as D

from .bundles import check
from .common_attribution import components, dated_inputs
from .common_forecast import forecast
from .forecast import strings
from .history import digest
from .purchase import operand

CENT = D("0.01")


def reprice(expiry, flat, rate, growth):
    with localcontext(Context(prec=96)):
        e, f, r, g = map(operand, (expiry, flat, rate, growth))
        check(0 < e < f and r > 0 and -1 < g < r, "Invalid residual growth domain.")
        return e + r * (f - e) * (1 + g) / (r - g)


def solve(expiry, flat, rate, price):
    """For K>0 and r>0 the derivative K(1+r)/(r-g)^2 is positive."""
    with localcontext(Context(prec=96)):
        e, f, r, p = map(operand, (expiry, flat, rate, price))
        check(
            0 < e < f and r > 0 and p > e,
            "Require positive business premium and price above expiry.",
        )
        k = r * (f - e)
        check(k > 0, "No terminal premium.")
        g = (r * (p - e) - k) / (p - e + k)
        matched = reprice(e, f, r, g)
        check(abs(matched - p) < CENT, "Repricing failed.")
        return strings(growth=g, discounted_residual=k, repriced=matched, error=matched - p)


def intact(record):
    return digest({k: v for k, v in record.items() if k != "id"}) == record["id"]


def finite(forward):
    """Extend the same business policy for one further fade-length, then expire."""
    check(intact(forward), "Changed economic schedule.")
    base = forward["paths"]["base"]
    years = base["years"]
    n = len(years)
    check(n == 5 and n == forward["policy"]["years"], "Require five explicit years.")
    duration = forward["economics"]["fade_years"]
    financing = forward["financing"]
    with localcontext(Context(prec=50)):
        x = dated_inputs(forward)
        level, r, inc = map(D, (base["anchor"], base["rate"], base["increment"]))
        variants = {}
        for tail, k in (("expiry", "expiry"), ("fade", "fade"), ("flat", "persistent")):
            path = forecast(x, level, r, inc, n, tail, duration, financing)
            controls = components(path, duration, financing)
            check(
                path["value"] == base[k] and path["years"][:-1] == years[:-1],
                "Different explicit path.",
            )
            variants[tail] = dict(value=path["value"], dividends=controls["dividends"])
        check(base["value"] == variants["fade"]["value"], "Changed base valuation.")
        extended = forecast(x, level, r, inc, n + duration, "expiry", duration, financing)
        direct = components(extended, duration, financing)
        # Year five's next-year growth annotation changes, its booked amounts cannot.
        for frozen, actual in zip(years, extended["years"][:n], strict=True):
            check(
                all(
                    actual[k] == v
                    for k, v in frozen.items()
                    if k not in ("growth", "incremental_earnings")
                ),
                "Changed frozen amounts.",
            )
        last = years[-1]
        shares = D(last["shares_out"])
        residual = D(last["residual"]) - D(last.get("financing_net", "0"))
        investment = D(last["reinvested"])
        check(
            shares > 0 and investment > 0 and residual > 0 and r > 0,
            "Require positive business base.",
        )
        k = residual / shares / (1 + r) ** n
        check(
            abs(k / r - (D(base["persistent"]) - D(base["expiry"]))) < CENT, "Premium does not tie."
        )
        added = extended["years"][n:]
        start = D(added[0]["residual"]) - D(added[0].get("financing_net", "0"))
        check(
            abs(start - residual - (inc - r) * investment) / shares < CENT,
            "Incremental return bridge failed.",
        )
        result = dict(
            version="finite-competition-1",
            forward=forward["id"],
            financing=digest(financing),
            variants=variants,
            years=added,
            rate=base["rate"],
            increment=base["increment"],
            value=extended["value"],
            dividends=direct["dividends"],
            terminal_income=extended["terminal_income"],
            **strings(
                last=residual / shares,
                retained=investment / shares,
                first=start / shares,
                initial_growth=start / residual - 1,
                payout=x["declared"] / x["annual"],
            ),
        )
        return dict(result, id=digest(result))


def question(case, screen):
    # Only the fresh purchase evaluator produces a permitted comparison.
    if "price" not in screen or "close" not in screen:
        return None
    try:
        check(intact(case) and case["forward"] == screen["forecast"], "Changed comparison.")
        variants = case["variants"]
        result = solve(
            variants["expiry"]["value"], variants["flat"]["value"], case["rate"], screen["close"]
        )
        with localcontext(Context(prec=96)):
            g = D(result["growth"])
            last = D(case["last"])
            required = D(case["rate"]) + last * g / D(case["retained"])
            return dict(
                version="residual-growth-1",
                comparison=digest(screen),
                finite=case["id"],
                **result,
                **strings(
                    first=last * (1 + g),
                    required_increment=required,
                    finite_gap=D(screen["close"]) - D(case["value"]),
                ),
            )
    except (KeyError, ValueError, ArithmeticError, TypeError):
        return dict(gap="No unique admissible growth rate reprices the permitted close.")


def lines(row):
    case = row["finite"]
    if "gap" in case:
        yield case["gap"]
        return
    yield (
        "Fixed explicit path and financing. "
        + ", ".join(
            f"{k} ${D(case['variants'][k]['value']):.2f}" for k in ("expiry", "fade", "flat")
        )
        + "."
    )
    yield (
        f"Finite stress only. Continue the {D(case['increment']):.2%} incremental return and {D(case['payout']):.2%} declared payout for {len(case['years'])} more years, then expire excess returns. "
        f"Year five retained ${D(case['retained']):.2f} per share. Year six business residual ${D(case['first']):.2f}. Value ${D(case['value']):.2f}, dividend check ${D(case['dividends']):.2f}."
    )
    result = row.get("residual_growth")
    if not result:
        return
    if "gap" in result:
        yield result["gap"]
        return
    yield (
        f"Price question only. Year five business residual ${D(case['last']):.2f} per share after the equity charge. "
        f"Year six would need ${D(result['first']):.2f}, growing at {D(result['growth']):.5%} annually from year six forever under a {D(case['rate']):.2%} hurdle. "
        f"Repriced ${D(result['repriced']):.4f} with error {D(result['error']):.3g}."
    )
    yield (
        f"At the fixed year five reinvestment, the first step requires {D(result['required_increment']):.2%} incremental return. Close less finite case ${D(result['finite_gap']):+.2f}. "
        "The finite path does not establish perpetual reinvestment opportunities. Residual growth is distinct from EPS growth, investor beliefs and forward forecasts."
    )
