"""Predeclared common forecast challenges. All cases are diagnostics only."""

from decimal import Context, localcontext
from decimal import Decimal as D
from itertools import product

from .bundles import check
from .common_attribution import components, dated_inputs
from .common_forecast import forecast
from .forecast import strings
from .history import digest
from .observations import amount, exact_amounts


def inverse(expiry, persistent, close):
    """Price an affine fraction of the last business premium in perpetuity."""
    with exact_amounts():
        lo, hi, price = map(D, (expiry, persistent, close))
        check(0 < lo <= hi and price > 0, "Invalid persistence comparison")
        if not lo <= price <= hi:
            return dict(status="outside bounds", gap=amount(price - min(hi, max(lo, price))))
        if hi == lo:
            return dict(status="unidentified")
        with localcontext(Context(prec=70)):
            weight = (price - lo) / (hi - lo)
            matched = lo + weight * (hi - lo)
            check(0 <= weight <= 1 and abs(price - matched) < D(".01"), "Inverse failed to reprice")
            return dict(
                status="unique", **strings(fraction=weight, repriced=matched, error=matched - price)
            )


def challenge(row):
    """Requires a freshly reproduced study. Input has no market observation."""
    f = row["intrinsic"]["forward"]
    primary = row["quality"]["primary"]
    with localcontext(Context(prec=50)):
        x = dated_inputs(f)
        base = f["paths"]["base"]
        level = D(base["anchor"])
        rate = D(base["rate"])
        payout = D(primary["equity"]["declared"]) / D(primary["issuer"]["values"][0][0])
        check(0 < payout < 1, "No comparable interim payout")
        years = f["policy"]["years"]
        duration = f["economics"]["fade_years"]
        financing = f["financing"]
        mid = D(base["increment"])
        marginal = [rate, mid, D(f["paths"]["upside"]["increment"])]
        hurdle = list(map(D, f["policy"]["rates"]))
        inputs = {"annual": x, "interim": dict(x, declared=x["annual"] * payout)}
        trials = []
        for label, inc, r, tail in product(inputs, marginal, hurdle, ("expiry", "fade", "flat")):
            data = inputs[label]
            try:
                path = forecast(data, level, r, inc, years, tail, duration, financing)
                parts = components(path, duration, financing)
            except (ValueError, ArithmeticError):
                trials.append(
                    dict(
                        payout=label,
                        terminal=tail,
                        rate=amount(r),
                        increment=amount(inc),
                        gap="Unsupported roll or distribution check",
                    )
                )
                continue
            first = path["years"][0]
            growth = (
                inc
                * D(first["reinvested"])
                / (D(first["owner_earnings"]) - D(first.get("financing_net", "0")))
            )
            trials.append(
                dict(
                    payout=label,
                    terminal=tail,
                    rate=amount(r),
                    increment=amount(inc),
                    reinvested=first["reinvested"],
                    terminal_income=path["terminal_income"],
                    value=path["value"],
                    direct=parts["dividends"],
                    growth=amount(growth),
                    above_recent=growth > D(f["recent_growth"]),
                )
            )
        check(
            any(
                t.get("value") == base["value"]
                and t["terminal"] == "fade"
                and t["payout"] == "annual"
                and t["rate"] == base["rate"]
                and t["increment"] == base["increment"]
                for t in trials
            ),
            "Original case did not reproduce",
        )
        alternatives = dict(blended=f["counterfactuals"]["blended"])
        if financing:
            without = forecast(x, level, rate, mid, years, "fade", duration, None)
            components(without, duration)
            alternatives["without_issue"] = without["value"]
        if row["intrinsic"].get("reversal"):
            alternatives["retained"] = row["intrinsic"]["reversal"]["base"]
        result = dict(
            version="bounded-competition-1",
            forward=f["id"],
            trials=trials,
            alternatives=alternatives,
            initial=base["value"],
            expiry=base["expiry"],
            persistent=base["persistent"],
            payout=amount(x["declared"] / x["annual"]),
            interim=amount(payout),
            rate=base["rate"],
            increment=base["increment"],
        )
        return dict(result, id=digest(result))


def question(frozen, screen):
    check(
        screen["forecast"] == frozen["forward"]
        and digest({k: v for k, v in frozen.items() if k != "id"}) == frozen["id"],
        "Changed challenge",
    )
    if "close" not in screen:
        return None
    result = inverse(frozen["expiry"], frozen["persistent"], screen["close"])
    if "minimum_low" in screen:
        with exact_amounts():
            highest = max(D(t["value"]) for t in frozen["trials"] if "value" in t)
            # A maximum across diagnostics is never an eligible downside.
            result["any_reaches"] = highest * (1 - D(screen["margin"])) >= D(screen["close"])
    return result


def lines(row):
    c = row["challenge"]
    yield "Sensitivity only. Compare each combination at the same starting earnings. A rate change keeps explicit business flows fixed and resets the terminal charge."
    yield (
        f"Annual declared payout {D(c['payout']):.3%} versus interim {D(c['interim']):.3%}. Reinvest the remainder after direct movements. Growth above recent evidence is a stress only."
    )
    yield "Base with one change · " + ", ".join(
        f"{k.replace('_', ' ')} {D(c['alternatives'][k]):.3f}" for k in sorted(c["alternatives"])
    )
    yield "The biggest uncertainty is how long excess returns last. Durable advantages could outlive the finite fade, while replacement costs or competition could erase the spread sooner."
    yield "R&D capitalization withheld without surviving cohorts, useful lives and tax evidence. Independent operating cash flows require asset restrictions, lease classification and associated income and taxes."
    q = row.get("persistence")
    if q:
        yield "Price question only. Hold the base business path fixed. What fraction from 0 to 100% of its last excess earnings must persist indefinitely?"
        if q["status"] == "unique":
            yield f"Unique fraction {D(q['fraction']):.4%}. Repriced {D(q['repriced']):.4f}. Error {D(q['error']):.3g}."
        elif q["status"] == "unidentified":
            yield "Every fraction gives this price. Persistence is unidentified."
        else:
            yield f"No admissible fraction. Close less nearest bound {D(q['gap']):+.3f}. No extrapolation."
        if "any_reaches" in q:
            yield (
                "At least one sensitivity reaches the required value. A new supported downside would still be necessary."
                if q["any_reaches"]
                else "Even the highest completed sensitivity falls short of the required downside. The available tests do not justify reversing the screen."
            )
    yield "Two observations cannot establish predictive accuracy."


def grid(c):
    headings = (
        "Payout",
        "Return on new book",
        "Hurdle",
        "Tail",
        "Year 1 retained ($m)",
        "Growth",
        "Value",
        "Direct",
        "Terminal income ($m)",
    )
    rows = []
    for t in c["trials"]:
        lead = [t["payout"], f"{D(t['increment']):.3%}", f"{D(t['rate']):.2%}", t["terminal"]]
        if "gap" in t:
            rows.append(lead + ["Unavailable", "", t["gap"], "", ""])
        else:
            rows.append(
                lead
                + [
                    f"{D(t['reinvested']) / 1000000:,.2f}",
                    f"{D(t['growth']):.2%}" + (" above recent" if t["above_recent"] else ""),
                    f"{D(t['value']):.3f}",
                    f"{D(t['direct']):.3f}",
                    f"{D(t['terminal_income']) / 1000000:,.2f}",
                ]
            )
    return headings, rows
