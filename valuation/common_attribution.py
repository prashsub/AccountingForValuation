"""Optional, quote-free attribution for trusted reviewed common forecasts."""

from decimal import Context, localcontext
from decimal import Decimal as D

from .bundles import check
from .common_forecast import VERSION, forecast, run
from .forecast import strings, verify
from .history import digest
from .purchase import VALUES


def components(path, fade_years, financing=None):
    """Rebuild from the payment schedule, including financing beyond the forecast."""
    with localcontext(Context(prec=70)):
        years = path["years"]
        rate = D(path["rate"])
        factor = 1 + rate
        stub = path["stub"]
        shares = D(stub["shares_out"])
        opening = D(stub["closing"])
        verify(
            D(stub["opening"]) + D(stub["owner_earnings"]) - D(stub["net_distribution"]), opening
        )
        dividends = explicit = D(0)
        book = opening
        for t, row in enumerate(years, 1):
            verify(book, row["opening"])
            verify(shares, row["shares_in"])
            verify(shares + D(row["issued"]) - D(row["retired"]), row["shares_out"])
            cash = D(row["dividends"])
            income = D(row["owner_earnings"])
            verify(rate * book, row["charge"])
            verify(income - rate * book, row["residual"])
            explicit += (income - rate * book) / factor**t
            dividends += cash / factor**t
            book += income - cash
            verify(book, row["closing"])
        last = years[-1]
        excess = (
            D(last["owner_earnings"])
            - D(last.get("financing_net", "0"))
            - rate * D(last["opening"])
        )
        n = len(years)
        runoff = (
            sum(
                (D(r["net"]) / factor ** r["year"] for r in financing["schedule"] if r["year"] > n),
                D(0),
            )
            if financing
            else D(0)
        )
        verify(runoff, path["runoff_pv"])
        tail = path["terminal"]
        check(tail in ("expiry", "fade", "flat"), "Unknown continuation")
        if tail == "flat":
            after = (book * rate + excess) / rate
        else:
            after = book
            for i in range(fade_years, 0, -1):
                payout = book * rate
                if tail == "fade":
                    payout += excess * (fade_years - i) / fade_years
                after = (after + payout) / factor
        direct = (dividends + after / factor**n + runoff) / shares
        continuation = (after - book) / factor**n
        total = (opening + explicit + continuation + runoff) / shares
        value = D(path["value"])
        verify(continuation + runoff, path["terminal_pv"])
        verify(explicit / shares, path["explicit_pv"])
        verify(opening / shares, path["opening_per_share"])
        for check_value in (total, direct, D(path["distribution_value"])):
            verify(check_value, value)
            check(abs(check_value - value) < D(".01"), "Per-share reconciliation failed")
        return strings(
            book=opening / shares,
            explicit=explicit / shares,
            continuation=continuation / shares,
            runoff=runoff / shares,
            dividends=direct,
            residual=value - total,
        )


def dated_inputs(f):
    a = f["awards"]
    x = {k: D(v) for k, v in f["inputs"].items() if v is not None}
    x.update(
        unit_cost=D(a["program_cost"]),
        vested=D(a["vested"]),
        espp=D(a["espp"]),
        withholding=D(a["withholding"]),
        replacement=D(a["program_cost"]) * x["issued"],
    )
    return x


def reproduce(study, election=None):
    f = study["forward"]
    check(f["method"] == VERSION, "Unsupported forecast")
    policy = f["policy"] if election is None else dict(f["policy"], investment=election)
    rebuilt = run(
        f["inputs"],
        policy,
        f["economics"],
        study["effects"],
        f["awards"],
        study["model"]["session"],
    )
    if election is None:
        check(rebuilt == f and f["id"] == study["model"]["forecast"], "Changed frozen path")
    else:
        check(rebuilt["id"] == study["reversal"]["id"], "Changed election sensitivity")
    return rebuilt


def bridge(before, later):
    """Measure one replacement at a time on the earlier retain basis, then combinations."""
    final = later["forward"]
    a = reproduce(before)
    b = reproduce(later, "retain")
    check(
        a["policy"] == b["policy"] and a["economics"]["fade_years"] == b["economics"]["fade_years"],
        "Policy break",
    )
    with localcontext(Context(prec=50)):
        x, y = dated_inputs(a), dated_inputs(b)
    # Group direct settlement and share observations together so stock and cover
    # never come from different filings. Keep financing on its own actual calendar.
    groups = {
        "disclosures": "annual declared other trailing book",
        "timing": "days",
        "dilution": "stock cover credit proceeds issued unit_cost replacement withholding vested espp",
    }
    with localcontext(Context(prec=50)):
        result = {}
        for name in VALUES:
            first, last = a["paths"][name], b["paths"][name]
            old = D(first["value"])
            retained = D(last["value"])
            revised = D(final["paths"][name]["value"])

            def reprice(flags):
                data = x.copy()
                for group, fields in groups.items():
                    if group in flags:
                        data.update({k: y[k] for k in fields.split()})
                anchor = D((last if "disclosures" in flags else first)["anchor"])
                marginal = D((last if "forecast" in flags else first)["increment"])
                carry = (b if "financing" in flags else a)["financing"]
                path = forecast(
                    data,
                    anchor,
                    D(first["rate"]),
                    marginal,
                    a["policy"]["years"],
                    first["terminal"],
                    a["economics"]["fade_years"],
                    carry,
                )
                return D(path["value"])

            keys = (*groups, "forecast", "financing")
            single = {k: reprice([k]) - old for k in keys}
            joint = reprice(keys)
            check(reprice([]) == old and joint == retained, "Unexplained endpoint")
            interaction = joint - old - sum(single.values())
            election = revised - retained
            result[name] = strings(
                **single,
                interaction=interaction,
                investment=election,
                total=revised - old,
                unexplained=revised - old - sum(single.values()) - interaction - election,
            )
        return result


def annotate(rows):
    previous = {}
    for row in rows:
        study = row.get("intrinsic") or {}
        if study.get("status") != "conditional" or not study.get("model"):
            continue
        m = study["model"]
        key = tuple(m[k] for k in ("security", "claim", "basis", "currency", "split"))
        f = reproduce(study)
        result = dict(
            version="claim-change-1",
            snapshot=digest(study["snapshot"]),
            forecast=f["id"],
            parts={
                k: components(v, f["economics"]["fade_years"], f["financing"])
                for k, v in f["paths"].items()
            },
        )
        row["analysis"] = result
        prior = previous.get(key)
        if prior and prior["model"]["session"] < m["session"]:
            if prior["forward"]["policy"]["investment"] == "retain" and study.get("reversal"):
                try:
                    result["effects"] = bridge(prior, study)
                    result["prior"] = prior["forward"]["id"]
                except (ValueError, ArithmeticError, KeyError, TypeError):
                    result["gap"] = "An isolated substitution failed the original forecast checks."
            else:
                result["gap"] = (
                    "Require comparable retain and strip elections with a verified reversal."
                )
        previous[key] = study


def comparison(screen, prior=None):
    """Close less intrinsic. Do not carry any earlier market fields forward."""
    if "close" not in screen:
        return None
    from .observations import exact_amounts

    with exact_amounts():
        price = D(screen["close"])
        out = strings(**{k: price - D(screen[k]) for k in VALUES})
        if prior and "close" in prior:
            market = price - D(prior["close"])
            out.update(strings(market=market, change=market - D(screen["base"]) + D(prior["base"])))
        return out


def lines(row):
    a = row["analysis"]
    yield "Reconciliation in USD per common share. Book at decision is estimated. Explicit and continuing residuals and post-horizon debt carry are discounted."
    for name in VALUES:
        p = a["parts"][name]
        yield (
            f"{name.title()} · book {D(p['book']):.3f}, explicit {D(p['explicit']):+.3f}, continuing {D(p['continuation']):+.3f}, debt runoff {D(p['runoff']):+.3f}. Direct distributions {D(p['dividends']):.3f}. Reconciliation difference {D(p['residual']):.3g}."
        )
    if a.get("effects"):
        yield "One change at a time from the earlier retain basis. Dilution includes awards and offsets. Timing changes the stub days. Financing includes its own calendar. Investment switches last. These are conditional effects."
        for name in VALUES:
            effects = a["effects"][name]
            yield (
                name.title()
                + " change · "
                + ", ".join(
                    f"{k} {D(v):+.3f}"
                    for k, v in (
                        (key, effects[key])
                        for key in (
                            "disclosures",
                            "timing",
                            "dilution",
                            "forecast",
                            "financing",
                            "interaction",
                            "investment",
                            "total",
                            "unexplained",
                        )
                    )
                )
            )
    if a.get("gap"):
        yield a["gap"]
    comp = row.get("price_gap")
    if comp:
        yield "Close less intrinsic value · " + ", ".join(f"{k} {D(comp[k]):+.2f}" for k in VALUES)
        if "market" in comp:
            yield f"Market move {D(comp['market']):+.2f} · change in close less base {D(comp['change']):+.2f}. An unexplained market gap does not identify its cause."
