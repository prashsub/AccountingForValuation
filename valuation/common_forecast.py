"""Common forecast with explicitly reviewed capital and finite financing effects."""

from decimal import Context, localcontext
from decimal import Decimal as D

from .event_evidence import require
from .financing import carry
from .forecast import anchors, path, roll, scenarios, strings, verify
from .history import digest
from .model import project
from .observations import amount
from .purchase import VALUES

VERSION = "reviewed-common-2"


def distribution_check(result, rate, shares, flows, tail, periods):
    # Independent geometric projection from the first distribution and marginal
    # return. Financing flows run off separately, including post-horizon coupons.
    n = len(result["years"])
    first = result["years"][0]
    retained = D(first["reinvested"])
    owner = D(first["owner_earnings"])
    payout = D(first["dividends"])
    growth = D(result["increment"]) * retained / owner
    initial = D(first["opening"])
    book = initial
    value = D(0)
    for t in range(n):
        economic = owner * (1 + growth) ** t
        premium = economic - rate * book
        dividend = payout * (1 + growth) ** t
        value += dividend / (1 + rate) ** (t + 1)
        book += economic - dividend
    verify(book, result["years"][-1]["closing"])
    # After explicit growth, pay out all operating earnings at constant book.
    if tail == "flat":
        final = book + premium / rate
    else:
        final = book / (1 + rate) ** periods
        for k in range(1, periods + 1):
            residual = premium * (periods - k) / periods if tail == "fade" else D(0)
            final += (book * rate + residual) / (1 + rate) ** k
    value += final / (1 + rate) ** n
    return (value + sum(v / (1 + rate) ** i for i, v in flows.items())) / shares


def forecast(x, initial, rate, marginal, n, tail, periods, financing):
    flows = {r["year"]: D(r["net"]) for r in financing["schedule"][1:]} if financing else {}
    if financing:
        x = dict(x, stub_carry=D(financing["schedule"][0]["net"]))
    core = path(x, initial, rate, marginal, n, False)
    schedule = core["years"]
    shares = x["cover"]
    premium = D(schedule[-1]["residual"])
    check_value = distribution_check(core, rate, shares, flows, tail, periods)
    for row in schedule:
        t = row["year"]
        if t in flows:
            delta = flows[t]
            row["financing_net"] = amount(delta)
            for k in ("earnings", "owner_earnings", "residual", "dividends"):
                row[k] = amount(D(row[k]) + delta)
            row["pv"] = amount(D(row["residual"]) / (1 + rate) ** t)
        require(D(row["dividends"]) > 0, "Financing exceeds distributable earnings.")
        verify(D(row["opening"]) + D(row["owner_earnings"]) - D(row["dividends"]), row["closing"])
    # Call the shipped equity kernel on consolidated owner flows. Add only
    # the disclosed post-horizon residual stream to its expiry value.
    kernel = project(
        float(schedule[0]["opening"]),
        [(float(r["owner_earnings"]), float(r["dividends"])) for r in schedule],
        float(rate),
        expire=True,
    )
    explicit = sum(D(v["pv"]) for v in schedule)
    expiry = D(schedule[0]["opening"]) + explicit
    verify(kernel.value, expiry)
    discount = (1 + rate) ** n
    runoff = sum(v / (1 + rate) ** i for i, v in flows.items() if i > n)
    fade = sum(premium * (periods - i) / periods / (1 + rate) ** i for i in range(1, periods + 1))
    tails = {"expiry": D(0), "fade": fade, "flat": premium / rate}
    contributions = {k: v / discount + runoff for k, v in tails.items()}
    values = {k: (expiry + v) / shares for k, v in contributions.items()}
    estimate = values[tail]
    verify(estimate, check_value)
    terminal = D(schedule[-1]["closing"]) * rate + flows.get(n + 1, D(0))
    if tail != "expiry":
        terminal += premium * ((D(periods) - 1) / periods if tail == "fade" else 1)
    for i, row in enumerate(schedule):
        income = D(row["owner_earnings"])
        following = D(schedule[i + 1]["owner_earnings"]) if i < n - 1 else terminal
        row.update(strings(growth=following / income - 1, incremental_earnings=following - income))
    core.update(
        terminal=tail,
        **strings(
            value=estimate,
            distribution_value=check_value,
            expiry=values["expiry"],
            fade=values["fade"],
            persistent=values["flat"],
            terminal_income=terminal,
            explicit_pv=explicit / shares,
            terminal_pv=contributions[tail],
            runoff_pv=D(runoff),
            terminal_fraction=contributions[tail] / shares / estimate,
        ),
    )
    return core


def run(inputs, policy, economics, effects, awards, cutoff):
    with localcontext(Context(prec=50)):
        require(
            policy["method"] == economics["version"] == VERSION
            and policy["stub"] == "actual-365-cum"
            and policy["awards"] == economics["settlement"]
            and policy["terminal"] == economics["terminal"]
            and economics["settlement"] == "program-plus-withholding"
            and economics["return"] == "half-spread"
            and economics["terminal"] == "expiry-fade-flat"
            and economics["deployment"] == "reserve-to-maturity"
            and economics["interest"] == "flat-benchmark"
            and economics["tax"] == "current-effective"
            and economics["cashflows"] == "net-distributions"
            and economics["settlement_id"] == digest(awards),
            "Review economic elections and settlement evidence.",
        )
        # Reproduce original economics alongside, with a separate identity.
        original = scenarios(
            inputs,
            dict(
                policy,
                method="common-reinvestment-1",
                awards="offset-at-annual-cost",
                terminal="expire-low-flat-others",
            ),
        )
        x = {k: D(str(v)) for k, v in inputs.items() if v is not None}
        n = policy["years"]
        periods = economics["fade_years"]
        require(type(periods) is int and 2 <= periods <= n, "Select a finite advantage period.")
        rates = list(map(D, policy["rates"]))
        hurdle = rates[1]
        initial = anchors(x["trailing"], x.get("adjusted"), policy["investment"])
        loss = max(x["current_adjustment"], x["prior_adjustment"])
        x.update(
            unit_cost=D(awards["program_cost"]),
            vested=D(awards["vested"]),
            espp=D(awards["espp"]),
            withholding=D(awards["withholding"]),
            replacement=D(awards["program_cost"]) * x["issued"],
        )
        one = roll(x["book"], initial, x["declared"] / x["annual"], x)
        economic = D(one["owner_earnings"])
        retention = D(one["reinvested"]) / economic
        recent = x["current_core"] / x["prior_core"] - 1
        cap = min(economic / x["book"], recent / retention)
        require(hurdle < cap, "Require evidence for an incremental spread.")
        mid = (cap + hurdle) / 2
        debt = effects.get("financing")
        financing = None
        cases = {}
        if debt:
            require(debt["equity"] == x["book"], "Verify the pro forma equity tie.")
            short, long = D(debt["short"]), D(debt["long"])
            tax = D(awards["quarter_tax"])
            financing = carry(debt, cutoff, tax, deployment=short, reset=short)
            for name, deployment, reset in (("idle", D(0), short), ("higher_reset", short, long)):
                other = carry(debt, cutoff, tax, deployment=deployment, reset=reset)
                cases[name] = forecast(x, initial, hurdle, mid, n, "fade", periods, other)["value"]
        results = {}
        for name, level, increment, tail in zip(
            VALUES,
            (initial - loss, initial, initial),
            (hurdle, mid, cap),
            ("expiry", "fade", "flat"),
            strict=True,
        ):
            paths = [forecast(x, level, r, increment, n, tail, periods, financing) for r in rates]
            selected = paths[1]
            selected["sensitivity"] = {p["rate"]: p["value"] for p in paths}
            results[name] = selected
        low, base, high = (D(results[k]["value"]) for k in VALUES)
        require(0 < low <= base <= high, "Resolve crossed estimates.")
        for label, inc in (("hurdle", hurdle), ("cap", cap)):
            cases[label] = forecast(x, initial, hurdle, inc, n, "fade", periods, financing)["value"]
        proxy = {k: D(str(v)) for k, v in inputs.items() if v is not None}
        cases["blended"] = forecast(proxy, initial, hurdle, mid, n, "fade", periods, financing)[
            "value"
        ]
        summary = dict(
            method=VERSION,
            inputs=inputs,
            policy=policy,
            economics=economics,
            awards=awards,
            paths=results,
            counterfactuals=cases,
            financing=financing,
            legacy_arithmetic=original["id"],
            **strings(
                recent_growth=recent,
                retention=retention,
                observed_return=economic / x["book"],
                stress=loss,
            ),
        )
        return dict(summary, id=digest(summary))
