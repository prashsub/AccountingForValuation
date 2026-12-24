"""Experimental clean-surplus paths. Inputs are reviewed economic observations, never prices."""

from datetime import date
from decimal import Context, localcontext
from decimal import Decimal as D
from math import isclose

from .bundles import check
from .history import digest
from .model import project
from .observations import amount
from .purchase import VALUES, operand

METHOD = "common-reinvestment-1"


def dated_stub(end, session, declared, record, payable):
    start, finish, announcement, holder, payment = map(
        date.fromisoformat, (end, session, declared, record, payable)
    )
    days = (finish - start).days
    check(
        announcement <= start < holder <= payment < finish and 0 < days < 92,
        "require ex-entitlement and short stub",
    )
    return days


def anchors(reported, adjusted, election):
    check(election in ("retain", "strip"), "explicit persistence election")
    if election == "strip":
        check(adjusted is not None, "missing after-tax bridge")
        return adjusted
    return reported


def strings(**fields):
    return {k: amount(v) for k, v in fields.items()}


def verify(left, right):
    check(
        isclose(float(left), float(right), rel_tol=1e-10, abs_tol=1e-9),
        "distribution or kernel bridge",
    )


def roll(b, income, fraction, x, *, stub=False):
    # Recurring equity compensation is already expensed. Buy back only the new
    # shares. Offset issuance and direct credits once against that gross spend.
    scale = income / x["annual"]
    separate = "replacement" in x
    units = (x["days"] / 365 if stub else D(1)) if separate else scale
    issued = x["issued"] * units
    proceeds = x["proceeds"] * scale
    compensation = x["credit"] * scale
    other = x["other"] * scale
    reduction = x["stock"] - x["cover"] if stub else D(0)
    retired = issued + reduction
    if separate:
        # Hold annual unit volumes steady. Let per-unit cash costs scale with earnings.
        buy = x["replacement"] * scale + reduction * x["unit_cost"]
    else:
        buy = retired * x["unit_cost"]
    dividend = D(0) if stub else income * fraction
    owner_income = income + compensation + other + proceeds - issued * x["unit_cost"]
    if separate:
        owner_income = (
            income
            + compensation
            + other
            + proceeds
            - x["replacement"] * scale
            - x["withholding"] * scale
        )
    retained = owner_income - dividend - reduction * x["unit_cost"]
    end = b + retained
    check(
        0 < retained < income and issued > 0 and retired > 0 and end > b,
        "retention or share policy",
    )
    extra = {}
    if separate:
        cash = x["withholding"] * scale
        extra = dict(withholding=cash, vested=x["vested"] * units, espp=x["espp"] * units)
        verify(b + income + proceeds + compensation + other - buy - cash - dividend, end)
    else:
        verify(b + income + proceeds + compensation + other - buy - dividend, end)
    opening_shares = x["stock"] if stub else x["cover"]
    verify(opening_shares + issued - retired, x["cover"])
    return strings(
        opening=b,
        earnings=income,
        dividends=dividend,
        issues=proceeds,
        repurchases=buy,
        compensation=compensation,
        other=other,
        owner_earnings=owner_income,
        reinvested=retained,
        closing=end,
        shares_in=opening_shares,
        issued=issued,
        retired=retired,
        shares_out=x["cover"],
        **extra,
    )


def path(x, initial, rate, increment, years, expire):
    shares = x["cover"]
    fraction = x["declared"] / x["annual"]
    stub = None
    if "days" in x:
        stub = roll(x["book"], initial * x["days"] / 365, fraction, x, stub=True)
        if "stub_carry" in x:
            for field in ("owner_earnings", "earnings", "closing", "reinvested"):
                stub[field] = amount(D(stub[field]) + x["stub_carry"])
            stub["financing_net"] = amount(x["stub_carry"])
        start = b = D(stub["closing"])
        stub_rate = (1 + rate) ** (x["days"] / 365) - 1
        stub.update(
            strings(
                charge=x["book"] * stub_rate,
                residual=D(stub["owner_earnings"]) - x["book"] * stub_rate,
                net_distribution=(x["stock"] - shares) * x["unit_cost"],
            )
        )
    else:
        start = b = x["book"]
    # Increment measures additional economic earnings, net of share replacement.
    one = roll(b, initial, fraction, x)
    conversion = D(one["owner_earnings"]) / initial
    income = initial + (start - x["book"]) * increment / conversion
    schedule = []
    flows = []
    residual_pv = payout_pv = D(0)
    for t in range(1, years + 1):
        row = roll(b, income, fraction, x)
        economic = D(row["owner_earnings"])
        distribution = D(row["dividends"])
        flows.append((float(economic), float(distribution)))
        residual = economic - b * rate
        factor = (1 + rate) ** t
        residual_pv += residual / factor
        payout_pv += distribution / factor
        delta = increment * D(row["reinvested"])
        schedule.append(
            dict(
                year=t,
                **row,
                **strings(
                    charge=b * rate,
                    residual=residual,
                    pv=residual / factor,
                    growth=delta / economic,
                    incremental_earnings=delta,
                ),
            )
        )
        b = D(row["closing"])
        income += delta / conversion
    # Flat residual: all new investment subsequently earns its hurdle.
    # Holding book constant and paying out next economic earnings is equivalent.
    check(residual > 0, "unsupported negative terminal premium")
    premium = residual / rate
    continuing = D(0) if expire else premium
    terminal_income = b * rate + (D(0) if expire else residual)
    # Last explicit reinvestment does not earn the path spread forever.
    schedule[-1].update(
        strings(
            incremental_earnings=terminal_income - economic, growth=terminal_income / economic - 1
        )
    )
    expiry = start + residual_pv
    aggregate = expiry + continuing / factor
    distributions = payout_pv + terminal_income / rate / factor
    verify(aggregate, distributions)
    # Check timing back to the ex-declaration opening, before any stub buyback.
    if stub:
        verify(
            (aggregate + D(stub["net_distribution"])) / (1 + stub_rate),
            x["book"] + (D(stub["residual"]) + aggregate - start) / (1 + stub_rate),
        )
    kernel = project(float(start), flows, float(rate), expire=expire)
    verify(kernel.value, aggregate)
    verify(kernel.dividend_value, distributions)
    for k, row in zip(kernel.years, schedule, strict=True):
        verify(k.closing, row["closing"])
        verify(k.residual, row["residual"])
    return dict(
        stub=stub,
        years=schedule,
        terminal="expiry" if expire else "flat residual",
        **strings(
            value=aggregate / shares,
            distribution_value=distributions / shares,
            expiry=expiry / shares,
            persistent=(expiry + premium / factor) / shares,
            terminal_income=terminal_income,
            terminal_fraction=continuing / factor / aggregate,
            terminal_pv=continuing / factor,
            increment=increment,
            rate=rate,
            anchor=initial,
            opening_per_share=start / shares,
            explicit_pv=residual_pv / shares,
        ),
    )


def validate_policy(inputs, policy):
    """Shared restrictions for the two dated reinvestment experiments only."""
    x = {k: operand(str(v)) for k, v in inputs.items() if v is not None}
    check(
        policy["method"] == METHOD
        and policy["awards"] == "offset-at-annual-cost"
        and policy["oci"] == "no-directional-drift"
        and (
            (policy["stub"] == "actual-365-cum" and 0 < x["days"] < 92)
            or (
                policy["stub"] == "reporting-anchor"
                and "days" not in x
                and x["stock"] == x["cover"]
            )
        )
        and policy["terminal"] == "expire-low-flat-others",
        "unsupported treatment",
    )
    years = policy["years"]
    check(type(years) is int and 2 <= years <= 10, "explicit horizon")
    rates = [operand(v) for v in policy["rates"]]
    check(
        len(rates) == 3
        and 0 < rates[0] < rates[1] < rates[2] < 1
        and all(len(r.as_tuple().digits) <= 28 for r in rates),
        "equity hurdles",
    )
    check(
        x["stock"] >= x["cover"] > 0
        and x["annual"] > x["declared"] > 0
        and x["unit_cost"] > 0
        and x["proceeds"] > 0
        and x["issued"] > 0
        and x["credit"] > 0
        and x["book"] > 0,
        "economics",
    )
    hurdle = rates[1]
    selected = anchors(x["trailing"], x.get("adjusted"), policy["investment"])
    level = selected
    loss = max(x["current_adjustment"], x["prior_adjustment"])
    check(level > loss > 0, "stress")
    return x, years, rates, hurdle, level, loss


def scenarios(inputs, policy):
    """Compute one dated thesis with fixed operations across rate sensitivities."""
    with localcontext(Context(prec=50)):
        x, years, rates, hurdle, level, loss = validate_policy(inputs, policy)
        run_rate = roll(x["book"], level, x["declared"] / x["annual"], x)
        economic = D(run_rate["owner_earnings"])
        retention = D(run_rate["reinvested"]) / economic
        recent = x["current_core"] / x["prior_core"] - 1
        ceiling = min(economic / x["book"], recent / retention)
        check(0 < hurdle < ceiling, "no supported spread")
        increments = (hurdle, (hurdle + ceiling) / 2, ceiling)
        # Stress one further loss like the larger observed quarterly loss,
        # after tax. Do not use the later annual adjustment for earlier periods.
        levels = (level - loss, level, level)
        results = {}
        for i, name in enumerate(VALUES):

            def run(r):
                return path(x, levels[i], r, increments[i], years, i == 0)

            result = run(hurdle)
            result["sensitivity"] = {amount(r): run(r)["value"] for r in rates}
            results[name] = result
        low, base, high = [D(results[k]["value"]) for k in VALUES]
        check(0 < low <= base <= high, "crossed scenario labels")
        summary = dict(
            method=METHOD,
            inputs=inputs,
            policy=policy,
            paths=results,
            **strings(
                recent_growth=recent,
                retention=retention,
                observed_return=economic / x["book"],
                stress=loss,
            ),
        )
        return dict(summary, id=digest(summary))
