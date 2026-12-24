"""Conditional economics for an established operating business, in unscaled USD."""

from dataclasses import asdict
from decimal import Decimal as D
from decimal import localcontext
from statistics import median

from .bundles import check
from .model import numbers, project

POLICIES = ("expiry", "finite", "persistent", "incremental")
HORIZON = 5


def terminal_income(policy, i, n, book, rate, legacy, premium):
    """Full payout and fixed book. Model the treatment of installed rents explicitly."""
    check(policy in POLICIES and 1 <= i <= n, "continuation")
    if policy == "expiry":
        return rate * book
    if policy == "persistent":
        return rate * book + premium
    floor = legacy if policy == "incremental" else 0
    return rate * book + floor + (premium - floor) * (n - i) / n


def economics(report):
    data = report["history"]["rows"]
    v = [x["values"] for x in data]
    last = v[-1]
    s = report["statement"]["reported"]
    a = report["proxy"]["settlement"]
    # Maintain shares. Scale only the discretionary program, not net vesting taxes.
    replacement = a["program"] * s["issued_shares"] / a["retired"]
    withheld = a["debit"] - a["program"]
    credit = last["compensation"]
    check(
        credit
        == int(
            report["statement"]["presentation"]["roll"]["components"][
                "CommonStocksIncludingAdditionalPaidInCapital"
            ][3]["value"]
        ),
        "credit",
    )
    return dict(
        sales=last["sales"],
        shares=last["shares"],
        book=last["book"],
        plant=last["plant"],
        debt=last["debt"] + last["current"],
        carry=median(x["pretax"] - x["operating"] for x in v[-3:]),
        depreciation_rate=last["depreciation"] / v[-2]["plant"],
        plant_intensity=(last["plant"] - v[-4]["plant"]) / (last["sales"] - v[-4]["sales"]),
        credit=credit,
        withheld=withheld,
        replacement=replacement,
        issued=s["issued_shares"],
        proceeds=s["issues"],
        reported=last["income"],
    )


def operating(x, margin, tax, capital, retention):
    """Year-end funded additions become productive the following year."""
    numbers(margin, tax, capital, retention)
    check(
        0 < tax < 1
        and 0 < margin < 1
        and 0 < retention < 1
        and capital >= x["plant_intensity"] > 0,
        "business drivers",
    )
    net_settlement = x["credit"] + x["proceeds"] - x["withheld"] - x["replacement"]
    contribution = margin * (1 - tax) + net_settlement / x["sales"]
    marginal = contribution / capital
    income = x["sales"] * contribution + x["carry"] * (1 - tax)
    check(0 < income and 0 < marginal, "unprofitable case")
    book, sales, plant = x["book"], x["sales"], x["plant"]
    schedule = []
    for t in range(1, HORIZON + 1):
        scale = sales / x["sales"]
        op = sales * margin
        net = (op + x["carry"]) * (1 - tax)
        owner = net + net_settlement * scale
        invested = owner * retention
        added = invested / capital
        plant_add = added * x["plant_intensity"]
        depreciation = plant * x["depreciation_rate"]
        pay = owner - invested
        check(abs(owner - (income + (book - x["book"]) * marginal)) < 0.01, "funding bridge")
        schedule.append(
            dict(
                year=t,
                sales=sales,
                operating=op,
                net=net,
                owner=owner,
                legacy=income,
                new_income=owner - income,
                dep=depreciation,
                plant=plant,
                gross_plant=plant_add + depreciation,
                other_investment=invested - plant_add,
                reinvestment=invested,
                payout=pay,
                opening=book,
                closing=book + invested,
                growth=added / sales,
                incremental_return=marginal,
                roe=owner / book,
                debt_to_equity=x["debt"] / book,
                issued=x["issued"] * scale,
                retired=x["issued"] * scale,
                shares=x["shares"],
                credit=x["credit"] * scale,
                replacement=x["replacement"] * scale,
                withheld=x["withheld"] * scale,
                proceeds=x["proceeds"] * scale,
            )
        )
        book += invested
        sales += added
        plant += plant_add
    return schedule


def distributions(x, rows, rate, policy, duration):
    """Independent Decimal cash computation, including a direct perpetuity of distributions."""
    from decimal import Context

    with localcontext(Context(prec=45)) as ctx:
        ctx.prec = 45
        r = D(str(rate))
        discount = 1 + r
        book = D(x["book"])
        value = D(0)
        for i, y in enumerate(rows, 1):
            cash = sum(D(str(y[k])) for k in ("net", "proceeds", "credit")) - sum(
                D(str(y[k])) for k in ("replacement", "withheld", "reinvestment")
            )
            value += cash / discount**i
            book += D(str(y["reinvestment"]))
            check(abs(book - D(str(y["closing"]))) < D(".01"), "cash roll")
        legacy = D(str(rows[0]["owner"]))
        start = legacy + (book - D(x["book"])) * D(str(rows[-1]["incremental_return"]))
        if policy == "incremental":
            end = legacy + r * (book - D(x["book"]))
        elif policy == "persistent":
            end = start
        else:
            end = book * r
        for i in range(1, duration + 1):
            cash = end if policy == "expiry" else start + (end - start) * i / duration
            value += cash / discount ** (len(rows) + i)
        return float((value + end / r / discount ** (len(rows) + duration)) / x["shares"])


def price_free(x, *, rate, policy, duration, **drivers):
    numbers(rate)
    check(rate > 0 and type(duration) is int and 1 <= duration <= 30, "duration")
    plan = operating(x, **drivers)
    shares = x["shares"]
    flows = [(y["owner"], y["payout"]) for y in plan]
    book = plan[-1]["closing"]
    legacy = plan[0]["owner"] - rate * x["book"]
    premium = legacy + (book - x["book"]) * (plan[-1]["incremental_return"] - rate)
    for i in range(1, duration + 1):
        y = terminal_income(policy, i, duration, book, rate, legacy, premium)
        check(y > 0, "terminal payout")
        flows.append((y, y))
    result = project(x["book"], flows, rate)
    ddm = distributions(x, plan, rate, policy, duration)
    check(abs(result.value / shares - ddm) < 0.01, "distribution parity")
    explicit = sum(y.pv for y in result.years[:HORIZON])
    tail = result.pv_tail + sum(y.pv for y in result.years[HORIZON:])
    return dict(
        opening=x["book"],
        shares=shares,
        rate=rate,
        operating=plan,
        years=[
            dict(asdict(y), charge=rate * y.opening, roe=y.earnings / y.opening, shares=shares)
            for y in result.years
        ],
        value=result.value / shares,
        distribution_check=ddm,
        explicit_pv=explicit,
        continuation=f"{policy} over {duration} years then constant residual, full payout from year six",
        terminal_fraction=tail / result.value,
        pv_tail=tail,
        stationary_pv=result.pv_tail,
        policy=policy,
        duration=duration,
        legacy_residual=legacy,
        year_six_before_fade=premium + rate * book,
    )


def calibration(report, rates):
    """Reconstruct the three dated research cases without any market input."""
    v = [row["values"] for row in report["history"]["rows"]]
    last = v[-1]
    s = report["statement"]["reported"]
    tax = sum(x["tax"] for x in v[-3:]) / sum(x["pretax"] for x in v[-3:])
    margins = [x["operating"] / x["sales"] for x in v]
    mid = sum(x["operating"] for x in v[-3:]) / sum(x["sales"] for x in v[-3:])
    added = last["sales"] - v[-4]["sales"]
    check(added > 0 and all(b["sales"] > a["sales"] for a, b in zip(v, v[1:])), "sales history")
    capital = (last["book"] - v[-4]["book"]) / added
    peak = max((b["book"] - a["book"]) / (b["sales"] - a["sales"]) for a, b in zip(v, v[1:]))
    plant = (last["plant"] - v[-4]["plant"]) / added
    return {
        k: dict(
            rate=rates[k],
            margin=m,
            capital=c,
            tax=tax,
            retention=1 - s["dividends"] / s["income"],
            policy=policy,
            duration=HORIZON,
        )
        for k, m, c, policy in (
            ("bear", min(margins), peak, "finite"),
            ("base", mid, capital, "incremental"),
            ("bull", max(margins), plant, "persistent"),
        )
    }


def run(report, profile):
    cases = profile["cases"]
    check(
        set(cases) == {"bear", "base", "bull"}
        and profile["basis"] == "operating"
        and profile["assistance"].strip()
        and profile["rationale"].strip(),
        "profile",
    )
    if "revision" not in profile:
        check(
            cases == calibration(report, {k: c["rate"] for k, c in cases.items()}),
            "revalidate assumptions",
        )
    x = economics(report)
    paths = {}
    rates = sorted({p["rate"] for p in cases.values()})
    check(
        len(rates) == 3 and rates == [cases[k]["rate"] for k in ("bull", "base", "bear")], "hurdles"
    )
    for name, settings in cases.items():
        result = price_free(x, **settings)
        grid = []
        for rate in rates:
            for policy in POLICIES:
                for duration in (
                    (settings["duration"], settings["duration"] * 2)
                    if policy in ("finite", "incremental")
                    else (settings["duration"],)
                ):
                    trial = price_free(
                        x, **dict(settings, rate=rate, policy=policy, duration=duration)
                    )
                    grid.append(
                        {
                            k: trial[k]
                            for k in (
                                "rate",
                                "policy",
                                "duration",
                                "value",
                                "distribution_check",
                                "terminal_fraction",
                            )
                        }
                    )
        paths[name] = dict(result, grid=grid, inputs=x)
    check(
        0 < paths["bear"]["value"] < paths["base"]["value"] < paths["bull"]["value"],
        "scenario order",
    )

    def isolated(k, name):
        return price_free(x, **dict(cases["base"], **{k: cases[name][k]}))["value"]

    return paths, {k: isolated(k, "bull") - isolated(k, "bear") for k in cases["base"]}
