"""One plain senior note offering, reconciled across vintages. No rate downloads."""

import re
from datetime import date, datetime
from decimal import Decimal as D

from .event_evidence import require
from .observations import amount
from .quarter_roles import day_label

M = 1000000
NUM = r"([\d,]+)"
DAY = r"([a-z]+ \d+, \d{4})"


def single(pattern, s):
    (m,) = re.findall(pattern, s)
    return m


def num(s):
    return int(s.replace(",", ""))


def iso(day):
    return datetime.strptime(day, "%B %d, %Y").date().isoformat()


def reconcile(face, before, expenses, old, new, equity, adjusted):
    """USD millions at the capitalization table's stated precision."""
    net = before - expenses
    require(
        0 < net < before <= face and round(net) == new - old and equity == adjusted > 0,
        "Reconcile the final proceeds and capitalization columns without changing equity.",
    )
    return net


def elapsed(start, end):
    # Short first month and like-day anniversaries. Reject month-end ambiguities.
    require(start < end and max(start.day, end.day) < 29, "Check the interest calendar.")
    return (end.year - start.year) * 360 + (end.month - start.month) * 30 + end.day - start.day, (
        end - start
    ).days


def floating_index(start, end, days):
    require(
        start and end and days and min(start, end, days) > 0,
        "Require both observation dates and SOFR indices.",
    )
    return ((D(end) / D(start) - 1) * 360 / days).quantize(D(".0000001"))


def series(pricing, final, issued, bond, settlement):
    table = single(r"price to public \(1\) underwriting discounts (.*?) \(1\) plus accrued", final)
    cells = re.findall(
        r"per (\d{4}(?: floating rate)?) note ([\d.]+) % ([\d.]+) % ([\d.]+) % total \$ "
        + NUM
        + r" \$ "
        + NUM
        + r" \$ "
        + NUM,
        table,
    )
    require(
        cells and len(cells) == table.count(" per ") == len({r[0] for r in cells}),
        "Resolve all price rows.",
    )
    notes = []
    for key, price, discount, net_pct, gross, uw, net in cells:
        gross, uw, net = map(num, (gross, uw, net))
        title = key + " notes"
        prices = [num(x) for x in re.findall(title + r": \$" + NUM, pricing)]
        principal, priced, proceeds = prices
        require(priced == gross, "Recheck pricing gross proceeds.")
        check_pct = single(title + r": ([\d.]+) ?% of principal amount", pricing)
        require(
            check_pct == price
            and proceeds == net == gross - uw
            and principal > 0
            and all(
                D(a) * principal == 100 * b
                for a, b in ((price, gross), (discount, uw), (net_pct, net))
            ),
            "Tie each series to the pricing sheet and final underwriting columns.",
        )
        maturity = single("stated maturity of principal of the " + title + " shall be " + DAY, bond)
        require(
            title + ": " + maturity in pricing
            and title + " will mature on " + maturity in final
            and "issue $" + f"{principal:,} aggregate principal amount of " + title in bond,
            "Verify the indenture amounts and maturity dates.",
        )
        if "floating" in key:
            bps = single(
                title + r" will bear interest at a floating rate,[^.]+?plus (\d+) basis points",
                bond,
            )
            require(
                re.search(
                    title
                    + r": the interest rate for any interest period will be compounded sofr.{0,370}?plus "
                    + bps
                    + " basis points",
                    pricing,
                )
                and re.search(
                    title
                    + r" will bear interest at a floating rate,[^.]+?plus "
                    + bps
                    + " basis points",
                    final,
                ),
                "Verify the floating reset spread.",
            )
            description = "floating rate"
            coupon = None
            spread = amount(D(bps) / 10000)
        else:
            pct = single(title + r": ([\d.]+)% per annum", pricing)
            description = pct + "%"
            require(
                title
                + " will bear interest (computed on the basis of a 360-day year consisting of twelve 30-day months) from "
                + settlement
                + " at the rate of "
                + pct
                + "% per annum"
                in bond,
                "Confirm fixed interest dates and rate.",
            )
            coupon = amount(D(pct) / 100)
            spread = None
        term = f"${principal:,} aggregate principal amount of "
        label = description + " notes due " + key[:4]
        require(
            term + label in final and term + "the company’s " + label in issued,
            "Tie the definitive series to the issuance filing.",
        )
        notes.append(
            dict(
                series=title,
                face=principal,
                public=gross,
                discount=uw,
                before=net,
                maturity=iso(maturity),
                coupon=coupon,
                spread=spread,
            )
        )
    require(
        len(notes)
        == bond.count("exchangeable for a like principal amount of notes of this series")
        == issued.count("aggregate principal amount of the company’s "),
        "Resolve denomination and conversion terms for every series.",
    )
    return notes


def offering(src):
    pre = src.read("preliminary", "424B2")
    pricing = src.read("pricing", "FWP")
    final = src.read("final", "424B2", attachment=True)
    issued = src.read("issued", "8-K")
    bond = src.read("indenture", "8-K", attachment=True)
    info = src.used
    roles = ("preliminary", "pricing", "final", "issued")
    stamps = [instant_key(src.sources[k]) for k in roles]
    require(
        stamps == sorted(set(stamps))
        and info["issued"]["acc"] == info["indenture"]["acc"]
        and info["preliminary"]["acc"] != info["final"]["acc"]
        and "preliminary prospectus supplement is not complete" in pre
        and "preliminary prospectus supplement is not complete" not in final
        and final.startswith("424b2 1 " + info["final"]["name"])
        and bond.startswith("ex-4.1 ")
        and info["indenture"]["name"] in src.links["issued"],
        "Separate the incomplete supplement, pricing, definitive supplement and attached indenture.",
    )
    reg = single(r"registration statement no. (\d+-\d+)", pricing[:300])
    issuer = single(r"issuer: (.*?) title of securities:", pricing)
    require(
        all(reg in v[:320] for v in (pre, final))
        and all(issuer in v for v in (pre, final, issued, bond)),
        "Resolve issuer and registration across vintages.",
    )
    settlement = single(r"settlement date \(t\+\d+\): " + DAY, pricing)
    require(
        "notes have been issued" in issued
        and "dated as of " + settlement in issued
        and "dated as of " + settlement in bond
        and "from " + settlement in final
        and iso(settlement) <= info["issued"]["filed"] <= src.cutoff
        and "notes shall be senior unsecured debt" in bond
        and "payable in u.s. dollars" in bond
        and not re.search("convert|common stock|exchangeable (?!for a like principal amount)", bond)
        and "general corporate purposes" in final,
        "Verify settlement, ranking, cash payment, conversion and deployment.",
    )
    notes = series(pricing, final, issued, bond, settlement)
    first = single(r"initial interest period shall be " + DAY, bond)
    require(
        "actual number of days elapsed over a 360-day year" in bond
        and "two u.s. government securities business days preceding the first date" in bond
        and "two u.s. government securities business days preceding the latter" in bond
        and "less than zero" in bond
        and iso(first) < iso(settlement),
        "Verify SOFR observation and day-count terms.",
    )
    actual, new, equity, adjusted = map(
        num,
        single(
            r"total debt " + NUM + " " + NUM + " total stockholders. equity " + NUM + " " + NUM,
            final,
        ),
    )
    cost = D(
        single(
            r"expenses of the offering, not including underwriting discounts, are estimated to be approximately \$([\d.]+) million",
            final,
        )
    )
    total = sum(n["face"] for n in notes)
    proceeds = sum(n["before"] for n in notes)
    net = reconcile(D(total) / M, D(proceeds) / M, cost, actual, new, equity, adjusted)
    require(
        f"${total:,} " + issuer in final
        and "as of " + day_label(src.snapshot["period"]) + " actual as adjusted (in millions)"
        in final,
        "Tie face and capitalization date.",
    )
    rates = re.findall(r"\d{4} notes: [\d+\-]+ / ([\d.]+)%", pricing)
    require(len(rates) == sum(n["coupon"] is not None for n in notes), "Check benchmark yields.")
    return dict(
        settled=iso(settlement),
        observation_start=iso(first),
        series=notes,
        face=total,
        before=proceeds,
        expense=amount(cost * M),
        net=amount(net * M),
        debt=[actual * M, new * M],
        equity=equity * M,
        fixed_coupon=amount(sum(n["face"] * D(n["coupon"]) for n in notes if n["coupon"])),
        short=amount(D(rates[0]) / 100),
        long=amount(max(map(D, rates)) / 100),
    )


def instant_key(row):
    from .observations import instant

    return instant(row["accepted"])


def carry(terms, cutoff, tax, *, deployment, reset):
    """Conditional reserve through contractual maturities. Year 0 is the stub."""
    from .forecast import strings, verify

    issue = date.fromisoformat(terms["settled"])
    session = date.fromisoformat(cutoff)
    require(
        0 < tax < 1 and deployment >= 0 and reset > 0 and issue < session,
        "Verify accrual and deployment assumptions.",
    )
    calendar = {}
    for note in terms["series"]:
        face = D(note["face"])
        costs = face - note["before"] + D(terms["expense"]) * face / terms["face"]
        proceeds = face - costs
        maturity = date.fromisoformat(note["maturity"])
        life = (maturity - issue).days
        start = issue
        annual = D(note["coupon"]) if note["coupon"] else reset + D(note["spread"])
        year = 0
        while start < maturity:
            end = min(session.replace(year=session.year + year), maturity)
            fixed, actual = elapsed(start, end)
            row = calendar.setdefault(
                year,
                dict(fixed=D(0), floating=D(0), amortization=D(0), income=D(0), redemption=D(0)),
            )
            if note["coupon"]:
                row["fixed"] += face * annual * fixed / 360
            else:
                row["floating"] += face * annual * actual / 360
            row["amortization"] += costs * actual / life
            row["income"] += proceeds * deployment * actual / 365
            if end == maturity:
                row["redemption"] += face
            year += 1
            start = end
    verify(sum(r["amortization"] for r in calendar.values()), D(terms["face"]) - D(terms["net"]))
    require(
        sum(r["redemption"] for r in calendar.values()) == terms["face"],
        "Reconcile principal at runoff.",
    )
    result = []
    for year, row in sorted(calendar.items()):
        pretax = row["income"] - row["fixed"] - row["floating"] - row["amortization"]
        result.append(dict(year=year, **strings(**row, tax=pretax * tax, net=pretax * (1 - tax))))
    return dict(
        schedule=result,
        accrual_days=list(elapsed(issue, session)),
        **strings(deployment=deployment, reset=reset, tax=tax),
    )
