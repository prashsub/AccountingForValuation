"""A conditional one-year estimate for verified combined-capital statements."""

from decimal import Decimal
from statistics import median

from .anchor import freeze
from .bundles import check
from .claim_roll import radius
from .decisions import day
from .earnings_power import one_year


def match(presentation, treatment):
    return (presentation, treatment) in (
        (None, "treasury-proxy"),
        ("deferred-units", "net-delivery"),
        ("employee-plan", "vesting-proxy"),
        ("combined-capital", "combined-replacement"),
    )


def program(rows):
    """Use one reported program for both amounts. Never sum overlapping program disclosures."""
    names = ("StockRepurchasedDuringPeriodShares", "StockRepurchasedDuringPeriodValue")
    check(
        len(rows) == 2
        and {r["concept"] for r in rows} == set(names)
        and len({r["member"] for r in rows}) == 1,
        "ambiguous repurchases",
    )
    amounts = {r["concept"]: Decimal(r["value"]) for r in rows}
    check(all(v == v.to_integral_value() and v > 0 for v in amounts.values()), "program units")
    return tuple(int(amounts[k]) for k in names)


def combined(r, d):
    """Apply the existing discretionary-program replacement calculation to a dated roll."""
    accounts = r["recovery"]
    ps = accounts["periods"]
    t = accounts["trailing"]
    rolls = accounts["common_rolls"]
    at = r["cutoff"]
    date = accounts["balance_date"]
    options = d["parameters"]
    annual = ps["annual"]
    v = annual["values"]
    current = ps["current"]["values"]
    check(
        not accounts["issues"]
        and not accounts["missing"]
        and not accounts["conflicts"]
        and rolls["annual"]["gross_activity"] == "verified"
        and all(not any(rolls[k]["residuals"].values()) for k in ("annual", "current", "prior"))
        and d["evidence"]
        == [ps[k]["mapping"] for k in ("oldest", "previous", "annual", "prior", "current")]
        and options
        == dict(
            period=date,
            entitlement="unchanged",
            tax="pooled",
            carry="median",
            payout="repeat declarations",
            replacement="annual program",
            events="reviewed",
        )
        and d["reason"].strip(),
        "review economic scope",
    )
    cal = [ps[k]["values"] for k in ("oldest", "previous", "annual")]
    check(all(x["income"] + x["tax"] == x["pretax"] > 0 for x in cal), "tax basis")
    tax = sum(x["tax"] for x in cal) / sum(x["pretax"] for x in cal)
    counts, spent = program(annual["program_facts"])
    withheld = rolls["annual"]["retirement"] - spent
    check(
        counts == v["repurchased"]
        and v["issued_new"] >= 0
        and withheld >= 0
        and abs(withheld - v["withheld_cash"]) <= radius(annual["withholding_evidence"]),
        "recheck retirement, withholding or delivery",
    )
    check(
        0 <= tax < 1
        and min(v["sales"], t["sales"]) > 0
        and t["cash_flow"] - t["cash_capex"] >= t["declared"] > 0,
        "cash coverage",
    )
    settlement = dict(
        credit=v["compensation"],
        proceeds=v["issuance_cash"],
        withheld=withheld,
        sales=v["sales"],
        replacement=spent * v["issued_new"] / counts,
        carry=median(x["pretax"] - x["operating"] for x in cal),
    )
    forecast = one_year(t, current, settlement, tax, t["declared"], date)
    quarter = ps["current"]["source"]["acc"]
    profile = dict(
        issuer=r["issuer"],
        security=d["security"],
        quarter=quarter,
        accession=annual["source"]["acc"],
    )
    interim = dict(quarter=dict(end=date), day_count=(day(at) - day(date)).days)
    policy = dict(
        version="level-residual-1", assumed=True, accession=quarter, cutoff=at, reason=d["reason"]
    )
    r.update(
        forecast=forecast,
        profile=profile,
        interim=interim,
        status="indicative",
        entitlement=dict(basis="unchanged", period=date),
        warnings=[
            "Conditional on holding net shares flat at annual program economics. Gross interim award deliveries may be unresolved.",
            "Confirm subsequent events and distribution rights. The estimate excludes new transactions and funding changes.",
        ],
    )
    r["anchors"] = freeze(r, policy)
    r["anchors"]["basis"] = (
        "Period-end common equity and outstanding shares carried ACT/365. "
        "Assumes unchanged distribution rights and level residual earnings after one forward year. "
        "The program reserve represents the cost of maintaining the share count."
    )
