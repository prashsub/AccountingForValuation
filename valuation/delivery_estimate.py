"""Opt-in, one-year replacement of net common and fixed deferred-unit deliveries."""

from datetime import date
from statistics import median

from .anchor import freeze
from .component_bridge import SLOTS
from .earnings_power import one_year
from .financial_store import require


def parameters(period):
    return dict(
        period=period,
        entitlement="unchanged",
        tax="pooled",
        carry="median including financing",
        payout="no-cash-dividends",
        replacement="annual net delivery at program cost",
        units="include all fixed one-for-one deferred units",
        events="no change to claim, assume refinancing within historical carry",
    )


def estimate_delivery(r, d):
    a = r["recovery"]
    at = r["cutoff"]
    end = a["balance_date"]
    ps = a["periods"]
    t = a["trailing"]
    c = ps["current"]["values"]
    cal = [ps[k]["values"] for k in SLOTS[:3]]
    v = cal[-1]
    annual = a["common_rolls"]["annual"]
    require(
        d["parameters"] == parameters(end)
        and d["reason"].strip()
        and d["evidence"] == [ps[k]["mapping"] for k in SLOTS] + sorted(a["events"])
        and not any(a[k] for k in ("issues", "missing", "limitations", "conflicts"))
        and all(not any(a["common_rolls"][k]["residuals"].values()) for k in SLOTS[2:])
        and all(x["income"] + x["tax"] == x["pretax"] > 0 for x in cal)
        and t["income"] + t["tax"] == t["pretax"]
        and min(v["sales"], t["sales"]) > 0,
        "review calibration",
    )
    for event in a["events"].values():
        if event["form"] == "8-K/A":
            require(event["original"] and event["items"] == "2.02,9.01", "guidance amendment")
        else:
            require(
                event["form"] == "8-K"
                and event["items"] in ("2.02,9.01", "5.02,9.01", "1.01,2.03,9.01"),
                "recheck events",
            )
    tax = sum(x["tax"] for x in cal) / sum(x["pretax"] for x in cal)
    count = annual["program_count"]
    delivered = annual["net"] + annual["units_change"] + count
    require(
        0 <= tax < 1
        and delivered > 0
        and count > 0
        and annual["program_cost"] > 0
        and annual["settlement_difference"] == 0,
        "delivery basis",
    )
    # Remove discretionary repurchases from the observed change in equity.
    # Keep employee surrenders. Use the same perimeter for dollars and units.
    credit = annual["proceeds"] + v["compensation"] - annual["withholding"]
    require(
        credit - annual["program_cost"] == annual["combined_credit"] - annual["flows"]["treasury"],
        "program split",
    )
    unit = annual["program_cost"] / count
    settlement = dict(
        net_credit=credit,
        net_delivery=delivered,
        program_unit_cost=unit,
        replacement=delivered * unit,
        sales=v["sales"],
        carry=median(x["pretax"] - x["operating"] for x in cal),
    )
    basis = dict(c, shares=c["shares"] + c["units"])
    f = one_year(t, basis, settlement, tax, 0, end, payout_policy="no-cash-dividends")
    require(
        abs(t["income"] + f["carry_change"] + f["tax_change"] + f["replacement"] - f["earnings"])
        < 0.01,
        "earnings bridge",
    )
    f.update(
        reported=t["income"],
        common=c["shares"],
        deferred_units=c["units"],
        method="Hold trailing sales and operating profit for one year. Use three-year median nonoperating income and pooled tax. Replace annual net deliveries at average open-market program cost, scaled by sales. Assume no cash dividends, unrelated direct movements or new OCI. Count all deferred units one-for-one.",
    )
    f["alternatives"]["Keep recorded compensation"] = f["normalized"]
    f["cash_before_financing"] = t["cash_flow"] - t["cash_capex"]
    f["cash_after_replacement"] = (
        f["cash_before_financing"] - settlement["replacement"] * t["sales"] / v["sales"]
    )
    q = ps["current"]["source"]["acc"]
    r.update(
        forecast=f,
        status="indicative",
        entitlement=dict(basis="unchanged", period=end),
        interim=dict(
            quarter=dict(end=end), day_count=(date.fromisoformat(at) - date.fromisoformat(end)).days
        ),
        profile=dict(
            issuer=r["issuer"],
            security=d["security"],
            quarter=q,
            accession=ps["annual"]["source"]["acc"],
        ),
        warnings=[
            f"Use {c['shares']:,} reported shares plus {c['units']:,} deferred units as common equivalents. Actual vesting and future exercise prices can differ. Reported share totals may differ from issued less treasury within filing precision.",
            "No mechanical debt draw assumed. Rate, refinancing, award and subsequent event risks remain. The replacement proxy includes withholding and does not project discretionary buybacks.",
            f"Trailing operating cash less capex is ${f['cash_before_financing'] / 1e9:.3f}bn. Less illustrative replacement it is ${f['cash_after_replacement'] / 1e9:.3f}bn before any plan proceeds or employee tax settlement. This is not a debt capacity test.",
            d["exclusions"],
        ],
    )
    r["anchors"] = freeze(
        r,
        dict(version="level-residual-1", assumed=True, accession=q, cutoff=at, reason=d["reason"]),
    )
    r["anchors"]["basis"] = (
        "Quarter-end equity per common equivalent carried ACT/365 with unchanged rights. Level residual earnings after one year."
    )
