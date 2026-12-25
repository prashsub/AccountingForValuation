"""Assisted award reserve on reported common or participating treasury bridges."""

from statistics import median

from .anchor import freeze
from .bundles import check
from .decisions import day
from .earnings_power import one_year


def detached(event, end, at, rate):
    paid = day(event["payment"])
    check(
        day(end)
        < day(event["declared"])
        <= day(event["ex"])
        == day(event["record"])
        <= paid
        <= day(at)
        and type(event["amount"]) in (int, float)
        and event["amount"] > 0,
        "review ex-date and payment",
    )
    return event["amount"] * (1 + rate) ** ((day(at) - paid).days / 365)


def replacement(cost, units):
    check(
        cost.get("debit", 0) > 0 and cost.get("bought", 0) > 0 and units > 0,
        "positive program required",
    )
    return cost["debit"] * units / cost["bought"]


def funding(cash, investment, payout, reserve):
    check(
        investment > 0 and cash - investment >= payout + reserve,
        "insufficient cash after investment, payout and reserve",
    )
    return cash - investment - payout - reserve


def assess(r, decision):
    a = r["recovery"]
    t = a["trailing"]
    p = decision["parameters"]
    event = {k: p[k] for k in ("declared", "ex", "record", "payment", "amount")}
    end, at = a["balance_date"], r["cutoff"]
    check(
        not a["conflicts"] and end == p["period"] and len(set(decision["evidence"])) >= 3,
        "review selected evidence",
    )
    v = {k: x["values"] for k, x in a["periods"].items()}
    cal = [v[k] for k in ("oldest", "previous", "annual")]
    part = p["presentation"] == "participating"
    for k, x in v.items():
        check(
            x["pretax"] > 0 and x["pretax"] == x["tax"] + (x["income"] if part else x["profit"]),
            "pretax bridge",
        )
        if k in ("current", "prior", "annual"):
            numerator = x["allocated"] if part else x["income"]
            check(
                x["diluted"] >= x["basic"] > 0
                and all(
                    abs(numerator / x[n] - x[e]) <= 0.005
                    for n, e in (("basic", "eps"), ("diluted", "diluted_eps"))
                ),
                "EPS basis",
            )
    tax = sum(x["tax"] for x in cal) / sum(x["pretax"] for x in cal)
    check(0 <= tax < 1, "pooled tax")
    if part:
        check("participating" in r and "share_review" not in r, "participating claim required")
        b = r["participating"]
        rows = b["periods"]
        annual = rows["annual"]
        shares = rows["current"]["shares"]
        gross = annual["gross_awards"]
        units = gross["options"] + gross["units"]
        check(units >= annual["treasury_delivery"] > 0, "gross award count")
        credit = annual["service_credit"] + annual["proceeds"]
        outside = b["trailing"]["allocation"]
        check(
            t["income"] - outside == t["allocated"] and b["trailing"]["distribution"] == t["paid"],
            "common income and payout",
        )
        capex = t["cash_capex"]
    else:
        check(
            p["presentation"] == "net-awards"
            and r.get("share_review", {}).get("method") == "net-awards"
            and "participating" not in r,
            "net award claim required",
        )
        rows = r["share_review"]["periods"]
        check(
            all(
                x["within_rounding"]
                and x["counts"]["state"] == "confirmed"
                and x["book_remainder"] == 0
                for x in rows.values()
            ),
            "unresolved movement",
        )
        annual = rows["annual"]
        shares = rows["current"]["counts"]["outstanding"]
        units = annual["delivery"]
        credit = annual["credit"]
        capex = annual["capex"] + rows["current"]["capex"] - rows["prior"]["capex"]
        outside = t["outside"]
        check(t["income"] == t["profit"] - outside and t["declared"] == t["paid"], "parent flow")
    current = v["current"]
    check(
        shares == current["issued"] - current["treasury_shares"] > 0
        and current["book"] == a["parent"] > 0,
        "common basis",
    )
    cost = p["cost_period"]
    check(
        cost == "annual" or (cost == "current" and not annual.get("bought")),
        "prefer full-year program",
    )
    reserve = replacement(rows[cost], units)
    payout = 4 * event["amount"] * shares
    check(
        payout >= t["paid"] > 0 and t["sales"] > 0 and v["annual"]["sales"] > 0,
        "review payout or activity",
    )
    scale = t["sales"] / v["annual"]["sales"]
    check(detached(event, end, at, 0.10) > 0, "payment")
    surplus = funding(t["cash_flow"], capex, payout, reserve * scale)
    settlement = dict(
        net_credit=credit,
        replacement=reserve,
        sales=v["annual"]["sales"],
        carry=median(x["pretax"] - x["operating"] for x in cal),
    )
    f = one_year(t, dict(current, shares=shares), settlement, tax, payout, end)
    # The annual income tax base precedes both types of claim. Deduct each once.
    f["normalized"] -= outside
    f["owner_deduction"] = outside
    f["earnings"] -= outside
    f["retained"] = f["earnings"] - payout
    f["closing"] = f["opening"] + f["retained"]
    f["alternatives"]["Normalize carry and tax"] = f["earnings"]
    f["alternatives"]["Repeat reported"] = (t["allocated"] if part else t["income"]) + f[
        "replacement"
    ]
    check(f["retained"] > 0 and f["closing"] == f["opening"] + f["retained"], "owner retention")
    f["method"] = (
        "Hold trailing operations and sales. Apply median three-year carry and pooled tax, then deduct the trailing "
        + (
            "participating allocation. Use gross annual option exercises and vesting. No second withholding or dividend-equivalent deduction. "
            if part
            else "signed outside share. Use annual net plan deliveries and the net award credit without a second withholding deduction. "
        )
        + "Scale the credit less replacement by sales. Hold four regular payments at the latest declared rate. No discretionary purchases or acquisition financing assumed."
    )
    company = r["knowledge"]["company"]
    profile = dict(
        issuer=r["issuer"],
        security=company["security"],
        accession=a["periods"]["annual"]["source"]["acc"],
        quarter=a["periods"]["current"]["source"]["acc"],
    )
    interim = dict(quarter=dict(end=end), day_count=(day(at) - day(end)).days)
    policy = dict(
        version="level-residual-1",
        assumed=True,
        accession=profile["quarter"],
        cutoff=at,
        reason=decision["reason"],
    )
    anchors = freeze(dict(r, profile=profile, interim=interim, forecast=f), policy)
    for i, row in enumerate(anchors["rows"]):
        amount = detached(event, end, at, row["rate"])
        row["detached"] = amount
        row["dated"] -= amount
        row["timing"] -= amount
        for alt in anchors["sensitivity"].values():
            alt[i] -= amount
    anchors["basis"] = (
        "Standalone common proxy. Deduct the post-balance dividend once at its payment value carried to the session. Historical debit per share is an uncertain replacement proxy."
    )
    r.update(
        anchors=anchors,
        forecast=f,
        interim=interim,
        profile=profile,
        entitlement=event,
        status="indicative",
        award_reserve=dict(
            decision=decision["id"],
            cost_period=cost,
            units=units,
            capex=capex,
            headroom=surplus,
            credit=credit,
            reserve=reserve,
            scaled_reserve=reserve * scale,
            deduction=outside,
        ),
    )
    r["warnings"].append(decision["exclusions"])


def inputs(metric, fact, cost):
    slot, k = fact.get("slot"), fact["role"]
    if slot in ("annual", "previous", "oldest") and k in ("pretax", "tax", "operating"):
        return True
    if slot in ("annual", "current", "prior") and k in (
        "sales",
        "operating",
        "outside",
        "bridge_allocation",
    ):
        return True
    if slot == "annual" and k in (
        "bridge_option_exercises",
        "bridge_rsu_vesting",
        "bridge_credit",
        "bridge_plan_shares",
        "bridge_proceeds",
        "bridge_service",
    ):
        return True
    if slot == cost and k in ("bridge_debit", "bridge_bought", "bridge_purchased_shares"):
        return True
    return metric != "owner" and slot == "current" and k in ("book", "issued", "treasury_shares")
