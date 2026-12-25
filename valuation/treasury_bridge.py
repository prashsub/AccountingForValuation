"""Opt-in standalone estimate on a reconciled treasury-share presentation."""

from statistics import median

from .anchor import freeze
from .bundles import check
from .decisions import day
from .earnings_power import one_year


def entitlement(event, end, at, rate):
    check(
        day(end)
        < day(event["declared"])
        <= day(event["ex"])
        == day(event["record"])
        <= day(at)
        < day(event["payment"])
        and type(event["amount"]) in (int, float)
        and event["amount"] > 0,
        "unsettled entitlement",
    )
    return event["amount"] / (1 + rate) ** ((day(event["payment"]) - day(at)).days / 365)


def validate(v):
    check(
        v["income"] + v["tax"] == v["pretax"] and v["sales"] > 0 and v["pretax"] > 0,
        "income bridge",
    )
    check(
        v["parent"]
        == v["book"]
        == v["common"] + v["capital"] + v["retained"] + v["oci"] - v["treasury"]
        and v["shares"] > 0
        and not any(
            v.get(k) for k in ("participation", "minority", "outside", "preferred", "payable")
        ),
        "common components",
    )
    check(
        v["diluted"] >= v["basic"] > 0
        and all(
            abs(v["income"] / v[k] - v[e]) <= 0.005
            for k, e in [("basic", "eps"), ("diluted", "diluted_eps")]
        ),
        "class allocation",
    )


def estimate(r, decision):
    a = r["recovery"]
    ps = a["periods"]
    t = a["trailing"]
    check(not a["conflicts"] and not a["missing"] and "current" in ps, "recheck evidence")
    v = {k: p["values"] for k, p in ps.items()}
    annual, prior, current = (v[k] for k in ("annual", "prior", "current"))
    for k in ("annual", "prior", "current"):
        validate(v[k])
        move = a["movements"][k]
        check(move["unallocated"] == 0 and move["net_deliveries"] >= 0, "direct movement")
    check(
        current["book"]
        == prior["book"] + t["comprehensive"] + t["credit"] - t["retired"] - t["declared"],
        "trailing roll",
    )
    net = a["movements"]["annual"]["net_deliveries"]
    deliveries = (
        net
        + a["movements"]["current"]["net_deliveries"]
        - a["movements"]["prior"]["net_deliveries"]
    )
    check(
        deliveries >= 0 and prior["shares"] + deliveries - t["count"] == current["shares"],
        "share roll",
    )
    cal = [v[k] for k in ("oldest", "previous", "annual")]
    check(
        all(x["income"] + x["tax"] == x["pretax"] > 0 for x in cal)
        and annual["count"] > 0
        and annual["retired"] > 0,
        "annual basis",
    )
    tax = sum(x["tax"] for x in cal) / sum(x["pretax"] for x in cal)
    settlement = dict(
        net_credit=annual["credit"],
        replacement=annual["retired"] * net / annual["count"],
        sales=annual["sales"],
        carry=median(x["pretax"] - x["operating"] for x in cal),
    )
    end = a["balance_date"]
    at = r["cutoff"]
    event = decision["parameters"]
    check(
        0 <= tax < 1
        and t["cash_flow"] - t["cash_capex"]
        >= t["declared"]
        >= event["amount"] * current["shares"],
        "distribution coverage",
    )
    f = one_year(t, current, settlement, tax, t["declared"], end)
    f["method"] += (
        " Use signed treasury cost and the total net stock-plan credit. Replacement is an economic reserve, not a prediction of market purchases."
    )
    doc = ps["current"]["source"]
    d = r["knowledge"]["company"]
    profile = dict(
        issuer=r["issuer"],
        security=d["security"],
        quarter=doc["acc"],
        accession=d["scope"]["annual"],
    )
    interim = dict(quarter=dict(end=end), day_count=(day(at) - day(end)).days)
    policy = dict(
        version="level-residual-1",
        assumed=True,
        accession=doc["acc"],
        cutoff=at,
        reason=decision["reason"],
    )
    anchors = freeze(dict(r, forecast=f, profile=profile, interim=interim), policy)
    for i, row in enumerate(anchors["rows"]):
        detached = entitlement(event, end, at, row["rate"])
        row["detached"] = detached
        row["timing"] -= detached
        row["dated"] -= detached
        for values in anchors["sensitivity"].values():
            values[i] -= detached
    anchors["basis"] = (
        "Standalone common component proxy. ACT/365 from interim end, less the present value of the declared payment belonging to the prior holder. One detachment only. Excludes transaction financing, dilution and synergies."
    )
    r.update(
        forecast=f,
        profile=profile,
        interim=interim,
        anchors=anchors,
        status="indicative",
        entitlement=event,
    )
    r["warnings"].extend(
        [
            decision["exclusions"],
            "Common components and EPS tie. This does not certify every instrument. Net share delivery and historical replacement cost are proxies.",
        ]
    )


def uses(metric, fact):
    """Separate actual economic inputs from EPS, cash and roll checks."""
    slot, k = fact.get("slot"), fact["role"]
    if slot in ("oldest", "previous", "annual") and k in ("tax", "pretax", "operating"):
        return True
    if slot in ("current", "prior", "annual") and k in ("operating", "sales"):
        return True
    if slot == "annual" and k in ("credit", "retired", "count", "shares"):
        return True
    if slot == "previous" and k == "shares":
        return True
    if metric == "owner":
        return False
    return (slot == "current" and k in ("book", "shares")) or (
        slot in ("annual", "prior", "current") and k == "declared"
    )
