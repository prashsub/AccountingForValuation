"""Sunday or Saturday close, undimensioned parent, Q1 and retirement presentation."""

from datetime import timedelta
from statistics import median

from .anchor import freeze
from .annual_adapter import COMP
from .bundles import check
from .decisions import day
from .earnings_power import one_year
from .edgar import duration
from .operating_history import FLOW, STOCK, select_cell

BALANCE = {k: STOCK[k] for k in ("assets", "liabilities", "book", "shares")} | dict(
    preferred="PreferredStockSharesOutstanding",
    common="CommonStockValue",
    capital="AdditionalPaidInCapitalCommonStock",
    retained="RetainedEarningsAccumulatedDeficit",
    oci="AccumulatedOtherComprehensiveIncomeLossNetOfTax",
)
CORE = {k: FLOW[k] for k in ("sales", "operating", "tax", "income")} | dict(
    other="InterestAndOtherIncome", interest="InterestExpense"
)
DETAIL = {k: FLOW[k] for k in ("cash_flow", "cash_capex", "purchases")} | dict(
    declared="DividendsCash",
    retired="StockRepurchasedAndRetiredDuringPeriodValue",
    count="StockRepurchasedAndRetiredDuringPeriodShares",
    comprehensive="ComprehensiveIncomeNetOfTax",
    credit=COMP,
    withheld="PaymentsRelatedToTaxWithholdingForShareBasedCompensation",
    basic="WeightedAverageNumberOfSharesOutstandingBasic",
    diluted="WeightedAverageNumberOfDilutedSharesOutstanding",
    eps="EarningsPerShareBasic",
    diluted_eps="EarningsPerShareDiluted",
)


def reconcile(opening, v):
    movement = v["comprehensive"] + v["credit"] - v["withheld"] - v["retired"] - v["declared"]
    check(opening + movement == v["book"], "equity roll")
    return movement


def period(gaap, doc, start, detail):
    end = doc["end"]
    annual = doc["form"] == "10-K"
    days = (day(end) - day(start)).days + 1
    check(
        duration(start, end) == ("annual" if annual else "quarter") and days % 7 == 0,
        "week calendar",
    )
    v = {}
    observations = []
    roles = CORE | {k: BALANCE[k] for k in ("book", "shares")}
    if detail:
        roles.update(BALANCE | DETAIL, paid=FLOW["paid"] if annual else "PaymentsOfDividends")
    for k, tag in roles.items():
        unit = (
            "shares"
            if k in ("shares", "preferred", "basic", "diluted", "count")
            else "USD/shares"
            if k.endswith("eps")
            else "USD"
        )
        at = None if k in BALANCE else start
        source = gaap[tag]["units"][unit]
        if k.endswith("eps"):
            (v[k],) = {
                x["val"]
                for x in source
                if x.get("start") == start
                and x["end"] == end
                and x["form"] == doc["form"]
                and x["filed"] == doc["filed"]
                and x["accn"] == doc["acc"]
            }
        else:
            v[k] = select_cell(source, doc, at)
        observations.append(dict(role=k, concept=tag, start=at, end=end, unit=unit, value=v[k]))
    v["pretax"] = v["income"] + v["tax"]
    check(
        v["pretax"] == v["operating"] + v["other"] - v["interest"]
        and min(v["book"], v["shares"], v["sales"], v["pretax"]) > 0,
        "income bridge",
    )
    if detail:
        check(
            v["assets"] == v["liabilities"] + v["book"]
            and v["preferred"] == 0
            and sum(v[k] for k in ("common", "capital", "retained", "oci")) == v["book"],
            "common presentation",
        )
        check(
            v["diluted"] >= v["basic"] > 0
            and all(
                abs(v["income"] / v[k] - v[e]) <= 0.005
                for k, e in [("basic", "eps"), ("diluted", "diluted_eps")]
            ),
            "EPS allocation",
        )
    return dict(source=doc, start=start, days=days, values=v, facts=observations)


def build(report, gaap, docs):
    d = report["knowledge"]["company"]
    check(d["calendar"] == "weeks" and d["mapping"] == "fiscal-quarter-1", "fiscal mapping")
    annual = [x for x in docs if x["form"] == "10-K"][-4:]
    check(len(annual) == 4 and docs[-2] == annual[-1], "Q1 calendar")

    def following(doc):
        return (day(doc["end"]) + timedelta(days=1)).isoformat()

    years = [period(gaap, b, following(a), b == annual[-1]) for a, b in zip(annual, annual[1:])]
    current = period(gaap, docs[-1], following(annual[-1]), True)
    prior = period(gaap, docs[docs.index(annual[-2]) + 1], following(annual[-2]), True)
    check(current["days"] == prior["days"] and years[-1]["days"] == 364, "comparable fiscal span")
    last, prev = years[-1]["values"], years[-2]["values"]
    q, old = current["values"], prior["values"]
    for opening, row in [(prev, last), (prev, old), (last, q)]:
        reconcile(opening["book"], row)
        row["net_issues"] = row["shares"] - opening["shares"] + row["count"]
        check(row["net_issues"] >= 0 and row["count"] > 0, "share movement")
    trailing = {
        k: last[k] - old[k] + q[k]
        for k in [
            *CORE,
            "pretax",
            "paid",
            "net_issues",
            *[k for k in DETAIL if k not in ("basic", "eps", "diluted", "diluted_eps")],
        ]
    }
    movement = reconcile(old["book"], dict(trailing, book=q["book"]))
    check(old["shares"] + trailing["net_issues"] - trailing["count"] == q["shares"], "share roll")
    report.update(
        periods=[*years, prior, current],
        stock=q,
        trailing=trailing,
        movement=movement,
        status="reconciled",
    )
    treatment = report["knowledge"]["distribution"]
    check(
        last["declared"] == last["paid"]
        and old["declared"] == old["paid"]
        and treatment["original"] == q["declared"]
        and treatment["paid"] == q["paid"],
        "unresolved previous payout",
    )
    check(treatment["recurring"] is not None, "review outstanding distribution")
    payout = last["declared"] - old["declared"] + treatment["recurring"]
    v = [x["values"] for x in years]
    tax = sum(z["tax"] for z in v) / sum(z["pretax"] for z in v)
    x = dict(
        net_credit=last["credit"] - last["withheld"],
        replacement=last["retired"] * last["net_issues"] / last["count"],
        sales=last["sales"],
        carry=median(z["pretax"] - z["operating"] for z in v),
    )
    end = current["source"]["end"]
    f = one_year(trailing, q, x, tax, payout, end)
    f["method"] = (
        "Hold trailing operations, median annual carry and pooled three-year tax. Replace inferred net deliveries at annual retirement cost. Scale settlement by sales. Repeat recurring distributions only."
    )
    report.update(
        forecast=f,
        profile=dict(quarter=d["scope"]["interim"], security=d["security"], issuer=d["issuer"]),
        interim=dict(quarter=dict(end=end), day_count=(day(report["cutoff"]) - day(end)).days),
    )
    policy = dict(
        version="level-residual-1",
        assumed=True,
        accession=d["scope"]["interim"],
        cutoff=report["cutoff"],
        reason=d["scope"]["rationale"],
    )
    report["anchors"] = freeze(report, policy)
    report["anchors"]["basis"] = (
        "Ex-declaration continuing common claim. ACT/365 from fiscal Q1 close. No intervening change assumed. Do not subtract settlement again."
    )
    report["status"] = "indicative"
    report["warnings"].append(
        "Reported parent proxy only. Verify award economics and subsequent entitlements. Net deliveries inferred from the share roll. Historical repurchase cost approximates replacement. Exact future cost is unknown."
    )
    if treatment["applied"]:
        report["warnings"].append(
            "Outstanding distribution excluded from recurring payout only. Confirm entitlement and settlement before matching a price."
        )
    if any(y["days"] == 371 for y in years):
        report["warnings"].append(
            "A 53-week year enters annual calibration. The trailing interval uses 52 weeks."
        )
