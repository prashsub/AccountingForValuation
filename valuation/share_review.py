"""Assisted share bridges. Distinguish treasury releases, retirements and compensation."""

from decimal import Decimal

from .annual_notes import SHARES
from .bundles import check
from .filed_bridge import Filed, inventories, local

COMMON = "CommonStockMember"
TREASURY = "TreasuryStockCommonMember"
CAPITAL = "AdditionalPaidInCapitalMember"


def agrees(exact, shown, decimals):
    if decimals == "INF":
        return exact == shown
    return 2 * abs(exact - shown) <= Decimal(10) ** -int(decimals)


def has(f, concept, member=None):
    return any(
        local(x["concept"]) == concept
        and [local(z[2]) for z in c["axes"]] == ([member] if member else [])
        and b == f.end
        and (a is None or a == f.start)
        for x, c, _, a, b in f.cells
    )


def precision(f):
    """Check the independent, rounded statement columns against economic shares."""
    v = f.period["values"]
    gross = f.amount(
        "column_issued", "CommonStockSharesOutstanding", COMMON, unit=SHARES, instant=True
    )
    held = f.amount("column_held", "TreasuryStockCommonShares", TREASURY, unit=SHARES, instant=True)
    issued = v["issued"]
    treasury = v["treasury_shares"] if "treasury_shares" in v else issued - v["shares"]
    net = issued - treasury
    checks = {"column_issued": (issued, gross), "column_held": (treasury, held)}
    if has(f, "CommonStockSharesOutstanding"):
        checks["reported"] = (
            net,
            f.amount("reported", "CommonStockSharesOutstanding", unit=SHARES, instant=True),
        )
    outcomes = {k: agrees(x, y, f.trace[k][0]["decimals"]) for k, (x, y) in checks.items()}
    return dict(
        issued=issued,
        treasury=treasury,
        outstanding=net,
        tests=outcomes,
        state="confirmed" if all(outcomes.values()) else "conflict",
    )


def net_awards(f, before, adjustment):
    v = f.period["values"]
    take = f.amount
    p = precision(f)
    award = "RestrictedStockValueSharesIssuedNetOfTaxWithholdings StockIssuedDuringPeriodValueShareBasedCompensation"
    qty = "RestrictedStockSharesIssuedNetOfSharesForTaxWithholdings StockIssuedDuringPeriodSharesShareBasedCompensation"
    credit = take("credit", award)
    delivered = take("plan_shares", qty, TREASURY, unit=SHARES)
    release = take("release", award, TREASURY)
    capital = take("capital", award, CAPITAL)
    components = [release, capital]
    if any(has(f, k, "RetainedEarningsMember") for k in award.split()):
        components.append(take("retained", award, "RetainedEarningsMember"))
    check(credit == sum(components), "award allocation")
    direct = credit - v["declared"]
    check(
        v["declared"] == v["paid"] and v["income"] == v["profit"] - v["outside"],
        "signed outside or payout",
    )
    issue = delivered + take("other_shares", "StockholdersEquityOtherShares", TREASURY, unit=SHARES)
    result = dict(
        counts=p,
        credit=credit,
        delivery=delivered,
        receipt=f.receipt,
        reported_cash=v.get("purchases"),
        compensation=take("expense", "ShareBasedCompensation"),
        withholding=take("withholding", "PaymentsRelatedToTaxWithholdingForShareBasedCompensation"),
        capex=take("productive", "PaymentsToAcquireProductiveAssets"),
        acquisitions=take("business", "PaymentsToAcquireBusinessesNetOfCashAcquired"),
        outside=v["outside"],
        dividend=v["paid"],
    )
    if has(f, "StockIssuedDuringPeriodSharesAcquisitions", TREASURY):
        consideration = take(
            "deal_capital", "StockIssuedDuringPeriodValueAcquisitions", CAPITAL
        ) + take("deal_release", "StockIssuedDuringPeriodValueAcquisitions", TREASURY)
        direct += consideration
        issue += take(
            "deal_shares", "StockIssuedDuringPeriodSharesAcquisitions", TREASURY, unit=SHARES
        )
        result["stock_consideration"] = consideration
    if has(f, "TreasuryStockSharesAcquired", TREASURY):
        bought = take("bought", "TreasuryStockSharesAcquired", TREASURY, unit=SHARES)
        cost = take("debit", "TreasuryStockValueAcquiredCostMethod")
        direct -= cost
        issue -= bought
        result.update(
            bought=bought, debit=cost, replacement=cost * delivered / bought if bought > 0 else None
        )
    else:
        result["limitation"] = "No positive program volume established for replacement pricing."
    if has(f, "StockholdersEquityOther", CAPITAL):
        direct -= take("other", "StockholdersEquityOther", CAPITAL)
    if adjustment is not None:
        direct += adjustment
        result["adoption"] = adjustment
    check(before["issued"] == p["issued"], "issued change")
    delta = before["treasury_shares"] - p["treasury"]
    roles = ("plan_shares", "other_shares", "deal_shares", "bought")
    radius = sum(
        Decimal(10) ** -int(x["decimals"]) / 2
        for k in roles
        for x in f.trace.get(k, [])
        if x["decimals"] != "INF"
    )
    result.update(rounding_radius=int(radius), within_rounding=abs(delta - issue) <= radius)
    result.update(
        facts=f.trace,
        share_remainder=delta - issue,
        direct=direct,
        book_remainder=v["book"] - before["book"] - v["comprehensive"] - direct,
    )
    return result


def retirement(f, before, opening, transition):
    take = f.amount
    v = f.period["values"]
    issues = take("issued", "StockIssuedDuringPeriodSharesOther", COMMON, unit=SHARES)
    credit = take("plan", "StockIssuedDuringPeriodValueOther")
    service = take(
        "service",
        "AdjustmentsToAdditionalPaidInCapitalSharebasedCompensationRequisiteServicePeriodRecognitionValue",
        CAPITAL,
    )
    debit = take(
        "debit", "TreasuryStockValueAcquiredCostMethod StockRepurchasedAndRetiredDuringPeriodValue"
    )
    held = take("withheld", "PaymentsRelatedToTaxWithholdingForShareBasedCompensation")
    sales = take("sales", "Revenues")
    counts = take(
        "removed",
        "TreasuryStockSharesAcquired StockRepurchasedAndRetiredDuringPeriodShares",
        COMMON,
        unit=SHARES,
        sparse=transition,
    )
    result = dict(
        delivery=issues,
        credit=credit,
        service=service,
        withholding=held,
        debit=debit,
        cash=v["purchases"],
        issued=v["issued"],
        receipt=f.receipt,
        expense=take("expense", "ShareBasedCompensation"),
    )
    if transition:
        retired = take(
            "cancelled", "TreasuryStockSharesRetired", TREASURY, unit=SHARES, sparse=True
        )
        check(
            retired
            == take(
                "cancelled_common", "TreasuryStockSharesRetired", COMMON, unit=SHARES, sparse=True
            )
            and take("reclass", "TreasuryStockRetiredCostMethodAmount", sparse=True) == 0,
            "retirement reclass",
        )
        acquired = take("acquired", "TreasuryStockSharesAcquired", TREASURY, unit=SHARES)
        check(
            opening["held"] + acquired == retired
            and opening["issued"] + issues - counts - retired == v["issued"],
            "split or retirement",
        )
        counts += acquired
        result["cancelled"] = retired
    else:
        check(before["issued"] + issues - counts == v["issued"], "retirement roll")
    direct = credit + service - debit
    check(
        before["book"] + v["comprehensive"] + direct == v["book"], "direct changes, verify payout"
    )
    check(
        v["book"] == v["common"] + v["capital"] + v["retained"] + v["oci"],
        "residual treasury balance",
    )
    check(counts > 0 and issues >= 0, "replacement basis")
    result.update(
        sales=sales,
        removed=counts,
        outstanding=v["issued"],
        direct=direct,
        facts=f.trace,
        debit_less_cash_and_tax=debit - v["purchases"] - held,
        replacement=(debit - held) * issues / counts if not transition else None,
        net_credit=credit + service - held,
    )
    return result


def analyze(cfg, r, decision):
    sources = inventories(cfg, r)
    periods = r["recovery"]["periods"]
    method = decision["parameters"]["presentation"]
    annual = Filed(r, "annual", sources)
    out = dict(decision=decision["id"], periods={}, method=method)
    if method == "immediate-retirement":
        check(decision["parameters"]["payout"] == "no-cash-dividends", "payout evidence")
        if has(annual, "TreasuryStockSharesRetired", TREASURY):
            opening = {}
            for k, tag in (
                ("issued", "CommonStockSharesIssued"),
                ("held", "TreasuryStockCommonShares"),
            ):
                opening[k] = annual.amount("restated_" + k, tag, unit=SHARES, instant="opening")
                prior = periods["previous"]["values"][
                    "issued" if k == "issued" else "treasury_shares"
                ]
                check(
                    agrees(Decimal(opening[k]) / decision["parameters"]["split"], prior, "-3"),
                    "split basis",
                )
            out["restated"] = opening
        out["limitation"] = (
            "No cash dividend under reviewed policy. Retirement is a distribution. The blended debit reserve includes transaction costs. Verify sustainable net returns of capital before projecting a payout."
        )
    elif method == "net-awards":
        out["limitation"] = (
            "Use award deliveries only. Keep acquisition shares and productive investment separate. Verify repurchase cash, accelerated settlement and replacement price when the program pauses."
        )
    else:
        check(method == "precision-control", "share presentation")
    for k, prev in [("annual", "previous"), ("current", "annual"), ("prior", "previous")]:
        f = annual if k == "annual" else Filed(r, k, sources)
        old = periods[prev]["values"]
        if method == "immediate-retirement":
            row = retirement(f, old, out.get("restated"), prev == "previous" and "restated" in out)
        elif method == "net-awards":
            adjustment = None
            if prev == "previous" and any(
                b == annual.opening
                and any(
                    local(z[-1]) == "CumulativeEffectPeriodOfAdoptionAdjustmentMember"
                    for z in c["axes"]
                )
                for x, c, u, a, b in annual.cells
            ):
                adjustment = annual.amount(
                    "adoption",
                    "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest",
                    [
                        (
                            "CumulativeEffectPeriodOfAdoptionAxis",
                            "CumulativeEffectPeriodOfAdoptionAdjustmentMember",
                        ),
                        ("StatementEquityComponentsAxis", "RetainedEarningsMember"),
                    ],
                    instant="opening",
                )
            row = net_awards(f, old, adjustment)
        else:
            row = dict(counts=precision(f), facts=f.trace, receipt=f.receipt)
        out["periods"][k] = row
    return out


def benchmark(r, review):
    from statistics import median

    from .anchor import freeze
    from .decisions import day
    from .earnings_power import one_year

    rec = r["recovery"]
    ps = rec["periods"]
    v = {k: p["values"] for k, p in ps.items()}
    sr = r["share_review"]
    movements = sr["periods"]
    last = movements["annual"]
    policy = review["parameters"]["payout"]
    check(
        policy == "no-cash-dividends"
        and sr["method"] == "immediate-retirement"
        and not rec["conflicts"]
        and "restated" not in sr
        and last["replacement"] is not None,
        "mixed retirement or unconfirmed payout",
    )
    for k in ("annual", "current", "prior"):
        x = v[k]
        check(
            x["book"] == x["parent"]
            and x["income"] + x["tax"] == x["pretax"]
            and x["diluted"] >= x["basic"] > 0
            and all(
                abs(x["income"] / x[a] - x[b]) <= 0.005
                for a, b in (("diluted", "diluted_eps"), ("basic", "eps"))
            )
            and not any(
                x.get(t)
                for t in (
                    "preferred",
                    "participation",
                    "minority",
                    "outside",
                    "declared",
                    "paid",
                    "payable",
                    "treasury_shares",
                )
            ),
            "recheck distribution, class or tax",
        )
    cal = [v[k] for k in ("oldest", "previous", "annual")]
    check(all(x["income"] + x["tax"] == x["pretax"] > 0 for x in cal), "income")
    t = rec["trailing"]

    def trailing(name):
        return last[name] + movements["current"][name] - movements["prior"][name]

    check(
        v["prior"]["book"] + t["comprehensive"] + trailing("direct") == v["current"]["book"]
        and v["prior"]["issued"] + trailing("delivery") - trailing("removed")
        == v["current"]["issued"],
        "trailing movement",
    )
    tax = sum(x["tax"] for x in cal) / sum(x["pretax"] for x in cal)
    settlement = dict(
        net_credit=last["net_credit"],
        replacement=last["replacement"],
        sales=last["sales"],
        carry=median(x["pretax"] - x["operating"] for x in cal),
    )
    check(
        0 <= tax < 1
        and t["cash_flow"] - t["cash_capex"]
        > last["replacement"] * trailing("sales") / last["sales"],
        "replacement funding",
    )
    doc = ps["current"]["source"]
    end = doc["end"]
    at = r["cutoff"]
    stock = dict(v["current"], shares=movements["current"]["outstanding"])
    f = one_year(
        dict(t, sales=trailing("sales")), stock, settlement, tax, 0, end, payout_policy=policy
    )
    f["method"] = (
        "Hold trailing operations, median carry and pooled tax. Use reviewed no-dividend policy. Replace net plan shares only at annual retirement debit excluding withholding. No discretionary excess repurchases assumed."
    )
    profile = dict(
        issuer=r["issuer"],
        security=review["security"],
        quarter=doc["acc"],
        accession=ps["annual"]["source"]["acc"],
    )
    interim = dict(quarter=dict(end=end), day_count=(day(at) - day(end)).days)
    a = freeze(
        dict(r, forecast=f, profile=profile, interim=interim),
        dict(
            version="level-residual-1",
            assumed=True,
            accession=doc["acc"],
            cutoff=at,
            reason=review["reason"],
        ),
    )
    a["basis"] = (
        "Issued equals outstanding under immediate retirement. No cash dividend in this explicit case. Replacement is charged once. Surplus retirement spending exceeded internally available cash and is not extrapolated."
    )
    r.update(status="indicative", anchors=a, forecast=f, profile=profile, interim=interim)


def uses(name, fact):
    k, t = fact.get("slot"), fact["role"]
    return (
        k in ("annual", "oldest", "previous")
        and t in ("tax", "pretax", "operating")
        or k in ("current", "prior", "annual")
        and t in ("operating", "bridge_sales")
        or k == "annual"
        and t
        in (
            "bridge_issued",
            "bridge_plan",
            "bridge_service",
            "bridge_debit",
            "bridge_withheld",
            "bridge_removed",
        )
        or name != "owner"
        and k == "current"
        and t in ("issued", "book")
    )
