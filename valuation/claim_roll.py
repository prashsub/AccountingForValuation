"""Assisted common claim on an equity statement that combines stock and paid-in capital."""

import re
from decimal import Decimal

from .financial_store import require
from .statement_views import gaap

CAPITAL = "CommonStockIncludingAdditionalPaidInCapitalMember"
RETAINED = "RetainedEarningsMember"
AWARD = "AdjustmentsToAdditionalPaidInCapitalSharebasedCompensationRequisiteServicePeriodRecognitionValue"
RETIRE = "StockRepurchasedAndRetiredDuringPeriodValue"
FIELDS = {
    "issued": (CAPITAL, "StockIssuedDuringPeriodValueNewIssues"),
    "credit": (CAPITAL, AWARD),
    "other": (CAPITAL, "StockholdersEquityOther"),
    "capital_debit": (CAPITAL, RETIRE),
    "earned": (RETAINED, "NetIncomeLoss"),
    "declared": (RETAINED, "DividendsCommonStockCash"),
    "retained_debit": (RETAINED, RETIRE),
}


def radius(rows):
    """Use the finest disclosed EPS rounding. Never infer precision from binary floats."""
    require(rows, "precision")
    q = []
    for r in rows:
        d = r.get("decimals")
        require(isinstance(d, str) and re.fullmatch(r"INF|-?[0-9]{1,2}", d), "precision")
        q.append(Decimal(0) if d == "INF" else Decimal(10) ** -int(d) / 2)
    return min(q)


def columns(period):
    result = {}
    for k, (member, concept) in FIELDS.items():
        items = [
            r
            for r in period["equity_columns"]
            if gaap(r["member"]) == member
            and r["concept"] == concept
            and r["start"] == period["start"]
        ]
        require(len(items) == 1, "missing or ambiguous " + k + " column")
        value = Decimal(items[0]["value"])
        require(value == value.to_integral_value(), "fractional unit")
        result[k] = dict(amount=int(value), key=items[0]["key"])
    return result


def bind(rule, identity, at, evidence):
    from .ledger_transform import review

    require(
        review(rule, identity, at)
        and rule["treatment"] == "combined-capital"
        and rule.get("presentation") == "debit-other"
        and rule["evidence"] == evidence,
        "recheck shareholder statement and presentation",
    )


def common(period, mapping):
    v = period["values"]
    require(
        v["book"]
        == v["parent"]
        == v["assets"] - v["liabilities"]
        == v["combined_capital"] + v["retained"] + v["oci"],
        "parent components",
    )
    require(
        not any(
            v.get(k)
            for k in (
                "minority",
                "outside",
                "preferred",
                "preferred_outstanding",
                "preferred_dividends",
                "participation",
                "treasury",
                "treasury_shares",
            )
        )
        and ("issued" not in v or v["issued"] == v["shares"])
        and v["shares"] > 0
        and v["diluted"] >= v["basic"] > 0,
        "investigate ownership and awards",
    )
    require(v["income"] == v["pretax"] - v["tax"], "earnings scope")
    tests = {}
    for weight, eps in (("basic", "eps"), ("diluted", "diluted_eps")):
        difference = Decimal(v["income"]) / v[weight] - Decimal(str(v[eps]))
        bound = radius(mapping["alternatives"][eps])
        require(abs(difference) <= bound, "verify common EPS numerator")
        tests[weight] = dict(weighted=v[weight], error=str(difference), bound=str(bound))
    return tests


def roll(before, period, mapping):
    """Check independent columns, statement totals and share activity before normalization."""
    b = before["values"]
    v = period["values"]
    tests = common(period, mapping)
    facts = columns(period)
    f = {k: x["amount"] for k, x in facts.items()}
    require(
        b["book"] == b["parent"] == b["combined_capital"] + b["retained"] + b["oci"]
        and f["earned"] == v["income"]
        and f["credit"] == v["compensation"]
        and f["issued"] == v["issuance_cash"],
        "equity components",
    )
    net_credit = f["issued"] + f["credit"] - f["other"]
    debit = f["capital_debit"] + f["retained_debit"]
    residuals = dict(
        capital=v["combined_capital"] - b["combined_capital"] - net_credit + f["capital_debit"],
        retained=v["retained"] - b["retained"] - v["income"] + f["declared"] + f["retained_debit"],
        accumulated_oci=v["oci"] - b["oci"] - v["comprehensive"] + v["income"],
        total=v["book"] - b["book"] - v["comprehensive"] - net_credit + debit + f["declared"],
    )
    share_change = v["shares"] - b["shares"]
    if period["span"] == "annual" or {"issued_new", "repurchased"} <= v.keys():
        residuals["shares"] = share_change - v["issued_new"] + v["repurchased"]
    return dict(
        evidence=facts,
        residuals=residuals,
        tolerance=0,
        eps=tests,
        share_change=share_change,
        opening_shares=b["shares"],
        outstanding=v["shares"],
        gross_activity="verified"
        if "shares" in residuals and not residuals["shares"]
        else "gross flows unresolved; only net movement observed",
        net_credit=net_credit,
        retirement=debit,
        declared=dict(
            before=v["declared"],
            after=f["declared"],
            difference=f["declared"] - v["declared"],
            cash=v["paid"],
        ),
        retirement_less_cash=debit - v["purchases"],
    )


def apply(accounts, maps, identity, at, rule):
    """Use an explicit scoped decision. Preserve unmatched note values and their cash differences."""
    from .refresh_facts import assemble

    require(
        identity["listing"]["claim"] == "common" and identity["listing"]["instrument"] == "share",
        "review class",
    )
    periods = accounts["periods"]
    pairs = [("previous", "annual"), ("previous", "prior"), ("annual", "current")]
    evidence = [maps[k][0] for k in ("previous", "annual", "prior", "current")]
    bind(rule, identity, at, evidence)
    rolls = {}
    for previous, role in pairs:
        rolls[role] = roll(periods[previous], periods[role], maps[role][1])
    accounts["common_rolls"] = rolls
    require(not any(any(r["residuals"].values()) for r in rolls.values()), "unreconciled equity")
    for role, r in rolls.items():
        p = periods[role]
        p["adjustment"] = dict(
            role="declared",
            decision=rule["id"],
            **r["declared"],
            evidence=[r["evidence"]["declared"]["key"]],
            column=True,
        )
        p["values"]["declared"] = r["declared"]["after"]
    accounts.update(assemble(periods))
    accounts["presentation"] = "combined-capital"
    accounts["applied"].append(rule["id"])
    # The traditional treasury debit and share-count roles are inapplicable here.
    # Preserve the original diagnosis and require the direct column checks above.
    accounts["treasury_diagnostics"] = accounts["missing"]
    accounts["missing"] = sorted(
        {
            "income",
            "operating",
            "pretax",
            "tax",
            "sales",
            "cash_flow",
            "cash_capex",
            "purchases",
            "paid",
            "declared",
            "comprehensive",
        }
        - accounts["trailing"].keys()
    )
    require(not accounts["missing"] and not accounts["conflicts"], "trailing periods")
    return {
        k: dict(
            counts=dict(
                state="confirmed",
                outstanding=r["outstanding"],
                eps=r["eps"],
                gross_activity=r["gross_activity"],
            ),
            receipt=maps[k][0],
        )
        for k, r in rolls.items()
    }
