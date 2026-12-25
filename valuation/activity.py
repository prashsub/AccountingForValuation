"""Reported activity bridges. Classification sensitivities do not authorize a forecast."""

import re
from decimal import Decimal
from pathlib import Path

from .annual_notes import USD, X, primary_xml
from .assessment import load
from .bundles import check
from .filed_bridge import Filed, inventories
from .inline_inventory import IX, member
from .share_review import agrees, has

BEFORE = "IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments"
TOTAL = (
    "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest"
)


def confirm_parent(v):
    check(
        all(
            isinstance(v.get(k), (int, float))
            for k in ("profit", "outside", "income", "total", "minority", "parent")
        )
        and v["profit"] - v["outside"] == v["income"]
        and v["total"] - v["minority"] == v["parent"],
        "separate outside claims",
    )
    return dict(parent=v["income"], outside=v["outside"], book=v["parent"], minority=v["minority"])


def precise(cfg, r, f, tag):
    """Verify each full-span display from inline XML, including lower-precision repetitions."""
    raw = member(Path(cfg["capture"]), f.receipt)
    root = primary_xml(raw)
    obj = load(Path(cfg["capture"]), "quarters", r["recovery"]["quarter_inventory"])
    inv = obj["inventory"]
    matches = []
    for x in root.iter(IX + "nonFraction"):
        if x.get("name", "").split(":")[-1] != tag:
            continue
        c = inv["contexts"][x.get("contextRef")]
        if c["axes"] or (c["start"], c["end"]) != (f.start, f.end):
            continue
        unit = inv["units"][x.get("unitRef")]
        check(
            unit == [[X + "unit", USD]]
            and int(c["entity"]) == int(r["issuer"])
            and (
                x.get("format", "").endswith(":num-dot-decimal")
                or (not x.get("format") and "," not in (x.text or ""))
            )
            and not len(x)
            and x.get("sign", "") in ("", "-"),
            "unexpected primary format",
        )
        amount = (x.text or "").strip()
        check(re.fullmatch(r"(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:[.][0-9]+)?", amount), "number")
        v = Decimal(x.get("sign", "") + amount.replace(",", "")).scaleb(int(x.get("scale", "0")))
        check(v == int(v), "nonintegral amount")
        matches.append(
            dict(
                value=int(v),
                context=c,
                unit=unit,
                locator=x.get("id"),
                decimals=x.get("decimals"),
                concept=x.get("name"),
                sha256=f.receipt["sha256"],
                accession=obj["receipt"]["accession"],
            )
        )
    check(matches, "primary context")
    best = max(matches, key=lambda x: int(x["decimals"]))["value"]
    check(all(agrees(best, x["value"], x["decimals"]) for x in matches), "conflicting precision")
    f.trace[tag] = matches
    return best


def associates(f, cfg, r):
    v = f.period["values"]
    result = confirm_parent(v)
    t = f.amount
    rev = t("gross", "Revenues")
    invest = t("affiliate", "EquityMethodInvestmentIncome", extension=True)
    other = t("other", "NonoperatingIncome NonoperatingIncomeLoss", extension=True)
    costs = t("costs", "CostsAndExpenses")
    debt = t("interest", "InterestExpenseDebt")
    check(v["sales"] + invest + other == rev, "revenue presentation")
    common = t("common_paid", "DividendsCommonStockCash", "RetainedEarningsMember")
    outside = t("outside_paid", "DividendsCommonStockCash", "NoncontrollingInterestMember")
    check(common == v["paid"] and common + outside == v["declared"], "distribution split")
    if f.period["span"] == "annual":
        tax = t("tax", "IncomeTaxExpenseBenefit")
        pre = t("before", BEFORE)
    else:
        tax = precise(cfg, r, f, "IncomeTaxExpenseBenefit")
        pre = precise(cfg, r, f, BEFORE)
    check(rev - costs == pre == v["profit"] + tax, "gross costs and taxes")
    result.update(
        operations=v["sales"] - costs + debt,
        affiliate=invest,
        other=other,
        financing=-debt,
        pretax=pre,
        tax=tax,
        common_distribution=common,
        outside_distribution=outside,
        productive=t("productive", "PaymentsToAcquireProductiveAssets"),
    )
    return result


def industrial(f):
    v = f.period["values"]
    result = confirm_parent(v)
    t = f.amount
    rev = t("sales", "Revenues")
    axis = "ProductOrServiceAxis"
    financing = t("financial", "Revenues", "FinancialProductsMember", axis=axis)
    interest = t(
        "financial_interest", "FinancingInterestExpense", "FinancialProductsMember", axis=axis
    )
    debt = t(
        "other_interest",
        "InterestExpenseNonoperating",
        "AllOtherExcludingFinancialProductsMember",
        axis=axis,
    )
    other = t("other", "OtherNonoperatingIncomeExpense")
    pre = t("before", BEFORE)
    affiliate = t("affiliate", "IncomeLossFromEquityMethodInvestments")
    check(
        pre == v["operating"] - debt + other and pre - v["tax"] + affiliate == v["profit"],
        "finance/tax bridge",
    )
    debit = t("treasury", "TreasuryStockValueAcquiredCostMethod", "TreasuryStockCommonMember")
    result.update(
        operations=v["operating"],
        product_sales=rev - financing,
        finance_sales=financing,
        finance_cost_in_operations=interest,
        financing=-debt,
        other=other,
        pretax=pre,
        tax=v["tax"],
        affiliate_after_tax=affiliate,
        treasury_debit=debit,
        cash=v["purchases"],
    )
    if has(f, "AcceleratedShareRepurchaseProgramAdjustment"):
        result["accelerated"] = t(
            "accelerated", "AcceleratedShareRepurchaseProgramAdjustment", extension=True
        )
        debit -= result["accelerated"]
    result["unexplained_cash"] = v["purchases"] - debit
    return result


def expenses(f):
    t = f.amount
    v = f.period["values"]
    gross = t("gross", "GrossProfit")
    ops = (
        gross
        - t("admin", "SellingGeneralAndAdministrativeExpense")
        - t("rd", "ResearchAndDevelopmentExpenseExcludingAcquiredInProcessCost")
        - t("in_process", "ResearchAndDevelopmentInProcess1", extension=True)
        - t("restructuring", "RestructuringCharges")
    )
    finance = t("interest_income", "InvestmentIncomeInterest") - t(
        "interest", "InterestExpenseNonoperating"
    )
    other = t("other", "OtherNonoperatingIncomeExpense")
    check(ops + finance + other == v["pretax"] == v["tax"] + v["income"], "expense presentation")
    oci = t("oci", "OtherComprehensiveIncomeLossNetOfTax")
    group = has(
        f, "ComprehensiveIncomeNetOfTaxIncludingPortionAttributableToNoncontrollingInterest"
    )
    comp = t(
        "comprehensive",
        "ComprehensiveIncomeNetOfTaxIncludingPortionAttributableToNoncontrollingInterest"
        if group
        else "ComprehensiveIncomeNetOfTax",
    )
    check(v["income"] + oci == comp, "comprehensive tie")
    return dict(
        parent=v["income"],
        operations=ops,
        financing=finance,
        other=other,
        pretax=v["pretax"],
        tax=v["tax"],
        oci=oci,
        comprehensive=comp,
        scope="consolidated only" if group else "parent",
        book=v.get("parent"),
        consolidated=v.get("total"),
    )


def services(f, previous):
    v = f.period["values"]
    result = confirm_parent(v)
    t = f.amount
    finance = t("financial", TOTAL, "FinancialServicesMember", axis="StatementBusinessSegmentsAxis")
    sales = t(
        "financial_sales",
        "Revenues",
        "FinancialServicesMember",
        axis="StatementBusinessSegmentsAxis",
    )
    gross = t("sales", "Revenues")
    ops = gross - t("cost", "CostOfRevenue") - t("admin", "SellingGeneralAndAdministrativeExpense")
    other = t("other", "OtherNonoperatingIncomeExpense")
    check(ops + other == v["pretax"] == v["tax"] + v["profit"], "services bridge")
    change = "ConsolidationLessThanWhollyOwnedSubsidiaryParentOwnershipInterestChangesIssuanceOfEquityBySubsidiaryToNoncontrollingInterests"
    parent = t("ownership", change, "AdditionalPaidInCapitalMember")
    outside = t("issuance", change, "NoncontrollingInterestMember")
    check(parent + outside == t("transaction", change), "ownership bridge")
    debit = t("debit", "StockRepurchasedAndRetiredDuringPeriodValue")
    direct = (
        v["credit"]
        + t(
            "service",
            "AdjustmentsToAdditionalPaidInCapitalSharebasedCompensationRequisiteServicePeriodRecognitionValue",
        )
        - t("tax_withheld", "PaymentsRelatedToTaxWithholdingForShareBasedCompensation")
        - debit
        - v["declared"]
        + parent
    )
    result.update(
        operations=ops,
        other=other,
        pretax=v["pretax"],
        tax=v["tax"],
        finance_sales=sales,
        finance_pretax=finance,
        remaining_pretax_including_eliminations=v["pretax"] - finance,
        credit=v["credit"],
        debit=debit,
        cash_difference=v["purchases"] - debit,
        direct=direct,
        parent_difference=v["parent"] - previous["parent"] - v["income"] - direct,
        outside_difference=v["minority"] - previous["minority"] - v["outside"] - outside,
    )
    return result


def analyze(cfg, r, decision):
    method = decision["parameters"]["presentation"]
    result = {}
    sources = inventories(cfg, r)
    for slot in sources:
        f = Filed(r, slot, sources)
        if method == "equity-method":
            row = associates(f, cfg, r)
        elif method == "finance-products":
            row = industrial(f)
        elif method == "expense-bridge":
            row = expenses(f)
        elif method == "services-annual":
            check(slot == "annual" and len(sources) == 1, "annual only")
            row = services(f, r["recovery"]["periods"]["previous"]["values"])
        else:
            raise ValueError("unsupported financial presentation")
        result[slot] = dict(row, receipt=f.receipt, facts=f.trace)
    keys = {
        "equity-method": "affiliate",
        "finance-products": "affiliate_after_tax",
        "expense-bridge": "other",
        "services-annual": "finance_pretax",
    }

    def flow(key):
        a = result["annual"][key]
        return a + result["current"][key] - result["prior"][key] if "current" in result else a

    from .anchor import RATES

    field = keys[method]
    line = flow(field)
    tax = flow("tax") / flow("pretax")
    check(0 <= tax < 1, "no effective tax basis")
    after = -line if field == "affiliate_after_tax" else -line * (1 - tax)
    # A holding-all-else-fixed sensitivity only, never a change in policy or an approved model.
    sensitivity = dict(
        line=field,
        reported=line,
        basis="Remove this one line and hold other activities and outside allocations fixed. Apply the observed consolidated effective tax rate only for pretax lines. This is not an attribution of actual tax or an assumption of nonrecurrence.",
        tax_rate=tax if field != "affiliate_after_tax" else None,
        earnings_change=after,
        level_change_total_usd=[dict(rate=h, delta=after / h) for h in RATES],
    )
    return dict(
        method=method,
        decision=decision["id"],
        periods=result,
        limitation=decision["exclusions"],
        sensitivity=sensitivity,
        reported_parent=flow("parent"),
        operations=flow("operations"),
    )
