"""Assisted common equity with an explicit deferred-unit account and net treasury movements."""

from .claim_roll import AWARD, radius
from .financial_store import day, require

MODE = "deferred-units"


def amendment(doc, reports, balance, note):
    """Only an individually reviewed historical outlook correction is in scope."""
    candidates = doc["original_candidates"]
    originals = [r for r in reports if r["acc"] in candidates]
    require(
        doc["form"] == "8-K/A"
        and doc["items"] == "2.02,9.01"
        and len(candidates) == len(originals) == 1
        and originals[0]["form"] == "8-K"
        and originals[0]["items"] == doc["items"]
        and originals[0]["end"] == doc["end"]
        and day(originals[0]["available"]) <= day(doc["available"]) < day(balance)
        and isinstance(note, str)
        and note.startswith("outlook-only:")
        and note.partition(":")[2].strip(),
        "review amendment and original",
    )
    return candidates[0]


def check_counts(v, alternatives):
    keys = ("issued", "treasury_shares", "shares")
    difference = v["issued"] - v["treasury_shares"] - v["shares"]
    bound = sum(radius(alternatives[k]) for k in keys)
    require(abs(difference) <= bound and v["issued"] >= v["shares"] > 0, "outstanding shares")
    return dict(difference=difference, bound=str(bound))


def ownership(data, v, mapping):
    checks = check_counts(v, mapping["alternatives"])
    v["deferred"] = data.pick("deferred", "CommonStockOtherValueOutstanding", instant=True)
    v["units"] = data.pick("units", "CommonStockOtherSharesOutstanding", instant=True, shares=True)
    require(
        v["units"] > 0
        and v["deferred"] > 0
        and v["pretax"] - v["tax"] == v["income"]
        and v.get("profit", v["income"]) == v["income"]
        and v.get("total", v["book"]) == v["book"]
        and not any(
            v.get(k) for k in ("paid", "declared", "payable", "retired_shares", "retirement_value")
        ),
        "review deferred rights or distributions",
    )
    return checks


def movement(data, b, v, annual, inventory, alternatives):
    """Trace paid-in capital in aggregate, inclusive of deferred awards. No inferred gross reissues."""
    pick = data.pick
    issued = pick(
        "issued_plan",
        "StockIssuedDuringPeriodSharesShareBasedCompensationGross",
        "CommonStockMember",
        parts=True,
        shares=True,
    )
    gross = "StockIssuedDuringPeriodValueShareBasedCompensationGross"
    par = pick("par_credit", gross, "CommonStockMember", parts=True)
    apic = pick("apic_credit", gross, "AdditionalPaidInCapitalMember", parts=True)
    recognition = pick("apic_awards", AWARD, "AdditionalPaidInCapitalMember", parts=True)
    plan = pick("issuance_total", gross, parts=True)
    credit = pick("award_total", AWARD, parts=True)
    earned = pick("earned", "NetIncomeLoss", "RetainedEarningsMember", parts=True)
    tag = "OtherComprehensiveIncomeLossNetOfTax"
    other = pick(
        "other",
        tag if annual else tag + "PortionAttributableToParent",
        "AccumulatedOtherComprehensiveIncomeMember",
        parts=True,
    )
    treasury = pick(
        "treasury_net",
        "TreasuryStockValueAcquiredParValueMethod",
        "TreasuryStockCommonMember",
        parts=True,
    )
    surrendered = pick(
        "surrendered", "SharesPaidForTaxWithholdingForShareBasedCompensation", shares=True
    )
    withholding = pick("withholding", "AdjustmentsRelatedToTaxWithholdingForShareBasedCompensation")
    proceeds = pick(
        "plan_proceeds",
        "ProceedsFromIssuanceOfSharesUnderIncentiveAndShareBasedCompensationPlansIncludingStockOptions",
    )
    require(
        pick("gross_count", "TreasuryStockSharesAcquired", shares=True) == v["count"]
        and pick("gross_cost", "TreasuryStockValueAcquiredCostMethod") == v["retired"]
        and issued == v["issued"] - b["issued"]
        and earned == v["income"]
        and credit == v["compensation"]
        and earned + other == v["comprehensive"]
        and v["count"] > surrendered > 0
        and v["retired"] > withholding == v["withheld_cash"] > 0
        and proceeds >= plan
        and v["retired"] >= treasury,
        "verify plan and treasury settlements",
    )
    # The cash flow and repurchase note are YTD, while equity may be quarterly.
    # Test the cross-statement difference separately from the exact book roll.
    spread = proceeds - plan - (v["retired"] - treasury)
    error = radius(alternatives["retired"])
    for field in ("issuance_total", "plan_proceeds", "treasury_net"):
        groups = {}
        for item in data.sources[field]:
            row = inventory["rows"][item["ordinal"]]
            ctx = inventory["contexts"][row["context"]]
            groups.setdefault((ctx["start"], ctx["end"]), []).append(row)
        error += sum(radius(rows) for rows in groups.values())
    require(abs(spread) <= error and (not annual or spread == 0), "cash and treasury precision")
    flows = dict(
        common=par, capital=apic + recognition, retained=earned, oci=other, treasury=treasury
    )
    residuals = {k: v[k] - b[k] - amount for k, amount in flows.items()}
    residuals["combined_paid_in"] = (
        sum(v[k] - b[k] for k in ("common", "capital", "deferred")) - plan - credit
    )
    residuals["total"] = v["book"] - b["book"] - earned - other - plan - credit + treasury
    require(not any(residuals.values()), "unexplained component movement")
    return dict(
        settlement_difference=spread,
        settlement_bound=str(error),
        flows=flows,
        residuals=residuals,
        combined_credit=plan + credit,
        proceeds=proceeds,
        gross_cost=v["retired"],
        cash_purchases=v["purchases"],
        withholding=withholding,
        surrendered=surrendered,
        program_count=v["count"] - surrendered,
        program_cost=v["retired"] - withholding,
        opening=b["shares"],
        outstanding=v["shares"],
        net=v["shares"] - b["shares"],
        units_change=v["units"] - b["units"],
        issued=issued,
        treasury_share_change=v["treasury_shares"] - b["treasury_shares"],
        gross_activity="Net treasury column only. Gross purchases include employee surrenders.",
    )
