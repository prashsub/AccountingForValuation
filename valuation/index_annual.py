"""Select comparable annual SEC facts from the original filing, independent of price."""

import math
import re
from collections import defaultdict

from .index_sources import day

# Alternate captions remain identifiable in the evidence. Never sum aliases.
DURATION = {
    "revenue": ("Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax", "SalesRevenueNet"),
    "cost": ("CostOfRevenue", "CostOfGoodsAndServicesSold"),
    "gross_profit": ("GrossProfit",),
    "operating_income": ("OperatingIncomeLoss",),
    "interest": ("InterestExpenseNonOperating", "InterestExpense"),
    "pretax": ("IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",),
    "tax": ("IncomeTaxExpenseBenefit",),
    "net_income": ("NetIncomeLoss",),
    "common_income": ("NetIncomeLossAvailableToCommonStockholdersBasic",),
    "basic_eps": ("EarningsPerShareBasic",),
    "diluted_eps": ("EarningsPerShareDiluted",),
    "basic_shares": ("WeightedAverageNumberOfSharesOutstandingBasic",),
    "diluted_shares": ("WeightedAverageNumberOfDilutedSharesOutstanding",),
    "cash_flow": ("NetCashProvidedByUsedInOperatingActivities",),
    "capex": ("PaymentsToAcquirePropertyPlantAndEquipment",),
    "dividends_paid": ("PaymentsOfDividendsCommonStock",),
    "preferred_dividends": ("PreferredStockDividendsAndOtherAdjustments",),
}
INSTANT = {
    "cash": ("CashAndCashEquivalentsAtCarryingValue",),
    "assets": ("Assets",),
    "liabilities": ("Liabilities",),
    "short_debt": ("ShortTermBorrowings",),
    "long_debt": ("LongTermDebtNoncurrent",),
    "parent_equity": ("StockholdersEquity",),
    "preferred": ("PreferredStockValue",),
    "preferred_shares": ("PreferredStockSharesOutstanding",),
    "preferred_issued_shares": ("PreferredStockSharesIssued",),
    "minority": ("MinorityInterest",),
    "closing_shares": ("CommonStockSharesOutstanding",),
    "treasury_stock": ("TreasuryStockValue",),
}
FIELDS = DURATION | INSTANT
ROLE = {tag: field for field, tags in FIELDS.items() for tag in tags}


def unit(field):
    if field.endswith("_shares"):
        return "shares"
    return "USD/shares" if field.endswith("_eps") else "USD"


ANNUALS = {"10-K", "10-K/A", "10-KT", "10-KT/A"}


def filing_index(submissions, cutoff):
    if submissions is None:
        return {}
    recent = submissions["filings"]["recent"]
    cols = ("accessionNumber", "form", "filingDate", "reportDate")
    result = {}
    for acc, form, filed, end in zip(*(recent[k] for k in cols), strict=True):
        if form in ANNUALS and end and day(filed) < cutoff:
            result[acc] = (form, filed, end)
    return result


def annual(facts, cutoff, submissions=None):
    """Return up to five fiscal ends. Never use later filings to fill an earlier year."""
    gaap = facts["facts"].get("us-gaap", {})
    known = filing_index(submissions, cutoff)
    periods = defaultdict(list)
    observed = {}
    amendments = set()
    splits = set()
    senior = set()
    for tag, concept in gaap.items():
        field = ROLE.get(tag)
        for units, rows in concept["units"].items():
            for ordinal, fact in enumerate(rows):
                form = fact["form"]
                split_tag = tag.startswith("StockholdersEquityNoteStockSplit")
                if form not in ANNUALS and not split_tag:
                    continue
                filed = fact["filed"]
                if day(filed) >= cutoff:
                    continue
                end = fact["end"]
                lag = (day(filed) - day(end)).days
                if lag < 0:
                    continue
                if tag.startswith("StockholdersEquityNoteStockSplit") and fact["val"] != 1:
                    splits.add(end)
                if form not in ANNUALS:
                    continue
                # Record later or disqualifying filings before filtering eligible flows.
                # With no metadata the most recent period is only a warning signal.
                acc = fact["accn"]
                if form.endswith("/A"):
                    amendments.add(end)
                if acc not in observed or observed[acc][2] < end:
                    observed[acc] = (form, filed, end)
                if form != "10-K" or fact.get("fp") != "FY" or lag > 200:
                    continue
                if not re.fullmatch(r"\d{10}-\d{2}-\d{6}", acc):
                    continue
                if tag.startswith(("PreferredStock", "RedeemablePreferredStock")):
                    if fact["val"] and "Authorized" not in tag and "ParOrStated" not in tag:
                        senior.add(acc)
                if field is None:
                    continue
                start = fact.get("start")
                if field in DURATION:
                    if not start or not 350 <= (day(end) - day(start)).days + 1 <= 380:
                        continue
                elif start:
                    continue
                periods[end, acc, filed].append(dict(
                    field=field, tag=tag, unit=units, start=start, value=fact["val"], index=ordinal,
                ))

    by_end = defaultdict(list)
    for (end, acc, filed), rows in periods.items():
        # A filing with only an instant or a legacy comparative must not become an annual.
        if any(r["start"] for r in rows):
            by_end[end].append((acc, filed, rows))
    selected = {a for versions in by_end.values() for a, _, _ in versions}
    for acc, (form, filed, end) in (observed | known).items():
        if form.endswith("/A"):
            amendments.add(end)
        elif acc in known or acc not in selected:
            if not any(a == acc and f == filed for a, f, _ in by_end[end]):
                by_end[end].append((acc, filed, []))
    # Do not silently screen an older year if a newer amendment lacks original facts.
    latest_amendment = max(amendments, default="")
    result = []
    for end in sorted(by_end, reverse=True)[:5]:
        versions = sorted(by_end[end], key=lambda item: (item[1], item[0]))
        acc, filed, rows = versions[0]
        flags = []
        if not rows:
            flags.append("missing annual facts")
        if (day(filed) - day(end)).days > 200:
            flags.append("late filing")
        if known.get(acc, observed.get(acc))[0].startswith("10-KT"):
            flags.append("transition filing")
        if len(versions) != 1:
            flags.append("competing filings")
        if acc in known and known[acc] != ("10-K", filed, end):
            flags.append("metadata conflict")
        if end in amendments or (not result and latest_amendment > end):
            flags.append("amendment")
        if any(end < split for split in splits):
            flags.append("subsequent split")
        if (cutoff - day(end)).days > 550:
            flags.append("stale")
        starts = {r["start"] for r in rows if r["start"]}
        if len(starts) != 1:
            flags.append("ambiguous duration")
        start = next(iter(starts)) if len(starts) == 1 else None
        values, reasons, evidence = {}, {}, {}
        for field in FIELDS:
            choices = [r for r in rows if r["field"] == field]
            evidence[field] = choices
            if not choices:
                reasons[field] = "absent"
            elif any(r["unit"] != unit(field) for r in choices):
                reasons[field] = "unit"
            elif field in DURATION and start is None:
                reasons[field] = "period"
            elif any(type(r["value"]) not in (int, float) or not math.isfinite(r["value"])
                     for r in choices):
                reasons[field] = "invalid amount"
            elif len({r["value"] for r in choices}) != 1:
                reasons[field] = "competing amounts"
            else:
                values[field] = choices[0]["value"]
        result.append(dict(
            start=start, end=end, filed=filed, accession=acc, flags=flags,
            senior_evidence=acc in senior, evidence=evidence, values=values, missing=reasons,
        ))
    return result


def ratio(a, b):
    return a / b if a is not None and b is not None and b > 0 else None


def metrics(years):
    for i, year in enumerate(years):
        v = year["values"]
        old = years[i + 1] if i + 1 < len(years) else None
        prior = {}
        if old and year["start"] and (day(year["start"]) - day(old["end"])).days == 1:
            prior = old["values"]
        year["metrics"] = dict(
            operating_margin=ratio(v.get("operating_income"), v.get("revenue")),
            common_payout=ratio(v.get("dividends_paid"), v.get("common_income")),
            net_margin=ratio(v.get("net_income"), v.get("revenue")),
            liabilities_to_assets=ratio(v.get("liabilities"), v.get("assets")),
            return_on_opening_parent_equity=ratio(v.get("net_income"), prior.get("parent_equity")),
        )
        for field in ("revenue", "net_income", "parent_equity"):
            change = ratio(v.get(field), prior.get(field))
            year["metrics"][field + "_growth"] = None if change is None else change - 1
    return years
