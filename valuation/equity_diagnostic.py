"""Rebuild reported statement columns without authorizing a common claim."""

from collections import defaultdict
from datetime import date, timedelta

from .annual_notes import USD
from .claim_roll import AWARD
from .component_bridge import Period, contiguous, precise
from .financial_store import require
from .physical_units import physical_units
from .statement_views import gaap

AXIS = "StatementEquityComponentsAxis"
COMMON = "CommonStockMember"
CAPITAL = "AdditionalPaidInCapitalMember"
TREASURY = "TreasuryStockCommonMember"
RETAINED = "RetainedEarningsMember"
MINORITY = "NoncontrollingInterestMember"
ACCUMULATED = "AccumulatedOtherComprehensiveIncomeMember"
BOOK = {
    "StockholdersEquity",
    "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest",
}
ISSUES = "StockIssuedDuringPeriod"
TAX = "AdjustmentsRelatedToTaxWithholdingForShareBasedCompensation"
COST = "TreasuryStockValueAcquiredCostMethod"
BUY = "StockRepurchasedDuringPeriod"
RETIRE = "StockRepurchasedAndRetiredDuringPeriod"
ISSUED = {
    ISSUES + "Value" + suffix
    for suffix in (
        "NewIssues",
        "EmployeeStockPurchasePlan",
        "StockOptionsExercised",
        "RestrictedStockAwardNetOfForfeitures",
        "Acquisitions",
        "ShareBasedCompensation",
    )
}
UNIT_ISSUES = {
    ISSUES + "Shares" + suffix
    for suffix in (
        "NewIssues",
        "EmployeeStockPurchasePlans",
        "StockOptionsExercised",
        "RestrictedStockAwardNetOfForfeitures",
        "Acquisitions",
        "ShareBasedCompensation",
    )
}
# Monetary treasury balances are signed contra-equity. Counts are positive units held.
SIGNS = {
    (COMMON, "shares"): (
        UNIT_ISSUES,
        {BUY + "Shares", RETIRE + "Shares", "SharesPaidForTaxWithholdingForShareBasedCompensation"},
    ),
    (TREASURY, "shares"): (
        {BUY + "Shares", "TreasuryStockSharesAcquired"},
        {ISSUES + "SharesTreasuryStockReissued"},
    ),
    (COMMON, "USD"): (ISSUED, {RETIRE + "Value"}),
    (CAPITAL, "USD"): (
        ISSUED | {AWARD, ISSUES + "ValueTreasuryStockReissued"},
        {TAX, COST, BUY + "Value", RETIRE + "Value"},
    ),
    (TREASURY, "USD"): ({ISSUES + "ValueTreasuryStockReissued"}, {COST, BUY + "Value"}),
    (RETAINED, "USD"): (
        {"ProfitLoss", "NetIncomeLoss"},
        {"DividendsCommonStockCash", RETIRE + "Value", BUY + "Value"},
    ),
    (MINORITY, "USD"): ({"ProfitLoss"}, set()),
    (ACCUMULATED, "USD"): (
        {
            "OtherComprehensiveIncomeLossNetOfTax",
            "OtherComprehensiveIncomeLossNetOfTaxPortionAttributableToParent",
        },
        set(),
    ),
}


def direction(tag, member, unit):
    plus, minus = SIGNS.get((member, unit), ((), ()))
    if tag in plus:
        return 1
    if tag in minus:
        return -1
    return None


def partition(spans, period):
    if period in spans:
        return [period]
    ordered = sorted(spans)
    require(contiguous(ordered, *period), "incomplete or overlapping durations")
    return ordered


def point(rows):
    keys = [
        dict(key=r["key"], ordinal=r["ordinal"], context=r["context"], decimals=r.get("decimals"))
        for r in rows
    ]
    try:
        value = precise(rows)
    except ValueError:
        value = None
    return dict(value=value, originals=keys)


def movements(tag, series, period):
    """Compare the single aggregate to a complete alternative partition when available."""
    pieces = {k: v for k, v in series.items() if k != period}
    try:
        spans = partition(series, period)
        parts = partition(pieces, period) if pieces and contiguous(sorted(pieces), *period) else []
    except ValueError:
        spans = parts = []
    observations = {k: point(rows) for k, rows in series.items()}

    def total(keys):
        values = [observations[k]["value"] for k in keys]
        return sum(values) if keys and None not in values else None

    amount = total(spans)
    conflict = bool(parts and (total(parts) is None or total(parts) != amount))
    return dict(
        concept=tag,
        value=None if conflict else amount,
        conflict=conflict,
        points=[dict(start=k[0], end=k[1], used=k in spans, **x) for k, x in observations.items()],
    )


def column(member, unit, opening, closing, activity, period):
    issues = []

    def balance(data):
        candidates = [dict(concept=tag, **point(rows)) for tag, rows in data.items()]
        valid = (
            BOOK
            if unit == "USD"
            else (
                {"SharesOutstanding", "CommonStockSharesOutstanding"}
                if member == COMMON
                else {"TreasuryStockCommonShares"}
            )
        )
        value = None
        if len(candidates) == 1 and candidates[0]["concept"] in valid:
            value = candidates[0]["value"]
        if value is None:
            issues.append("missing or disputed balance")
        return dict(value=value, candidates=candidates)

    start, end = balance(opening), balance(closing)
    if start["value"] is not None and end["value"] is not None and set(opening) != set(closing):
        issues.append("changed balance concept")
    lines = []
    for tag, spans in activity.items():
        signed = direction(tag, member, unit)
        term = movements(tag, spans, period)
        lines.append(dict(sign=signed, **term))
        if signed is None:
            issues.append("review movement " + tag)
        if term["value"] is None:
            issues.append("verify duration and precision " + tag)
    if not lines:
        issues.append("no reported movements")
    difference = (
        None
        if issues
        else end["value"] - start["value"] - sum(x["sign"] * x["value"] for x in lines)
    )
    return dict(
        member=member,
        unit=unit,
        opening=start,
        closing=end,
        lines=lines,
        issues=issues,
        residual=difference,
    )


def bridge(mapping, inventory):
    start, end = mapping["start"], mapping["source"]["end"]
    previous = (date.fromisoformat(start) - timedelta(days=1)).isoformat()
    opening = Period(dict(start=previous, source=dict(end=previous)), inventory)
    current = Period(mapping, inventory)

    def group():
        return defaultdict(dict)

    first, last, flows = group(), group(), group()
    for period, balances in ((opening, first), (current, last)):
        for (tag, axis, member, u), series in period.facts.items():
            if axis != AXIS:
                continue
            key = member, "USD" if u == USD else "shares"
            if (None, period.end) in series:
                balances[key][tag] = series[None, period.end]
            if period is current:
                activity = {k: r for k, r in series.items() if k[0]}
                if activity:
                    flows[key][tag] = activity
    exceptions = []
    for row in inventory["rows"]:
        c = inventory["contexts"].get(row["context"], {})
        axes = c.get("axes", [])
        if not any(gaap(a[1]) == AXIS for a in axes):
            continue
        if c.get("instant") not in (previous, end) and not (
            c.get("start") and start <= c["start"] <= c["end"] <= end
        ):
            continue
        if len(axes) != 1 or not gaap(axes[0][2]) or not gaap(row["concept"]) or row["reason"]:
            exceptions.append(
                dict(
                    key=row["key"],
                    ordinal=row["ordinal"],
                    concept=row["concept"],
                    context=row["context"],
                )
            )
    columns = [
        column(*k, first[k], last[k], flows[k], (start, end))
        for k in sorted(first.keys() | last.keys() | flows.keys())
        if k in SIGNS
    ]
    return dict(
        start=start,
        end=end,
        opening=previous,
        columns=columns,
        physical_units=physical_units(inventory, previous, end),
        review=exceptions,
        scope="Reported GAAP columns only. Review extensions, classifications, overlapping concepts and omitted movements. A zero signed difference does not verify ownership, class, settlement or valuation.",
    )


def investigate(db, view, audit):
    """Only inspect the observations behind verified-period core checks."""
    result = {}
    for slot, period in audit["periods"].items():
        if slot not in ("annual", "prior", "current"):
            continue
        at = view["cutoff"]
        mapping = period["mapping"]
        record = db.get(mapping, at)
        oid = view["observations"][slot]["id"]
        require(
            record["kind"] == "mapping" and record["parents"] == [oid], "changed equity observation"
        )
        source = record["data"]["value"]
        observation = db.get(oid, at)
        inv = observation["data"]["value"]
        require(
            observation["kind"] == "observation"
            and inv["accession"] == source["source"]["acc"]
            and source["start"] == period["start"]
            and source["source"]["end"] == period["end"],
            "changed fiscal basis",
        )
        issuer = view["identity"]["issuer"]
        rows = [
            r for r in inv["rows"] if inv["contexts"].get(r["context"], {}).get("entity") == issuer
        ]
        result[slot] = dict(
            mapping=mapping,
            observation=oid,
            receipts=observation["parents"],
            excluded_other_contexts=len(inv["rows"]) - len(rows),
            **bridge(source, dict(inv, rows=rows)),
        )
    return result
