"""Price-free business evidence and separate diagnostics on frozen forecasts."""

import re
from datetime import date, timedelta
from pathlib import Path

from .annual_checks import load_exports
from .annual_notes import primary_xml, text
from .annual_screen import read
from .bundles import check
from .coverage import index, pinned
from .edgar import filings
from .history import digest
from .inline_inventory import member
from .quarter_roles import primary

FLOW = {
    "sales": "RevenueFromContractWithCustomerExcludingAssessedTax",
    "operating": "OperatingIncomeLoss",
    "income": "NetIncomeLoss",
    "tax": "IncomeTaxExpenseBenefit",
    "cash_capex": "PaymentsToAcquirePropertyPlantAndEquipment",
    "depreciation": "Depreciation",
    "compensation": "ShareBasedCompensation",
    "paid": "PaymentsOfDividendsCommonStock",
    "purchases": "PaymentsForRepurchaseOfCommonStock",
    "cash_flow": "NetCashProvidedByUsedInOperatingActivities",
}
STOCK = {
    "assets": "Assets",
    "liabilities": "Liabilities",
    "book": "StockholdersEquity",
    "shares": "CommonStockSharesOutstanding",
    "plant": "PropertyPlantAndEquipmentNet",
    "debt": "LongTermDebtNoncurrent",
    "current": "LongTermDebtCurrent",
}
PRETAX = (
    "IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments",
    "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",
)


def select_cell(rows, doc, start):
    amounts = {
        r["val"]
        for r in rows
        if r["accn"] == doc["acc"]
        and r["form"] == doc["form"]
        and r["filed"] == doc["filed"]
        and r["end"] == doc["end"]
        and r.get("start") == start
    }
    (amount,) = amounts
    check(type(amount) is int, "whole units")
    return amount


def original(gaap, doc):
    end = date.fromisoformat(doc["end"])
    start = (end.replace(year=end.year - 1) + timedelta(days=1)).isoformat()
    values = {}
    for k, concept in (FLOW | STOCK).items():
        unit = "shares" if k == "shares" else "USD"
        values[k] = select_cell(gaap[concept]["units"][unit], doc, None if k in STOCK else start)
    roles = []
    for concept in PRETAX:
        rows = gaap.get(concept, {}).get("units", {}).get("USD", [])
        if any(
            r["accn"] == doc["acc"] and r["end"] == doc["end"] and r.get("start") == start
            for r in rows
        ):
            roles.append((concept, select_cell(rows, doc, start)))
    ((role, values["pretax"]),) = roles
    check(
        values["assets"] == values["liabilities"] + values["book"]
        and values["income"] + values["tax"] == values["pretax"]
        and min(values[k] for k in ("book", "sales", "shares", "income", "pretax")) > 0,
        "historic statement",
    )
    return dict(source=doc, start=start, pretax_role=role, values=values)


def cloud(raw):
    # Optional presentation check. Gross margin of a business line is not operating margin.
    s = text(primary_xml(raw))
    margins = re.findall(r"cloud gross margin percentage decreased to (\d+)% driven by", s)
    growth = re.findall(r"cloud revenue increased (\d+)% to \$([\d.]+) billion", s)
    if len(growth) == len(margins) == 1:
        return dict(
            growth=int(growth[0][0]) / 100,
            sales_bn=float(growth[0][1]),
            gross_margin=int(margins[0]) / 100,
            locator="Annual MD&A cloud growth and gross margin",
        )
    return None


def evidence(cfg, p, report):
    at = report["cutoff"]
    issuer = p["issuer"]
    check(read(cfg["annual"])["metrics_allowed"] is True, "permission")
    exports = load_exports([[Path(cfg[k]) for k in ("facts", "submissions")]])
    facts, sub, hashes = exports[issuer]
    check(hashes == p["export_hashes"], "changed export vintage")
    docs = [
        d
        for d in filings(sub, issuer).values()
        if d["available"] <= at and d["form"].startswith("10-K")
    ]
    selected = sorted(docs, key=lambda d: d["end"])[-10:]
    check(
        len(selected) >= 5
        and all(d["form"] == "10-K" and d["accepted"] for d in selected)
        and selected[-1]["acc"] == p["accession"],
        "original annual coverage",
    )
    rows = [original(facts["facts"]["us-gaap"], doc) for doc in selected]
    for previous, row in zip(rows, rows[1:]):
        check(
            date.fromisoformat(previous["source"]["end"]) + timedelta(days=1)
            == date.fromisoformat(row["start"]),
            "annual gap",
        )
    last = rows[-1]["values"]
    reported = report["statement"]["reported"]
    check(all(last[k] == reported[k] for k in last.keys() & reported.keys()), "annual disagreement")
    check(last["purchases"] == reported["buybacks"] + reported["paid_less_equity"], "payment")
    manifest = Path(cfg["manifest"])
    (annual,) = index(pinned(manifest))[p["symbol"], at]["chain"]
    raw = member(manifest.parent, annual["files"][annual["primary"]])
    _, _, item, _ = primary(Path(cfg["interim"]), issuer, exports, p["quarter"], at)
    quarter = filings(sub, issuer)[p["quarter"]]
    check(selected[-1]["end"] < quarter["end"] < at, "quarter")
    return dict(
        rows=rows,
        roles=FLOW | STOCK,
        units="USD and ending shares",
        exports=hashes,
        vintage="Retrospective reconstruction. Original annual observations only. Earlier accepted filings outside supplied recent metadata unavailable.",
        cloud=cloud(raw),
        annual_observed=report["earnings"]["observed"],
        interim=quarter,
        interim_observed=item["receipt"]["observed"],
        forecast_from=selected[-1]["end"],
        decision=at,
        id=digest(rows),
    )


def rundown(book, premium, rate, shares, periods, runoff):
    return [
        (rate * book + premium * (periods - i) / periods + runoff.get(i, 0)) / shares
        for i in range(1, periods + 1)
    ]


def diagnose(intrinsic):
    """Replay only. Do not pass a historical control to a new business forecast."""
    from .common_attribution import reproduce

    frozen = reproduce(intrinsic)
    check(frozen == intrinsic["forward"], "reproduction")
    b = frozen["paths"]["base"]
    years = b["years"]
    last = years[-1]
    funding = frozen["financing"]
    flows = (
        {v["year"] - len(years): float(v["net"]) for v in funding["schedule"][1:]}
        if funding
        else {}
    )
    end = float(last["closing"])
    shares = int(last["shares_out"])
    premium = float(last["residual"]) - flows.get(0, 0)
    rate = float(b["rate"])
    tail = rundown(end, premium, rate, shares, frozen["economics"]["fade_years"], flows)
    check(abs(tail[0] - float(b["terminal_income"]) / shares) < 0.01, "control")
    return dict(
        frozen=frozen["id"],
        annual=[float(y["owner_earnings"]) / int(y["shares_in"]) for y in years],
        closing_book=end / shares,
        charge=rate * end / shares,
        initial_premium=premium / shares,
        tail=tail,
        base=float(b["value"]),
        expiry=float(b["expiry"]),
        persistent=float(b["persistent"]),
    )
