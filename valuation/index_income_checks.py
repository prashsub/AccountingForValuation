"""Discover potentially nonrecurring items, without adjusting earnings or adding overlapping tags."""
import json
from zipfile import ZipFile

from .index_claims import require
from .index_screen import cached, digest
from .index_sources import members

TAGS = (
    "DeconsolidationGainOrLossAmount", "GainLossOnSaleOfBusiness",
    "IncomeLossFromDiscontinuedOperationsNetOfTax",
    "IncomeLossFromDiscontinuedOperationsNetOfTaxAttributableToReportingEntity",
    "IncomeLossFromEquityMethodInvestments", "GainLossOnDispositionOfAssets",
    "GainsLossesOnExtinguishmentOfDebt", "GainLossOnSaleOfInvestments",
    "GainLossOnInvestments", "LitigationSettlementAmount",
    "AssetImpairmentCharges", "GoodwillImpairmentLoss",
)


def signals(row, years, facts):
    """Match only selected annual and YTD contexts. A tag is a lead, never a deduction."""
    if not years or row["earnings_hold"] == "REIT paused":
        return []
    annual = years[0]
    periods = [("annual", "10-K", annual["accession"], annual["filed"], annual["start"], annual["end"])]
    if row["earnings_basis"] == "TTM":
        periods += [(name, "10-Q", row["earnings_accession"], row["earnings_filed"], start, end)
                    for name, start, end in (
                        ("current", row["current_ytd_start"], row["earnings_end"]),
                        ("comparative", annual["start"], row["prior_ytd_end"]))]
    result = []
    for tag in TAGS:
        points = facts.get(tag, {}).get("units", {}).get("USD", [])
        if not points:
            continue
        values = {}
        for name, form, accession, filed, start, end in periods:
            found = {p["val"] for p in points if p["accn"] == accession and p["form"] == form
                     and p["filed"] == filed < row["as_of"] and p.get("start") == start and p["end"] == end}
            if len(found) > 1:
                values[name] = "conflict"
            elif found:
                values[name] = found.pop()
        if not any(values.values()):
            continue
        ttm = None
        if len(values) == 3 and "conflict" not in values.values():
            ttm = values["annual"] + values["current"] - values["comparative"]
        result.append(dict(cik=row["cik"], symbol=row["symbol"], cutoff=row["as_of"], tag=tag,
                           annual_accession=annual["accession"], earnings_accession=row.get("earnings_accession"),
                           annual=values.get("annual"), current=values.get("current"),
                           comparative=values.get("comparative"), ttm=ttm))
    return result


def screen(inputs, stamp, archive, out):
    result = {}
    with ZipFile(archive) as source:
        index = members(source, inputs)
        for cik, item in inputs.items():
            view = item["views"][stamp]
            row = view["row"]
            identity = dict(tags=list(TAGS), version="earnings-leads-1", source=item["source"],
                            cik=cik, symbol=row["symbol"], as_of=stamp, profiles=item["profiles"],
                            annual=row["annual_accession"], selected=row.get("earnings_accession"))

            def build():
                if not item["source"] or not view["years"] or row["earnings_hold"] == "REIT paused":
                    return []
                data = source.read(index[f"CIK{cik}.json"])
                require(digest(data) == item["source"], "changed issuer facts")
                facts = json.loads(data)
                require(str(facts["cik"]).zfill(10) == cik, "foreign issuer facts")
                return signals(row, view["years"], facts["facts"].get("us-gaap", {}))

            result[cik], _ = cached(out, identity, build)
    return result
