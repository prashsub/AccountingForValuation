"""Private annual EPS supplements for missing observations on one approved session."""

import argparse
import json
import re
from collections import Counter
from math import isfinite
from pathlib import Path
from zipfile import ZipFile

from . import index_claims as claims
from . import index_financial as sector
from . import index_recovery as rec
from . import index_settlement as prices
from .anchor import RATES
from .index_annual import annual
from .index_claims import positive, require
from .index_screen import digest
from .index_sources import day, encoded

VERSION = "annual-eps-supplement-1"


def check_earnings(y, note):
    values = y["values"]
    eps, mean = note["eps"], note["average"]
    require(y["missing"].get("basic_eps") == "absent" and "basic_eps" not in values
            and type(eps) in (int, float) and isfinite(eps) and eps > 0 and positive(mean)
            and values.get("basic_shares", mean) == mean, "ineligible EPS supplement")
    income = values.get("common_income", values.get("net_income"))
    require(positive(income) and abs(income / mean - eps) <= .005, "earnings do not corroborate EPS")


def count(note, a, observed, points, year):
    units = note["shares"]
    require(positive(units) and claims.near(units, note["average"]),
            "average and fiscal counts differ")
    if "CommonStockSharesOutstanding" in a:
        require(units == a["CommonStockSharesOutstanding"], "direct count mismatch")
    if {"CommonStockSharesIssued", "TreasuryStockCommonShares"} <= a.keys():
        require(units == a["CommonStockSharesIssued"] - a["TreasuryStockCommonShares"],
                "share arithmetic mismatch")
    if observed:
        require(claims.near(observed[1], units), "cover conflict")
    if "classes" in note:
        parts = note["classes"]
        require(isinstance(parts, list) and len(parts) > 1 and all(positive(c) for c in parts)
                and sum(parts) == units and note.get("equivalent") is True, "unverified classes")
    if "cover" in note:
        # A supplementary cover must come from this same annual filing.
        extra = note["cover"]
        counts = extra["classes"]
        require("classes" in note and not observed and isinstance(counts, list)
                and len(counts) == len(note["classes"]) and all(positive(c) for c in counts)
                and all(claims.near(n, m) for n, m in zip(counts, note["classes"], strict=True))
                and day(year["end"]) < day(extra["date"]) <= day(year["filed"])
                and (day(extra["date"]) - day(year["end"])).days <= 90,
                "invalid supplemental cover")
        points.append([extra["date"], year["filed"], sum(counts)])
    return units


def recover(row, stock, doc, point, note, session):
    require(row["after"] == "held" and not row.get("close") and row["hold_10"] == "basic EPS absent"
            and stock["classes"] == 1 and stock["reason"] == "basic EPS absent"
            and "REIT" not in stock["industry"].upper() and stock["sector"] != "Financials"
            and str(doc["cik"]).zfill(10) == stock["cik"]
            and all(stock[k] == note[k] == row[k] for k in ("company", "cik", "accession", "end", "filed")),
            "identity or scope mismatch")
    if note["decision"] == "hold":
        return dict(row, note=note["reason"], original_hold=row["hold_10"])
    y = annual(doc, day(session))[0]
    prefix = (f"https://www.sec.gov/Archives/edgar/data/{int(row['cik'])}/"
              + row["accession"].replace("-", "") + "/")
    require(not y["flags"] and not y["senior_evidence"] and y["filed"] < session
            and all(y[k] == row[k] for k in ("accession", "end", "filed"))
            and all(y["missing"].get(k) in (None, "absent") for k in sector.FIELDS)
            and note["decision"] == "match" and note.get("common_reviewed") is True
            and note["source"].startswith(prefix)
            and re.fullmatch(r"[A-Za-z0-9_-]+\.htm", note["source"][len(prefix):])
            and note["reason"].strip(),
            "invalid filing review")
    check_earnings(y, note)
    a = rec.instant_facts(doc["facts"]["us-gaap"], y, rec.SHARES | sector.CAPITAL |
                          sector.VALUE | {"StockholdersEquity", rec.TOTAL, "MinorityInterest"})
    parent = a.get("StockholdersEquity")
    require(positive(parent) and parent == y["values"].get("parent_equity")
            and not any(v for k, v in a.items() if k.startswith("PreferredStock"))
            and not y["values"].get("preferred_dividends"), "unresolved equity")
    if rec.TOTAL in a and "MinorityInterest" in a:
        require(a[rec.TOTAL] - a["MinorityInterest"] == parent, "parent equity mismatch")
    observed = rec.cover_observation(doc, stock)
    points = [p for p in prices.share_points(doc) if p[1] < session]
    units = count(note, a, observed, points, y)
    eps = note["eps"]
    x = dict(stock, eps=eps, benchmarks=[dict(rate=r, capitalization=eps / r) for r in RATES])
    values = dict(y["values"], closing_shares=units)
    source = prices.compare_row(x, values, point, dict(note, points=points))
    require(source.get("close") and source["session"] == session, "price or share basis unresolved")
    info = dict(method="annual", book=parent / units, shares=units, equity="parent",
                denominator="reviewed fiscal", share_date=y["end"], equity_amount=parent,
                proof="reviewed common equity", share_check="average and subsequent evidence")
    if observed or "cover" in note:
        stamp, n = observed or (note["cover"]["date"], sum(note["cover"]["classes"]))
        info.update(cover_date=stamp, cover_count=n)
    result = rec.result(x, source, info)
    result.update(before="held", after=rec.category(result), claim="filed basic EPS",
                  original_hold=row["hold_10"], segment=row["segment"], route="annual EPS note",
                  note=note["reason"], sources=note["source"], average_shares=note["average"])
    result["next_step"] = sector.next_step(result)
    return result


def grant_for(review, upstream, session):
    return dict(scope=VERSION, session=session, review_sha256=digest(encoded(review)),
                upstream_sha256=digest(encoded(upstream)))


def compute(folder, facts, paths, session, review, grant, consent, approval, financial,
            permission, prior, prior_grant, notes, authorization):
    allowed, rows = claims.compute(folder, facts, paths, session, review, grant, consent, approval,
                                   financial, permission, prior, prior_grant if authorization else {})
    if not allowed:
        return False, rows
    entries = notes["entries"]
    require(authorization == grant_for(notes, prior_grant, session)
            and notes["run"] == folder.name and notes["session"] == session
            and set(entries) == {r["symbol"] for r in rows if r.get("hold_10") == "basic EPS absent"},
            "EPS permission or cohort mismatch")
    _, stocks, _, _, groups = prices.intake(folder, paths)
    points = {s: p for s, group in groups.items() for p in group if p["session"] == session}
    with ZipFile(facts) as z:
        for i, (row, x) in enumerate(zip(rows, stocks, strict=True)):
            row["before"] = row["after"]
            if row["symbol"] in entries:
                doc = json.loads(z.read("CIK" + row["cik"] + ".json"))
                rows[i] = recover(row, x, doc, points.get(row["symbol"]), entries[row["symbol"]], session)
    return True, rows


def run(folder, facts, paths, session, review, grant, consent, approval, financial,
        permission, prior, prior_grant, notes, authorization, out):
    if (out.resolve().is_relative_to(folder.parent.parent.resolve())
            or (out.exists() and any(out.iterdir()) and not (out / VERSION).is_file())):
        raise ValueError("use a separate EPS directory")
    allowed, rows = compute(folder, facts, paths, session, review, grant, consent, approval,
                            financial, permission, prior, prior_grant, notes, authorization)
    summary, items = sector.summarize(rows)
    summary["eps_review"] = dict(Counter(r["after"] for r in items
                                         if r.get("original_hold") == "basic EPS absent"))
    meta = dict(version=VERSION, session=session, annual=folder.name, authorized=allowed,
                review=digest(encoded(review)), grant=digest(encoded(grant)),
                consent=digest(encoded(consent)), approval=digest(encoded(approval)),
                financial=digest(encoded(financial)), permission=digest(encoded(permission)),
                claims=digest(encoded(prior)), prior_grant=digest(encoded(prior_grant)),
                notes=digest(encoded(notes)), authorization=digest(encoded(authorization)),
                warning="Private historical sensitivity. Manual annual and price evidence.")
    return sector.export(rows, items, summary, meta, out, VERSION, ("original_hold", "claim", "average_shares"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("run", "facts", "review", "grant", "consent", "approval", "sector-review",
                "sector-grant", "claims-review", "claims-grant", "eps-review", "eps-grant", "out"):
        parser.add_argument("--" + key, type=Path, required=key in ("run", "facts", "review", "out"))
    parser.add_argument("--archives", type=Path, nargs="+", required=True)
    parser.add_argument("--session", required=True)
    a = parser.parse_args()

    def load(path):
        return json.loads(path.read_bytes()) if path else {}

    print(json.dumps(run(a.run, a.facts, a.archives, a.session, load(a.review), load(a.grant),
                         load(a.consent), load(a.approval), load(a.sector_review),
                         load(a.sector_grant), load(a.claims_review), load(a.claims_grant), load(a.eps_review), load(a.eps_grant),
                         a.out), indent=2))


if __name__ == "__main__":
    main()
