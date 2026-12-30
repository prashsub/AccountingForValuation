"""Opt-in evidence recovery for a single historical residual earnings screen."""

import argparse
import json
from collections import Counter
from math import isfinite
from pathlib import Path
from zipfile import ZipFile

from . import index_implied as prior
from . import index_settlement as prices
from .index_annual import annual
from .index_model import screen
from .index_screen import csv_bytes, digest
from .index_sources import atomic, day, encoded, sha
from .sessions import last_session

VERSION = "common-recovery-1"
TOTAL = "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"
RETAINED = "RetainedEarningsAccumulatedDeficit"
OCI = "AccumulatedOtherComprehensiveIncomeLossNetOfTax"
COMBINED = "CommonStocksIncludingAdditionalPaidInCapital"
APIC = "AdditionalPaidInCapitalCommonStock"
SHARES = {"CommonStockSharesOutstanding", "CommonStockSharesIssued", "TreasuryStockCommonShares",
          "PreferredStockSharesOutstanding", "PreferredStockSharesIssued"}
DOLLARS = {TOTAL, "MinorityInterest", "StockholdersEquity", RETAINED, OCI, COMBINED, APIC,
           "CommonStockValue", "CommonStockValueOutstanding", "TreasuryStockCommonValue",
           "TreasuryStockValue", "PreferredStockValue", "PreferredStockValueOutstanding"}


def instant_facts(gaap, y, tags=None):
    values = {}
    for tag in (SHARES | DOLLARS if tags is None else tags):
        unit = "shares" if tag in SHARES else "USD"
        for u, facts in gaap.get(tag, {}).get("units", {}).items():
            for p in facts:
                if (p["form"] != "10-K" or p["accn"] != y["accession"] or p.get("start")
                        or p["end"] != y["end"] or p["filed"] != y["filed"]):
                    continue
                n = p["val"]
                if (u != unit or type(n) not in (int, float) or not isfinite(n)
                        or int(n) != n or (tag in SHARES and n < 0) or values.get(tag, n) != n):
                    raise ValueError("ambiguous instant fact")
                values[tag] = int(n)
    return values


def components(a, equity):
    """Only a conditional proxy. No plug, inferred preferred amount or tolerance."""
    if any(v for k, v in a.items() if k.startswith("PreferredStock")):
        return False
    if RETAINED not in a or OCI not in a:
        return False
    common = {a[k] for k in ("CommonStockValue", "CommonStockValueOutstanding") if k in a}
    treasury = {a[k] for k in ("TreasuryStockValue", "TreasuryStockCommonValue") if k in a}
    if len(common) > 1 or len(treasury) > 1 or (not treasury and a.get("TreasuryStockCommonShares")):
        return False
    capital = {a[COMBINED]} if COMBINED in a else set()
    if common and APIC in a:
        capital.add(common.pop() + a[APIC])
    if len(capital) != 1:
        return False
    total = capital.pop() + a[RETAINED] + a[OCI]
    if treasury:
        cost = treasury.pop()
        if cost < 0:
            return False
        total -= cost
    return total == equity


def denominator(a, observed, fallback):
    if "CommonStockSharesOutstanding" in a:
        n = a["CommonStockSharesOutstanding"]
        return (n, "reported") if n > 0 else None
    if observed and "CommonStockSharesIssued" in a and "TreasuryStockCommonShares" in a:
        n = a["CommonStockSharesIssued"] - a["TreasuryStockCommonShares"]
        if n > 0 and abs(observed[1] - n) * 100 <= n:
            return n, "issued less treasury"
    if fallback:
        return fallback[1], "cover"


def cover_observation(doc, x):
    tag = doc["facts"].get("dei", {}).get("EntityCommonStockSharesOutstanding", {})
    points = {(p["end"], p["val"]) for p in tag.get("units", {}).get("shares", [])
              if p["form"] == "10-K" and p["accn"] == x["accession"] and p["filed"] == x["filed"]}
    if len(points) == 1:
        date, n = points.pop()
        if (x["end"] <= date <= x["filed"] and (day(date) - day(x["end"])).days <= 90
                and type(n) in (float, int) and isfinite(n) and n > 0 and n == int(n)):
            return date, int(n)


def share_check(a, direct, observed):
    if "CommonStockSharesIssued" not in a or "TreasuryStockCommonShares" not in a:
        return "no arithmetic comparison"
    derived = a["CommonStockSharesIssued"] - a["TreasuryStockCommonShares"]
    if abs(direct - derived) * 20 <= direct:
        return "within 5%"
    if observed and abs(direct - observed[1]) * 20 <= direct:
        return "direct corroborated by cover"
    return "unresolved share discrepancy"


def recover(x, year, doc):
    data = allocation(x, year, doc)
    if data.get("denominator") != "reported":
        return data
    observed = cover_observation(doc, x)
    try:
        counts = instant_facts(doc["facts"].get("us-gaap", {}), year, SHARES)
    except ValueError as exc:
        return {"hold": str(exc)}
    check = share_check(counts, data["shares"], observed)
    if check == "unresolved share discrepancy":
        return {"hold": check, "share_check": check}
    if observed:
        if abs(data["shares"] - observed[1]) * 20 > data["shares"]:
            return {"hold": "fiscal and cover counts diverge"}
        data.update(cover_date=observed[0], cover_count=observed[1])
    return data | {"share_check": check}


def allocation(x, year, doc):
    if not x["benchmarks"]:
        return {"hold": x["reason"]}
    if "book_proxy" in x:
        return prior.basis(x, year, None) | dict(denominator="reported", equity="parent",
                                                 equity_amount=x["parent_equity"])
    v, missing = year["values"], year["missing"]
    fallback = prior.cover(doc, x, v.get("basic_shares"))
    # A direct parent and affirmative allocation do not use common capital tags.
    # Multi-currency disclosures in an unrelated component cannot change that book.
    tags = None
    if "parent_equity" in v and any(v.get(k) == 0 for k in (
            "preferred", "preferred_shares", "preferred_issued_shares")):
        tags = SHARES | {"StockholdersEquity", "PreferredStockValue", "PreferredStockValueOutstanding"}
    try:
        a = instant_facts(doc["facts"].get("us-gaap", {}), year, tags)
    except ValueError as exc:
        return {"hold": str(exc)}
    observed = cover_observation(doc, x)
    pair = denominator(a, observed, fallback)
    if not pair or missing.get("closing_shares") not in (None, "absent"):
        return {"hold": "closing shares unresolved"}
    n, source = pair
    if observed and abs(observed[1] - n) * 20 > n:
        return {"hold": "fiscal and cover counts diverge"}
    if source == "cover" and "CommonStockSharesIssued" in a and "TreasuryStockCommonShares" in a:
        other = a["CommonStockSharesIssued"] - a["TreasuryStockCommonShares"]
        if other <= 0 or abs(other - n) * 20 > n:
            return {"hold": "cover and derived counts diverge"}
    if (missing.get("basic_shares") not in (None, "absent")
            or ("basic_shares" in v and not .5 < v["basic_shares"] / n < 2)):
        return {"hold": "conflicting share basis"}
    if missing.get("parent_equity") not in (None, "absent"):
        return {"hold": "conflicting parent equity"}
    amount, origin = a.get("StockholdersEquity"), "parent"
    if amount is None and TOTAL in a:
        if "MinorityInterest" in a:
            amount, origin = a[TOTAL] - a["MinorityInterest"], "total less minority"
        else:
            amount, origin = a[TOTAL], "consolidated ceiling"
    if amount is None or amount <= 0:
        return {"hold": "nonpositive or uncertain equity"}
    tied = components(a, amount)
    senior = (year["senior_evidence"] or v.get("preferred_dividends")
              or any(val for k, val in a.items() if k.startswith("PreferredStock")))
    proof = next((k for k in ("preferred", "preferred_shares", "preferred_issued_shares")
                  if v.get(k) == 0), None)
    if any(missing.get(k) not in (None, "absent") for k in (
            "preferred", "preferred_shares", "preferred_issued_shares", "preferred_dividends")):
        return {"hold": "ambiguous senior evidence"}
    if senior:
        income, average = v.get("common_income"), v.get("basic_shares")
        if (not income or income <= 0 or not average or average <= 0
                or abs(income / average - x["eps"]) > .005):
            return {"hold": "senior claims without corroborated common EPS"}
        proof = "senior exposure, common EPS corroborated"
        bounded = True
    else:
        bounded = not tied and (not proof or origin == "consolidated ceiling")
        if tied and (not proof or origin == "consolidated ceiling"):
            proof = "exact common components"
            if origin == "consolidated ceiling":
                origin = "components tie to consolidated"
    method = "cover" if source == "cover" else "annual"
    if bounded:
        method = "cover bound" if source == "cover" else "parent bound"
    info = dict(method=method, proof=proof or "unresolved allocation", equity=origin,
                shares=n, denominator=source, equity_amount=amount,
                share_date=fallback[0] if source == "cover" else x["end"])
    if observed:
        info.update(cover_date=observed[0], cover_count=observed[1])
    info["parent_per_share" if bounded else "book"] = amount / n
    return info

def rematch(stock, doc, session, point, entry, pin):
    if not pin or entry.get("decision") != "match":
        return None
    if (any(entry.get(k) != stock.get(k) for k in ("accession", "cik", "company"))
            or str(doc["cik"]).zfill(10) != stock["cik"]):
        raise ValueError("stale review identity")
    years = annual(doc, day(session))
    if not years:
        return None
    year = years[0]
    expected = dict(cik=stock["cik"], cusip=entry["cusip"], accession=year["accession"],
                    superseding=stock["accession"])
    if pin != expected or year["filed"] >= session or stock["filed"] < session:
        raise ValueError("earlier filing mismatch")
    item = {k: stock[k] for k in ("symbol", "cik", "company", "sector", "industry", "classes")}
    earlier = screen(item, years)
    points = [p for p in prices.share_points(doc) if p[1] < session]
    updated = dict(entry, accession=earlier["accession"], points=points)
    row = prices.compare_row(earlier, year["values"], point, updated)
    return earlier, year, row


def result(stock, source, info):
    row = dict.fromkeys(("session", "end", "filed", "accession", "close", "file", "line",
                         "settlement", "hold"), "")
    row.update(source)
    data = prior.assess(stock, row, info)
    if "share_check" in info:
        data["share_check"] = info["share_check"]
    return data


def category(row, n=10):
    if f"growth_{n}" in row:
        return "point"
    return "range" if f"low_{n}" in row else "held"


def analyze(stock, years, point, entry, session, archive, pin):
    y = years[0] if years else {}
    source = prices.compare_row(stock, y.get("values", {}), point, entry)
    old = None
    delayed = source.get("hold") == "annual filing not available before close"
    if not source.get("close") and not (delayed and pin):
        return result(stock, source, {"hold": source["hold"]}) | {"before": "held"}
    if "book_proxy" in stock and not delayed:
        row = result(stock, source, prior.basis(stock, y, None))
        return row | dict(before=category(row), denominator="reported", equity="parent",
                          equity_amount=stock["parent_equity"], route="annual",
                          share_check="unchanged annual basis")
    doc = json.loads(archive.read("CIK" + stock["cik"] + ".json"))
    if str(doc["cik"]).zfill(10) != stock["cik"]:
        raise ValueError("wrong issuer")
    if delayed:
        match = rematch(stock, doc, session, point, entry, pin)
        if not match:
            return result(stock, source, {"hold": "no eligible earlier annual"}) | {"before": "held"}
        old = stock["accession"]
        stock, y, source = match
        before = "held"
    else:
        fallback = prior.cover(doc, stock, y["values"].get("basic_shares"))
        before = category(result(stock, source, prior.basis(stock, y, fallback)))
    info = recover(stock, y, doc) if source.get("close") else {"hold": source["hold"]}
    row = result(stock, source, info)
    row.update(before=before, superseding=old, route="earlier annual" if delayed else "current annual")
    return row


def validate(review, grant, consent, approval, key, hashes, cutoff, session):
    if not (grant and consent and approval):
        return False
    if not prices.approve(review, grant, key, hashes, cutoff):
        return False
    if (consent != dict(scope=prior.VERSION, grant_sha256=digest(encoded(grant)),
                        month=session[:7], origin=prices.ORIGIN)
            or approval.get("scope") != VERSION or approval.get("session") != session
            or approval.get("consent_sha256") != digest(encoded(consent))
            or not isinstance(approval.get("earlier"), dict)):
        raise ValueError("recovery permission mismatch")
    return True


def compute(folder, facts, paths, session, review, grant, consent, approval):
    manifest, stocks, records, hashes, groups = prices.intake(folder, paths)
    cutoff = manifest["cutoff"]
    date = day(session)
    if (date != last_session(date) or session > cutoff
            or any(p.name[8:14] != date.strftime("%Y%m") for p in paths)):
        raise ValueError("unsupported comparison date")
    allowed = validate(review, grant, consent, approval, folder.name, hashes, cutoff, session)
    points = {s: p for s, group in groups.items() for p in group if p["session"] == session}
    if not points:
        raise ValueError("no session evidence")
    if not allowed:
        return False, [dict(symbol=x["symbol"], cik=x["cik"], company=x["company"],
                            before="held", hold_10="no current permission") for x in stocks]
    if (prices.instant(review["observed"])[:10] < max(p["settlement"] for group in groups.values()
                                                     for p in group)
            or sha(facts) != manifest["companyfacts_sha256"]):
        raise ValueError("invalid source or observation date")
    with ZipFile(facts) as z:
        rows = [analyze(x, records[x["cik"]]["years"], points.get(x["symbol"]),
                        review["entries"].get(x["symbol"], {}), session, z,
                        approval["earlier"].get(x["symbol"])) for x in stocks]
    return True, rows

def summarize(rows):
    unique = {r["cik"]: r for r in rows}
    if len(unique) != 500:
        raise ValueError("incomplete roster")
    stats = {}
    for n in (8, 10, 12):
        seen = set()
        for row in rows:
            if category(row, n) != "held":
                if row["cik"] in seen or not row.get("close"):
                    raise ValueError("duplicate issuer or missing price")
                seen.add(row["cik"])
        stats[str(n)] = dict(Counter(category(row, n) for row in unique.values()))
    transitions = Counter(r["before"] + " to " + category(r) for r in unique.values())
    earlier = [r for r in rows if r.get("superseding")]
    return dict(companies=len(unique), listings=len(rows), by_rate=stats,
                transitions=dict(transitions), priced=sum(bool(r.get("close")) for r in rows),
                earlier=dict(Counter(category(r) for r in earlier)),
                denominators=dict(Counter(r["denominator"] for r in rows if category(r) == "point")),
                holds=dict(Counter(r["hold_10"] for r in unique.values() if category(r) == "held")))


def run(folder, facts, paths, session, review, grant, consent, approval, out):
    if (out.resolve().is_relative_to(folder.parent.parent.resolve())
            or (out.exists() and any(out.iterdir()) and not (out / VERSION).is_file())):
        raise ValueError("use a separate recovery directory")
    allowed, rows = compute(folder, facts, paths, session, review, grant, consent, approval)
    summary = summarize(rows)
    meta = dict(version=VERSION, session=session, annual=folder.name, authorized=allowed,
                review=digest(encoded(review)), grant=digest(encoded(grant)),
                consent=digest(encoded(consent)), approval=digest(encoded(approval)),
                warning="Private sensitivities only. Unverified claim and event assumptions.")
    for r in rows:
        r["after"] = category(r)
        if "parent_per_share" in r:
            r["ceiling_per_share"] = r.pop("parent_per_share")
    columns = ["symbol", "company", "before", "after", "session", "close", "eps", "book",
               "ceiling_per_share", "route", "equity", "proof", "denominator"]
    columns += [f"{k}_{n}" for n in (10, 8, 12) for k in ("growth", "low", "high", "residual", "hold")]
    columns += ["shares", "share_date", "equity_amount", "share_check", "cover_count", "cover_date", "method",
                "annual_issue", "price_hold", "industry", "cik", "end", "filed", "accession",
                "superseding", "file", "line", "settlement"]
    files = {"coverage.json": encoded(summary), "manifest.json": encoded(meta),
             "companies.csv": csv_bytes(columns, rows)}
    for status, name in (("point", "growth"), ("range", "bounds")):
        group = [r for r in rows if r["after"] == status]
        files[name + ".csv"] = csv_bytes(columns, sorted(group, key=lambda r: (
            r["denominator"], r.get("growth_10", r["low_10"]), r["symbol"])))
    key = digest(encoded({k: digest(v) for k, v in files.items()}))
    atomic(out / VERSION, b"private\n")
    for name, data in files.items():
        dest = out / "runs" / key / name
        if dest.exists():
            if dest.read_bytes() != data:
                raise ValueError("changed historical output")
        else:
            atomic(dest, data)
    atomic(out / "latest", (key + "\n").encode())
    return dict(id=key, coverage=summary)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("run", "facts", "review", "grant", "consent", "approval", "out"):
        parser.add_argument("--" + key, type=Path, required=key in ("run", "facts", "review", "out"))
    parser.add_argument("--archives", type=Path, nargs="+", required=True)
    parser.add_argument("--session", required=True)
    a = parser.parse_args()

    def load(path):
        return json.loads(path.read_bytes()) if path else {}

    print(json.dumps(run(a.run, a.facts, a.archives, a.session, load(a.review), load(a.grant),
                         load(a.consent), load(a.approval), a.out), indent=2))


if __name__ == "__main__":
    main()
