"""Private, opt-in comparison and specialist diagnostics from a frozen index run."""

import argparse
import json
from collections import Counter
from fractions import Fraction
from pathlib import Path

from . import bulk_close
from .index_model import compare
from .index_screen import csv_bytes, digest
from .index_sources import atomic, day, encoded
from .observations import instant
from .sessions import last_session


def frozen(folder):
    """Verify both the entire snapshot and the original price-free issuer results."""
    def read(name):
        return json.loads((folder / f"{name}.json").read_bytes())

    manifest, rows, records = read("manifest"), read("screen"), read("annual")
    key = digest(encoded(dict(manifest=manifest, records=records, results=rows)))
    if key != folder.name or len(records) != 500 or {x["cik"] for x in rows} != records.keys():
        raise ValueError("incomplete or modified index run")
    for row in rows:
        row.pop("market", None)
    if len({x["symbol"] for x in rows}) != len(rows):
        raise ValueError("duplicate listing")
    if manifest["standalone_sha256"] != digest(encoded(rows)):
        raise ValueError("changed standalone screen")
    return manifest, rows, records


def identity(row):
    return {k: row.get(k) for k in ("symbol", "cik", "company", "industry", "end", "accession")}


def specialist_row(item, years):
    reit = "REIT" in item["industry"].upper()
    row = dict(identity(item), method="REIT cash flow" if reit else "parent equity")
    if not years or years[0]["flags"] or not years[0]["start"]:
        return dict(row, reason="current filing unresolved")
    now = years[0]
    v = now["values"]
    if reit:
        # Cash flow is consolidated. A common distribution is only one of its demands.
        cash, paid = v.get("cash_flow"), v.get("dividends_paid")
        if cash is None:
            return dict(row, reason="missing operating cash flow")
        row["cash_flow"] = cash
        if paid is None or paid <= 0:
            return dict(row, reason="no positive reported common cash payment")
        return dict(row, dividends_paid=paid, cash_flow_over_common_dividends=cash / paid)
    if len(years) < 2 or "net_income" not in v:
        return dict(row, reason="missing prior period or parent income")
    prior = years[1]
    if (set(prior["flags"]) - {"stale", "subsequent split"}
            or (day(now["start"]) - day(prior["end"])).days != 1):
        return dict(row, reason="prior period unresolved")
    opening = prior["values"].get("parent_equity")
    if opening is None or opening <= 0:
        return dict(row, reason="missing or nonpositive opening parent equity")
    earnings = v["net_income"]
    row.update(parent_income=earnings, opening_parent_equity=opening,
               prior_accession=prior["accession"], parent_return=earnings / opening)
    for rate in (8, 10, 12):
        row[f"parent_residual_{rate}"] = earnings - opening * rate / 100
    return row


def match(stock, item, grants, session, cutoff):
    """Use only a reviewed session. Fail closed per listing and retain the original row."""
    row = dict(identity(stock), confidence=stock["confidence"], reason=stock["reason"])
    if not stock["benchmarks"]:
        return dict(row, hold=stock["reason"])
    row["eps"] = stock["eps"]
    for point in stock["benchmarks"]:
        n = round(point["rate"] * 100)
        row[f"flat_{n}"] = float(Fraction(str(stock["eps"])) * 100 / n)
    if not item:
        return dict(row, hold="no reviewed receipt")
    try:
        if not (item["symbol"] == stock["symbol"]
                and item["security"].split(":")[0] == stock["cik"]
                and item["accession"] == stock["accession"]
                and item["date"] == session
                and day(stock["filed"]) < day(session) <= cutoff):
            return dict(row, hold="wrong issuer, listing, filing or session")
        if any(item.get(k) is not True for k in ("same_claim", "split_checked", "events_checked")):
            return dict(row, hold="incomplete claim, split or event review")
        inst = item["instrument"]
        if (day(inst["last_split"]) > day(stock["end"])
                or not day(session) < day(instant(inst["reviewed"])[:10]) <= cutoff
                or day(inst["through"]) > day(instant(inst["reviewed"])[:10])):
            return dict(row, hold="changed share basis or review outside cutoff")
        if inst["entitlement"] not in ("unchanged", "settled-ex"):
            return dict(row, hold="unresolved distribution")
        if not isinstance(item["receipts"], list) or not item["receipts"]:
            return dict(row, hold="missing price evidence")
        if any(r["mode"] not in ("export", "automatic") for r in item["receipts"]):
            return dict(row, hold="manual scenario only")
        q = bulk_close.resolve(item, grants, policy=bulk_close.POLICY)
        price = float(q["close"])
        if not 0 < price < float("inf") or q["tier"] not in ("A", "B"):
            raise ValueError("ineligible price")
    except (KeyError, ValueError, AttributeError, TypeError, OverflowError, ArithmeticError) as exc:
        return dict(row, hold=str(exc) if isinstance(exc, ValueError) else "invalid receipt")
    row.update(session=session, close=price, tier=q["tier"], origins=" | ".join(q["origins"]),
               source=" | ".join(r["locator"] for r in item["receipts"]),
               age_days=(day(session) - day(stock["end"])).days)
    quote = dict(item, cik=stock["cik"], session=session, close=price, permitted=True,
                 basis="raw USD", source=row["source"])
    comparison = compare(stock, quote, cutoff)
    for point in stock["benchmarks"]:
        n = round(point["rate"] * 100)
        # Use one exact benchmark for both representations, including prices at par.
        raw = Fraction(q["close"])
        gap = raw - Fraction(str(stock["eps"])) * 100 / n
        row[f"premium_{n}"] = float(gap)
        row[f"fraction_{n}"] = float(gap / raw)
    if "points" not in comparison:
        return dict(row, hold=comparison["reason"])
    row["book"] = stock["book_proxy"]
    for p in comparison["points"]:
        n = round(p["rate"] * 100)
        if "implied_residual_growth" in p:
            row[f"growth_{n}"] = p["implied_residual_growth"]
        else:
            row[f"hold_{n}"] = p["reason"]
    return row


def ranked(rows):
    """Lower fractions mean less of the price exceeds the flat earnings indication."""
    eligible = [r for r in rows if "fraction_10" in r]
    return [dict(row, rank=i) for i, row in enumerate(
        sorted(eligible, key=lambda r: (r["fraction_10"], r["symbol"])), 1
    )]


def run(folder, out, session, items, grants):
    manifest, stocks, records = frozen(folder)
    cutoff = day(manifest["cutoff"])
    when = day(session)
    if when > cutoff or last_session(when) != when:
        raise ValueError("unsupported comparison session")
    if out.resolve() == folder.parent.parent.resolve() or out.resolve().is_relative_to(folder.resolve()):
        raise ValueError("keep outputs separate from frozen runs")
    if not isinstance(items, list) or not isinstance(grants, dict):
        raise ValueError("expected receipt array and current grants object")
    index = {x["symbol"]: x for x in items}
    if len(index) != len(items) or index.keys() - {s["symbol"] for s in stocks}:
        raise ValueError("duplicate or unknown listing")
    special = [specialist_row(x, records[x["cik"]]["years"]) for x in stocks
               if x["reason"] == "specialist"]
    rows = [match(s, index.get(s["symbol"]), grants, session, cutoff) for s in stocks]
    research = ranked(rows)
    unique = {x["cik"]: x for x in rows}
    coverage = dict(
        listings=len(rows), companies=len(unique), session=session, receipts=len(items),
        priced=len(research), inverted=sum("growth_10" in r for r in research),
        tiers=dict(Counter(x["tier"] for x in research)),
        holds=dict(Counter(x["hold"] for x in unique.values() if "premium_10" not in x)),
        specialists=len(special), parent_returns=sum("parent_return" in x for x in special),
        reit_cash_flows=sum("cash_flow" in x for x in special),
        reit_ratios=sum("cash_flow_over_common_dividends" in x for x in special),
    )
    payload = dict(version="index-market-1", run=folder.name, cutoff=manifest["cutoff"],
                   standalone_sha256=manifest["standalone_sha256"],
                   evidence_sha256=digest(encoded(items)), grants_sha256=digest(encoded(grants)),
                   coverage=coverage, listings=rows, specialists=special, research=research)
    columns = ["symbol", "company", "cik", "industry", "confidence", "session", "tier",
               "close", "eps", "book", "flat_10", "premium_10", "fraction_10", "growth_10",
               "hold", "hold_10", "reason", "end", "accession", "age_days", "origins", "source"]
    columns += [f"{k}_{n}" for n in (8, 12) for k in ("flat", "premium", "fraction", "growth", "hold")]
    fields = ["symbol", "company", "cik", "industry", "method", "end", "parent_income",
              "opening_parent_equity", "parent_return", "parent_residual_8", "parent_residual_10",
              "parent_residual_12", "cash_flow", "dividends_paid", "cash_flow_over_common_dividends",
              "reason", "accession", "prior_accession"]
    files = {"report.json": encoded(payload), "coverage.json": encoded(coverage),
             "comparisons.csv": csv_bytes(columns, rows),
             "research.csv": csv_bytes(["rank", *columns], research),
             "specialists.csv": csv_bytes(fields, special)}
    key = digest(encoded({name: digest(data) for name, data in files.items()}))
    for name, data in files.items():
        path = out / "runs" / key / name
        if path.exists():
            if path.read_bytes() != data:
                raise ValueError("changed historical output")
        else:
            atomic(path, data)
    atomic(out / "latest", (key + "\n").encode())
    return dict(id=key, coverage=coverage)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("run", "out", "receipts", "grants"):
        parser.add_argument("--" + name, type=Path, required=name in ("run", "out"))
    parser.add_argument("--session", required=True)
    args = parser.parse_args()
    items = json.loads(args.receipts.read_bytes()) if args.receipts else []
    grants = json.loads(args.grants.read_bytes()) if args.grants else {}
    print(json.dumps(run(args.run, args.out, args.session, items, grants), indent=2))


if __name__ == "__main__":
    main()
