"""Report independent, dated outcomes from pinned private sources and watch views."""

import argparse
import json
from collections import Counter
from pathlib import Path

from .assessment import load, read, store
from .bundles import check
from .context_evidence import verify
from .history import digest
from .market_observations import join, resolve
from .report import h, table
from .review import atomic

STAGES = (
    "acquisition",
    "contexts",
    "selection",
    "claim",
    "reconciliation",
    "forward",
    "quote",
    "priced",
)


def pinned(path):
    rows = json.loads(path.read_bytes())
    check(digest(rows) == path.stem, "source manifest changed")
    return rows


def index(rows):
    result = {}
    for r in rows:
        key = r["symbol"], r["cutoff"]
        check(key not in result, "duplicate result")
        result[key] = r
    return result


def classify(entry, view, quote, inventory=None):
    steps = dict.fromkeys(STAGES, "unattempted")
    blockers = []
    status = entry["status"]
    steps["acquisition"] = (
        "passed"
        if status == "captured"
        else "withheld"
        if status.startswith("missing ")
        else "failed"
    )
    if status != "captured":
        blockers.append("Filing · " + status + ". Supply the dated accession package and receipts.")
    elif len(entry["chain"]) > 1:
        blockers.append("Amendment · verify affected contexts against the retained base.")
    steps["quote"] = "passed" if quote else "withheld"
    if not quote:
        blockers.append(
            "Close · supply matching session, two sources, security and split evidence."
        )
    why = view["reason"]
    if view["filing"]:
        check(view["filing"] in entry.get("accessions", []), "unmatched filing")
        steps["selection"] = "passed"
    elif why in ("provider", "conflict", "unavailable", "claim"):
        steps["selection"] = "failed" if why == "provider" else "withheld"
    if view["recovery"]:
        blockers.append(f"{why} · {view['recovery']}")
    if why == "claim":
        steps["claim"] = "withheld"

    if why in ("equity", "financing", "lease"):
        steps["reconciliation"] = "withheld"
    if why == "forecast":
        steps["forward"] = "withheld"
    # Watch acceptance establishes normalized inputs, not original inline extraction.
    if view["value"] is not None:
        steps.update(claim="passed", reconciliation="passed", forward="passed")
    evidence = None
    if inventory is not None:
        steps["contexts"], problem, evidence = inventory
        if view["filing"] and entry["chain"] and view["period"] != entry["chain"][0]["end"]:
            steps["contexts"], problem = "failed", "Check the selected filing period."
        if problem:
            blockers.append("Context · " + problem)
    elif steps["selection"] == "passed":
        blockers.append("Context · verify inline axes, units and annual statement scope.")
    if view["status"] == "priced":
        from decimal import Decimal

        check(
            quote
            and view["price_date"] == view["cutoff"]
            and Decimal(view["price"]) == Decimal(quote["close"]),
            "unmatched price",
        )
        steps["priced"] = "passed"
    else:
        steps["priced"] = "failed" if view["status"] == "failed" else "withheld"
    return dict(
        symbol=entry["symbol"],
        cutoff=entry["cutoff"],
        filing=view["filing"],
        view=view["id"],
        stages=steps,
        blockers=blockers,
        **({"inventory": evidence} if evidence else {}),
    )


def summarize(rows):
    keys = index(rows)
    symbols = {s for s, d in keys}
    dates = {d for s, d in keys}
    check(len(dates) == 2 and len(keys) == 2 * len(symbols), "need paired dates")
    totals = {}
    for stage in STAGES:
        counts = Counter(r["stages"][stage] for r in rows)
        pairs = sum(all(keys[s, d]["stages"][stage] == "passed" for d in dates) for s in symbols)
        totals[stage] = dict(dated=counts["passed"], pairs=pairs, counts=dict(counts))
    return dict(rows=rows, dates=len(rows), pairs=len(symbols), totals=totals)


def combine(filings, market, reports, inventory=None):
    sources = index(pinned(filings))
    quotes = pinned(market)
    markets = index(quotes)
    views = []
    for path in reports:
        data = json.loads(path.read_bytes())
        for row in data["rows"]:
            v = row["view"]
            check(
                not v["synthetic"] and v == read(path.parent, v["id"]), "expected pinned real view"
            )
            request = load(path.parent, "requests", v["request_id"])
            entry = sources[v["symbol"], v["cutoff"]]
            check(not request["issuer"] or request["issuer"] == entry["cik"], "issuer mismatch")
            views.append(v)
    by_key = index(views)
    check(sources.keys() == markets.keys() == by_key.keys(), "incomplete coverage")
    rows = []
    for key, entry in sorted(sources.items()):
        record = markets[key]
        check(record["cik"] == entry["cik"], "market issuer mismatch")
        evidence = load(market.parent.parent, "market_sources", record["source"])
        q = join(quotes, key[0], entry["cik"], "common", key[1], "raw")
        if record["quote"]:
            check(q and q == resolve(evidence), "market evidence changed")
        proof = verify(filings.parent, inventory, entry) if inventory is not None else None
        rows.append(classify(entry, by_key[key], q, proof))
    return summarize(rows)


def render(result):
    summary = [
        [k, f"{v['dated']}/{result['dates']}", f"{v['pairs']}/{result['pairs']}"]
        for k, v in result["totals"].items()
    ]
    cards = []
    for row in result["rows"]:
        proof = row.get("inventory")
        links = ""
        if proof:
            links = (
                "<p>Extraction · "
                + h(proof["reader"])
                + " · source "
                + h(proof["source"])
                + "</p>"
                + "".join(
                    "<p>"
                    + h(item["accession"])
                    + " · "
                    + h(item["end"])
                    + " · inventory "
                    + h(item["inventory"])
                    + "</p>"
                    for item in proof["reports"]
                )
            )
        title = f"{row['symbol']} · {row['cutoff']}"
        cards.append(
            "<details><summary>"
            + h(title)
            + "</summary><p>"
            + h(row["filing"] or "No accession selected")
            + "</p>"
            + links
            + table(["Stage", "Result"], list(row["stages"].items()))
            + "".join("<p>" + h(x) + "</p>" for x in row["blockers"])
            + "</details>"
        )
    return (
        """<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
    <title>Annual evidence coverage</title><style>body{overflow-wrap:anywhere;max-width:50rem;margin:auto;padding:1rem;color:#123d34;font:1rem/1.5 system-ui}
    table{width:100%;text-align:left}td,th{padding:.3rem;border-bottom:1px solid #cedbd3}summary{padding:.7rem;cursor:pointer;background:#eef4ed;margin:.4rem 0}summary:focus-visible{outline:3px solid #1462bd}</style>
    <main><h1>Annual evidence coverage</h1><p>Each row counts independently. A verified close alone cannot establish a common valuation. Unattempted means no recorded check.</p>"""
        + table(["Stage", "Dates", "Pairs"], summary)
        + "<h2>Evidence and recovery</h2>"
        + "".join(cards)
        + "</main></html>"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("filings", type=Path)
    parser.add_argument("market", type=Path)
    parser.add_argument("reports", type=Path, nargs=2)
    parser.add_argument("--inventory", type=Path, help="Private offline context evidence directory")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    result = combine(args.filings, args.market, args.reports, args.inventory)
    uid = store(args.out, "coverage", result)
    dest = args.out / "coverage" / (uid + ".html")
    atomic(dest, render(result))
    print(dest)
    for stage, total in result["totals"].items():
        print(stage, total)


if __name__ == "__main__":
    main()
