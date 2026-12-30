"""Run with python -m valuation.index_screen. Local archive processing is the default."""

import argparse
import csv
import hashlib
import io
import json
import os
from contextlib import ExitStack
from pathlib import Path
from zipfile import BadZipFile, ZipFile

from .index_annual import FIELDS, annual, metrics
from .index_model import POLICY, compare, score, screen
from .index_sources import atomic, day, download, encoded, load_member, members, roster, sha

CACHE = "index-facts-4"


def digest(data):
    return hashlib.sha256(data).hexdigest()


def cached(folder, identity, builder):
    key = digest(encoded(identity))
    path = folder / "cache" / (key + ".json")
    if path.exists():
        saved = json.loads(path.read_bytes())
        if saved["inputs"] != identity or saved["digest"] != digest(encoded(saved["data"])):
            raise ValueError("corrupt index cache")
        return saved["data"], True
    data = builder()
    atomic(path, encoded(dict(inputs=identity, data=data, digest=digest(encoded(data)))))
    return data, False


def collect(facts_path, submissions_path, ciks, cutoff, out):
    records = {}
    hits = 0
    with ExitStack() as stack:
        archive = stack.enter_context(ZipFile(facts_path))
        index = members(archive, ciks)
        if submissions_path:
            meta = stack.enter_context(ZipFile(submissions_path))
            lookup = members(meta, ciks)
        for cik in sorted(ciks):
            try:
                facts, fhash = load_member(archive, index, cik)
                if facts is None:
                    records[cik] = dict(years=[], error="no company facts")
                    continue
                sub, shash = load_member(meta, lookup, cik) if submissions_path else (None, None)
                inputs = dict(cik=cik, facts=fhash, submissions=shash,
                              cutoff=cutoff.isoformat(), version=CACHE)
                years, hit = cached(out, inputs, lambda: metrics(annual(facts, cutoff, sub)))
                hits += int(hit)
                records[cik] = dict(years=years, sources=inputs, name=facts.get("entityName"))
            except (KeyError, ValueError, TypeError, BadZipFile, OverflowError) as exc:
                records[cik] = dict(years=[], error=f"invalid issuer record: {type(exc).__name__}")
    return records, hits


def csv_bytes(columns, rows):
    out = io.StringIO(newline="")
    writer = csv.DictWriter(out, fieldnames=columns, extrasaction="ignore")
    writer.writeheader()
    for row in rows:
        writer.writerow({
            k: "'" + v if isinstance(v, str) and v.startswith(("=", "+", "-", "@")) else v
            for k, v in row.items() if k in columns
        })
    return out.getvalue().encode("utf-8-sig")


def flatten(result):
    row = {k: v for k, v in result.items() if k not in ("market", "benchmarks")}
    for point in result["benchmarks"]:
        suffix = str(round(point["rate"] * 100))
        for field in ("capitalization", "anchor", "residual"):
            row[field + "_" + suffix] = point.get(field)
    market = result.get("market", {})
    row["price_reason"] = market.get("reason")
    row["close"] = market.get("raw_close")
    row["session"] = market.get("session")
    for point in market.get("points", []):
        if point["rate"] == 0.10:
            row.update(premium_10=point["premium"], premium_fraction_10=point["fraction"],
                       growth_10=point.get("implied_residual_growth"), price_reason=point.get("reason"))
    return row


def export(out, manifest, records, results, report):
    # Last pointer only changes after all files for this immutable run have been written.
    run = digest(encoded(dict(manifest=manifest, results=results, records=records)))
    root = out / "runs" / run
    columns = ["symbol", "cik", "company", "sector", "industry", "filed", "end", "accession",
               "confidence", "reason", "eps", "book_proxy", "shares", "preferred_source"]
    columns += [f"{k}_{r}" for k in ("capitalization", "residual", "anchor") for r in (8, 10, 12)]
    columns += ["close", "session", "premium_10", "premium_fraction_10", "growth_10", "price_reason"]
    fields = ["cik", "start", "end", "filed", "accession", *FIELDS, "flags",
              "common_payout", "net_margin", "operating_margin", "liabilities_to_assets", "return_on_opening_parent_equity",
              "revenue_growth", "net_income_growth", "parent_equity_growth"]
    history = (
        dict(cik=cik, start=y["start"], end=y["end"], filed=y["filed"], accession=y["accession"],
             flags=", ".join(y["flags"]), **y["values"], **y["metrics"])
        for cik, record in records.items() for y in record["years"]
    )
    files = {
        "manifest.json": encoded(manifest), "coverage.json": encoded(report),
        "annual.json": encoded(records), "screen.json": encoded(results),
        "screen.csv": csv_bytes(columns, map(flatten, results)),
        "annual.csv": csv_bytes(fields, history),
    }
    for name, data in files.items():
        path = root / name
        if path.exists():
            if sha(path) != digest(data):
                raise ValueError("changed prior output")
        else:
            atomic(path, data)
    atomic(out / "latest", (run + "\n").encode())
    return root


def run(roster_path, facts_path, cutoff, out, *, roster_date, submissions=None, prices=None):
    if roster_date > cutoff:
        raise ValueError("future membership")
    raw = roster_path.read_bytes()
    universe = roster(raw)
    ciks = {x["cik"] for x in universe}
    manifest = dict(policy=POLICY, cutoff=cutoff.isoformat(), roster_as_of=roster_date.isoformat(),
                    roster_sha256=digest(raw), companyfacts_sha256=sha(facts_path),
                    submissions_sha256=sha(submissions) if submissions else None,
                    assumption="Annual basic EPS repeats. No split adjustment or investment advice.")
    records, hits = collect(facts_path, submissions, ciks, cutoff, out)
    results = []
    for item in universe:
        record = records[item["cik"]]
        row = screen(item, record["years"])
        if record.get("error"):
            row["reason"] = record["error"]
        results.append(row)
    manifest["standalone_sha256"] = digest(encoded(results))
    quotes = {}
    if prices:
        raw = prices.read_bytes()
        manifest["quotes_sha256"] = digest(raw)
        for q in json.loads(raw):
            if q["symbol"] in quotes:
                raise ValueError("duplicate quote")
            quotes[q["symbol"]] = q
    for row in results:
        row["market"] = compare(row, quotes.get(row["symbol"]), cutoff)
    report = score(results, records)
    root = export(out, manifest, records, results, report)
    return dict(report=report, folder=str(root), cache_hits=hits)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    fetch = commands.add_parser("fetch")
    fetch.add_argument("directory", type=Path)
    fetch.add_argument("--submissions", action="store_true")
    batch = commands.add_parser("run")
    for name in ("roster", "facts", "out", "submissions", "prices"):
        batch.add_argument("--" + name, type=Path, required=name in ("roster", "facts", "out"))
    batch.add_argument("--cutoff", type=day, required=True)
    batch.add_argument("--roster-date", type=day, required=True)
    args = parser.parse_args()
    if args.action == "fetch":
        download(args.directory, os.getenv("AFV_SEC_AGENT", ""), histories=args.submissions)
    else:
        result = run(args.roster, args.facts, args.cutoff, args.out, roster_date=args.roster_date,
                     submissions=args.submissions, prices=args.prices)
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
