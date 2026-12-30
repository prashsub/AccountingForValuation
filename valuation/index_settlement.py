"""Separate private historical earnings comparisons from public SEC settlement exports."""

import argparse
import json
import re
from collections import Counter, defaultdict
from datetime import date, timedelta
from fractions import Fraction
from pathlib import Path
from zipfile import ZipFile

from .bulk_close import rights
from .index_market import frozen, ranked
from .index_screen import csv_bytes, digest
from .index_sources import atomic, day, encoded, sha
from .observations import instant
from .sessions import last_session

HEADER = "SETTLEMENT DATE|CUSIP|SYMBOL|QUANTITY (FAILS)|DESCRIPTION|PRICE"
ORIGIN = "SEC fails-to-deliver"
URL = "https://www.sec.gov/files/data/fails-deliver-data/"
VERSION = "settlement-gap-1"


def archive(path):
    """Validate one SEC half-month as a whole. Never fill a missing day or marker."""
    match = re.fullmatch(r"cnsfails(\d{6})([ab])\.zip", path.name)
    if not match:
        raise ValueError("unknown settlement archive")
    with ZipFile(path) as z:
        if z.namelist() != [path.stem + ".txt"] or z.infolist()[0].file_size > 64 * 1024**2:
            raise ValueError("unexpected archive member")
        lines = z.read(z.infolist()[0]).decode("latin1").splitlines()
    if len(lines) < 4 or lines[0] != HEADER:
        raise ValueError("missing settlement header or rows")
    total, results = 0, []
    seen = set()
    for line, raw in enumerate(lines[1:-2], 2):
        stamp, cusip, symbol, qty, description, price = raw.split("|")
        if not re.fullmatch(r"[0-9]{8}", stamp) or not stamp.startswith(match[1]):
            raise ValueError("archive month mismatch")
        settled = date.fromisoformat(stamp)
        if (settled.day <= 15) != (match[2] == "a") or last_session(settled) != settled:
            raise ValueError("unexpected settlement date")
        if (stamp, cusip) in seen or len(cusip) != 9 or not qty.isdigit() or int(qty) <= 0:
            raise ValueError("bad clearing identity or count")
        seen.add((stamp, cusip))
        total += int(qty)
        if price != "." and (not re.fullmatch(r"[0-9]+\.[0-9]{2}", price)
                             or Fraction(price) <= 0):
            raise ValueError("unusable settlement price")
        session = last_session(settled - timedelta(days=1))
        results.append(dict(symbol=symbol, cusip=cusip, description=description.strip(),
                            settlement=settled.isoformat(), session=session.isoformat(),
                            close=None if price in (".", "0.01") else price, file=path.name, line=line))
    if lines[-2:] != [f"Trailer record count {len(results)}",
                      f"Trailer total quantity of shares {total}"]:
        raise ValueError("archive totals mismatch")
    return results


def candidates(rows, symbols):
    grouped, owners = defaultdict(list), defaultdict(set)
    keys = set()
    for row in rows:
        symbol = row["symbol"]
        owners[row["cusip"]].add(symbol)
        if symbol not in symbols:
            continue
        key = symbol, row["session"]
        if key in keys:
            raise ValueError("duplicate symbol and close date")
        keys.add(key)
        grouped[symbol].append(row)
    return {s: sorted(obs, key=lambda x: x["session"]) for s, obs in grouped.items()
            if len({(x["cusip"], x["description"]) for x in obs}) == 1
            and len(owners[obs[0]["cusip"]]) == 1
            and re.fullmatch("[A-Z0-9]{9}", obs[0]["cusip"]) and obs[0]["description"]}


def basis_hold(stock, values, points, session):
    """A magnitude alarm only. Never divide historical EPS by inferred share changes."""
    base = values.get("closing_shares", values.get("basic_shares"))
    if not base or base < 0 or int(base) != base:
        return "annual share count unavailable"
    observed = [n for end, filed, n in points if stock["end"] < end <= filed <= session]
    if not observed:
        return "no subsequent share evidence"
    if any(not .75 < n / base < 1.25 for n in observed):
        return "possible share-basis change"
    return None


def share_points(doc):
    points = []
    for ns, tag in (("dei", "EntityCommonStockSharesOutstanding"),
                    ("us-gaap", "CommonStockSharesOutstanding"),
                    ("us-gaap", "WeightedAverageNumberOfSharesOutstandingBasic")):
        concept = doc["facts"].get(ns, {}).get(tag, {})
        for p in concept.get("units", {}).get("shares", []):
            if p["form"] in ("10-Q", "10-K", "10-Q/A", "10-K/A"):
                points.append([p["end"], p["filed"], p["val"]])
    return points


def intake(folder, paths):
    manifest, stocks, records = frozen(folder)
    if not paths or len({p.name for p in paths}) != len(paths):
        raise ValueError("supply unique settlement files")
    hashes = {p.name: sha(p) for p in paths}
    rows = [r for p in paths for r in archive(p)]
    if max(x["settlement"] for x in rows) > manifest["cutoff"]:
        raise ValueError("future settlement data")
    matched = candidates(rows, {x["symbol"] for x in stocks})
    return manifest, stocks, records, hashes, matched


def prepare(folder, paths, facts, output):
    if output.exists():
        raise ValueError("preserve prior review files")
    manifest, stocks, records, hashes, matched = intake(folder, paths)
    if sha(facts) != manifest["companyfacts_sha256"]:
        raise ValueError("use original Company Facts ZIP")
    entries = {}
    with ZipFile(facts) as z:
        for x in stocks:
            s = x["symbol"]
            if s not in matched or not x["benchmarks"]:
                continue
            doc = json.loads(z.read("CIK" + x["cik"] + ".json"))
            if str(doc["cik"]).zfill(10) != x["cik"]:
                raise ValueError("issuer mismatch")
            points = [p for p in share_points(doc) if x["end"] < p[0] <= p[1] <= manifest["cutoff"]]
            row = matched[s][0]
            entries[s] = dict(cik=x["cik"], company=x["company"], accession=x["accession"],
                              description=row["description"], cusip=row["cusip"],
                              issuer=records[x["cik"]]["name"], points=points,
                              decision="pending", reason="")
    data = dict(version=VERSION, run=folder.name, files=hashes, entries=entries)
    atomic(output, encoded(data))
    return len(entries)

def approve(review, grant, key, hashes, cutoff):
    if not grant:
        return False
    pinned = review["rights"]
    rights(pinned)
    if (review["version"] != VERSION or review["run"] != key or review["files"] != hashes
            or review["origin"] != ORIGIN or grant["origin"] != ORIGIN
            or pinned["automation"] is not False or pinned["reputable"] is not True
            or encoded(grant["rights"]) != encoded(pinned)
            or grant["review_sha256"] != digest(encoded(review))
            or instant(review["reviewed"]) < instant(review["observed"])
            or instant(review["reviewed"])[:10] > cutoff):
        raise ValueError("review, current approval or source changed")
    return True


def compare_row(stock, values, point, review):
    out = {k: stock.get(k) for k in ("symbol", "company", "cik", "industry", "confidence",
                                     "accession", "eps", "filed", "end")}
    if not stock["benchmarks"] or stock["classes"] != 1:
        return dict(out, hold=stock.get("reason") or "no benchmark")
    if not point or not point["close"]:
        return dict(out, hold="no eligible close")
    session = point["session"]
    if stock["filed"] >= session:
        return dict(out, hold="annual filing not available before close")
    if (review.get("decision") != "match" or point["symbol"] != stock["symbol"]
            or any(stock[k] != review.get(k) for k in ("company", "cik", "accession"))
            or any(point[k] != review.get(k) for k in ("description", "cusip"))
            or (review.get("block_from") and day(session) >= day(review["block_from"]))):
        return dict(out, hold=review.get("reason") or "identity or event unresolved")
    hold = basis_hold(stock, values, review["points"], session)
    if hold:
        return dict(out, hold=hold)
    out.update({k: point[k] for k in ("session", "settlement", "file", "line", "close")})
    out["basis"] = "indicative SEC single source"
    price = Fraction(point["close"])
    for rate in (8, 10, 12):
        flat = Fraction(str(stock["eps"])) * 100 / rate
        out[f"flat_{rate}"] = float(flat)
        out[f"premium_{rate}"] = float(price - flat)
        out[f"fraction_{rate}"] = float((price - flat) / price)
    return out


def run(folder, paths, review, grant, session, out):
    if out.resolve().is_relative_to(folder.parent.parent.resolve()):
        raise ValueError("keep settlement output separate")
    manifest, stocks, records, hashes, matched = intake(folder, paths)
    cutoff = manifest["cutoff"]
    allowed = approve(review, grant, folder.name, hashes, cutoff)
    when = day(session)
    if (last_session(when) != when or session > cutoff or
            any(p.name[8:14] != when.strftime("%Y%m") for p in paths)):
        raise ValueError("use a session in the settlement month")
    dates = sorted({p["session"] for group in matched.values() for p in group
                    if p["session"][:7] == session[:7]})
    if session not in dates:
        raise ValueError("session missing from exports")
    if allowed and instant(review["observed"])[:10] < max(
            p["settlement"] for group in matched.values() for p in group):
        raise ValueError("receipt predates settlement")
    groups = {s: {p["session"]: p for p in group} for s, group in matched.items()}
    rows, history, daily = [], [], {}
    for stamp in dates:
        priced, available = set(), set()
        for stock in stocks:
            s, cik = stock["symbol"], stock["cik"]
            years = records[cik]["years"]
            point = groups.get(s, {}).get(stamp)
            entry = review["entries"].get(s, {}) if allowed else {}
            row = compare_row(stock, years[0]["values"] if years else {},
                              point if allowed else None, entry)
            if not allowed:
                row["hold"] = "no current grant"
            if (allowed and point and point["close"] and stock["benchmarks"]
                    and stock["filed"] < stamp):
                available.add(cik)
            if "close" in row:
                if cik in priced:
                    raise ValueError("ambiguous issuer")
                priced.add(cik)
                history.append(row)
            if stamp == session:
                rows.append(row)
        daily[stamp] = dict(candidates=len(available), comparisons=len(priced))
    research = ranked(rows)
    unique = {r["cik"]: r for r in rows}
    coverage = dict(session=session, companies=len(unique), listings=len(rows),
                    priced=len(research), daily=daily, observations=len(history),
                    window_companies=len({r["cik"] for r in history}),
                    holds=dict(Counter(r["hold"] for r in unique.values() if "hold" in r)))
    meta = dict(version=VERSION, run=folder.name, cutoff=cutoff, origin=ORIGIN, mode="export",
                files=hashes, sources=[URL + f for f in sorted(hashes)],
                review_sha256=digest(encoded(review)), grant_sha256=digest(encoded(grant)),
                authorized=allowed, coverage=coverage)
    columns = ["symbol", "company", "session", "basis", "close", "eps"]
    columns += [f"{k}_{n}" for n in (10, 8, 12) for k in ("flat", "premium", "fraction")]
    columns += ["hold", "industry", "confidence", "end", "filed", "accession", "cik",
                "settlement", "file", "line"]
    files = {"manifest.json": encoded(meta), "coverage.json": encoded(coverage),
             "comparisons.csv": csv_bytes(columns, rows),
             "shortlist.csv": csv_bytes(["rank", *columns], research),
             "history.csv": csv_bytes(columns, history)}
    key = digest(encoded({name: digest(data) for name, data in files.items()}))
    for name, data in files.items():
        target = out / "runs" / key / name
        if target.exists():
            if target.read_bytes() != data:
                raise ValueError("changed historical output")
        else:
            atomic(target, data)
    atomic(out / "latest", (key + "\n").encode())
    return dict(id=key, coverage=coverage)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("run", "out", "review", "grant", "facts"):
        parser.add_argument("--" + name, type=Path, required=name in ("run", "out"))
    parser.add_argument("--archives", type=Path, nargs="+", required=True)
    parser.add_argument("--session")
    args = parser.parse_args()
    if args.facts:
        if args.review or args.session or args.grant:
            parser.error("prepare a pending review separately")
        print(prepare(args.run, args.archives, args.facts, args.out))
    else:
        if not args.review or not args.session:
            parser.error("supply review and session")
        review = json.loads(args.review.read_bytes())
        grant = json.loads(args.grant.read_bytes()) if args.grant else {}
        print(json.dumps(run(args.run, args.archives, review, grant, args.session, args.out)))


if __name__ == "__main__":
    main()
