"""Private residual earnings stress tests using a separately authorized settlement replay."""

import argparse
import csv
import json
from collections import Counter
from itertools import product
from math import isfinite
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from . import index_settlement as settlement
from .index_model import screen
from .index_screen import csv_bytes, digest
from .index_sources import atomic, day, encoded, sha
from .model import implied, project

VERSION = "indicative-residual-1"


def cover(doc, stock, average):
    """Return the cover date and count as reported, never as a year-end fact."""
    if str(doc["cik"]).zfill(10) != stock["cik"]:
        raise ValueError("wrong Company Facts issuer")
    tag = doc["facts"].get("dei", {}).get("EntityCommonStockSharesOutstanding", {})
    points = {(p["end"], p["val"]) for p in tag.get("units", {}).get("shares", [])
              if p["form"] == "10-K" and p["accn"] == stock["accession"]
              and p["filed"] == stock["filed"]}
    if len(points) != 1 or not average or average <= 0:
        return None
    stamp, count = points.pop()
    if (type(count) in (int, float) and isfinite(count) and count > 0 and int(count) == count
            and stock["end"] <= stamp <= stock["filed"]
            and (day(stamp) - day(stock["end"])).days <= 90
            and .95 <= count / average <= 1.05):
        return stamp, int(count)


def covers(facts, manifest, stocks, records):
    if sha(facts) != manifest["companyfacts_sha256"]:
        raise ValueError("use original Company Facts")
    result = {}
    with ZipFile(facts) as z:
        for stock in stocks:
            if stock["reason"] != "closing shares unresolved":
                continue
            cik = stock["cik"]
            year = records[cik]["years"][0]
            if year["missing"].get("closing_shares") != "absent":
                continue
            doc = json.loads(z.read("CIK" + cik + ".json"))
            point = cover(doc, stock, year["values"].get("basic_shares"))
            if point:
                result[cik] = point
    return result


def basis(x, year, point):
    """Keep annual book, later share proxy, and parent-only ceilings distinct."""
    if not x["benchmarks"]:
        return {"hold": x["reason"] or "no earnings screen"}
    if "book_proxy" in x:
        return dict(method="annual", book=x["book_proxy"], shares=x["shares"],
                    share_date=x["end"], proof=x["preferred_source"])
    v = year["values"]
    equity = v.get("parent_equity")
    if not equity or equity <= 0:
        return {"hold": "nonpositive or uncertain parent equity"}
    keys = ("preferred", "preferred_shares", "preferred_issued_shares", "preferred_dividends")
    if year["senior_evidence"] or any(
        v[k] != 0 if k in v else year["missing"].get(k) != "absent" for k in keys
    ):
        return {"hold": "senior claims need review"}
    proof = next((k for k in keys[:-1] if v.get(k) == 0), None)
    if x["reason"] == "closing shares unresolved":
        if not point:
            return {"hold": "closing shares unresolved"}
        stamp, shares = point
        method = "cover" if proof else "cover bound"
    elif x["reason"] == "no affirmative preferred-equity evidence":
        stamp, shares = x["end"], v["closing_shares"]
        if (year["missing"].get("basic_shares") not in (None, "absent")
                or ("basic_shares" in v and not .5 < v["basic_shares"] / shares < 2)):
            return {"hold": "conflicting share basis"}
        method = "parent bound"
    else:
        return {"hold": x["reason"] or "no common book"}
    data = dict(method=method, share_date=stamp, shares=shares, proof=proof)
    data["book" if proof else "parent_per_share"] = equity / shares
    return data


def solve(book, eps, price, n, method):
    """Check the full stress box for sign changes before evaluating its corners."""
    rate = n / 100
    bounded = method in ("parent bound", "cover bound")
    width = .05 if method.startswith("cover") else .01
    lo = 0 if bounded else book * (1 - width)
    hi = book * (1 + width)
    if not all(isfinite(x) and x > 0 for x in (book, eps, price)) or min(eps, price) <= .005:
        return {"hold": "invalid or unresolved inputs"}
    if lo - .005 <= price <= hi + .005:
        return {"hold": "price overlaps book range"}
    if rate * lo - .005 <= eps <= rate * hi + .005:
        return {"hold": "residual sign uncertain"}

    def inverse(b, e, p):
        if b == 0:
            # Limit as positive common book approaches zero. Never a reported book.
            g = rate - e / p
            if not -.5 <= g <= .2 or rate - g <= 1e-6:
                raise ValueError("limit outside solver policy")
        else:
            g = implied(project(b, [(e, e)], rate), p)
        if abs(b + (e - rate * b) / (rate - g) - p) > .01:
            raise ValueError("failed repricing")
        return g

    try:
        corners = [inverse(*xyz) for xyz in product(
            (lo, hi), (eps - .005, eps + .005), (price - .005, price + .005))]
        result = dict(low=min(corners), high=max(corners))
        if not bounded:
            result.update(growth=inverse(book, eps, price), residual=eps - rate * book)
        return result
    except ValueError as exc:
        return {"hold": str(exc)}


def assess(x, source, info):
    data = {k: source[k] for k in ("symbol", "company", "cik", "session", "end", "filed",
                                    "accession", "industry", "close", "file", "line", "settlement")}
    data.update(eps=x.get("eps"), annual_issue=x["reason"], price_hold=source["hold"])
    if "hold" in info:
        return dict(data, hold_10=info["hold"])
    data.update(info)
    if not source["close"]:
        return dict(data, hold_10=source["hold"])
    for n in (8, 10, 12):
        solution = solve(info.get("book", info.get("parent_per_share")), x["eps"],
                         float(source["close"]), n, info["method"])
        data.update({f"{k}_{n}": v for k, v in solution.items()})
    return data


def prior_candidate(stock, years, session):
    """Triage only. Keep the existing flags, never transfer a quote to this filing."""
    prior = [y for y in years if y["filed"] < session]
    if not prior or (day(session) - day(prior[0]["end"])).days > 550:
        return "missing or stale"
    item = {k: stock[k] for k in ("symbol", "company", "cik", "classes", "sector", "industry")}
    earlier = screen(item, prior)
    return earlier["reason"] or "book candidate"


def action(row):
    """One next step per issuer. A valid sensitivity need not be a common-book result."""
    method = row.get("method")
    reason = row.get("hold_10")
    if reason == "specialist":
        return "review REIT cash flows" if "REIT" in row["industry"].upper() else "separate financial claims"
    if reason in ("nonpositive or uncertain parent equity", "nonpositive EPS"):
        return "assess losses or capital deficit separately"
    if reason == "closing shares unresolved":
        return "source fiscal closing shares"
    if reason == "senior claims need review":
        return "identify senior claims"
    if not method:
        return "review filing or share class"
    if row["price_hold"]:
        if row["price_hold"] == "annual filing not available before close":
            return "select earlier available annual"
        if row["price_hold"] == "no eligible close":
            return "source same-session close"
        return "resolve price, event or filing exclusion"
    if method.endswith("bound"):
        return "verify preferred claims and common equity"
    if method == "cover":
        return "confirm fiscal closing shares"
    if reason:
        return "inspect inverse failure"
    return "verify distributions and corporate actions"


def count(rows, n):
    return dict(Counter(row["method"] for row in rows if f"low_{n}" in row))


def export(out, meta, rows, history):
    unique = {r["cik"]: r for r in rows}
    if len(unique) != 500 or len(history) != len({(r["cik"], r["session"]) for r in history}):
        raise ValueError("issuer coverage mismatch")
    for row in rows:
        row["next_step"] = action(row)
    points = [r for r in rows if "growth_10" in r]
    bounds = [r for r in rows if "low_10" in r and "growth_10" not in r]
    if len(points + bounds) != len({r["cik"] for r in points + bounds}):
        raise ValueError("duplicate ranked issuer")
    summary = dict(session=meta["session"], companies=len(unique), listings=len(rows),
                   priced=sum(bool(r["close"]) for r in rows),
                   inputs=dict(Counter(r["method"] for r in rows if r["close"] and "method" in r)),
                   by_rate={str(n): count(rows, n) for n in (8, 10, 12)},
                   window_by_rate={str(n): count(list({r["cik"]: r for r in history
                                                      if f"low_{n}" in r}.values()), n)
                                   for n in (8, 10, 12)},
                   prior=dict(Counter(r["prior_candidate"] for r in rows if "prior_candidate" in r)),
                   history=len(history), actions=dict(Counter(r["next_step"] for r in unique.values())),
                   holds=dict(Counter(r["hold_10"] for r in unique.values() if "hold_10" in r)))
    fields = ["symbol", "company", "session", "method", "close", "eps", "book", "parent_per_share"]
    fields += [f"{k}_{n}" for n in (10, 8, 12) for k in ("growth", "low", "high", "residual", "hold")]
    fields += ["next_step", "prior_candidate", "price_hold", "annual_issue", "industry", "share_date", "shares",
               "proof", "end", "filed", "accession", "cik", "file", "line", "settlement"]
    files = {"coverage.json": encoded(summary), "manifest.json": encoded(meta),
             "companies.csv": csv_bytes(fields, rows), "history.csv": csv_bytes(fields, history),
             "growth.csv": csv_bytes(fields, sorted(points, key=lambda r: (
                 r["method"], r["growth_10"], r["symbol"]))),
             "bounds.csv": csv_bytes(fields, bounds)}
    key = digest(encoded({k: digest(v) for k, v in files.items()}))
    if out.exists() and any(out.iterdir()) and not (out / VERSION).is_file():
        raise ValueError("choose a dedicated growth directory")
    atomic(out / VERSION, b"private\n")
    for name, data in files.items():
        dest = out / "runs" / key / name
        if dest.exists():
            if dest.read_bytes() != data:
                raise ValueError("modified historical output")
        else:
            atomic(dest, data)
    atomic(out / "latest", (key + "\n").encode())
    return dict(id=key, coverage=summary)


def run(folder, facts, paths, session, review, grant, consent, out):
    if out.resolve().is_relative_to(folder.parent.parent.resolve()):
        raise ValueError("keep annual and growth folders separate")
    manifest, stocks, records = settlement.frozen(folder)
    allowed = bool(grant and consent)
    if allowed and consent != dict(scope=VERSION, grant_sha256=digest(encoded(grant)),
                                   month=session[:7], origin=settlement.ORIGIN):
        raise ValueError("unexpected growth permission")
    with TemporaryDirectory() as tmp:
        result = settlement.run(folder, paths, review, grant if allowed else {}, session, Path(tmp))
        base = Path(tmp) / "runs" / result["id"]

        def read(name):
            with (base / name).open(encoding="utf-8-sig", newline="") as f:
                return list(csv.DictReader(f))

        selected, history = read("comparisons.csv"), read("history.csv")
    extra = covers(facts, manifest, stocks, records)
    by_symbol = {x["symbol"]: x for x in stocks}
    bases = {}
    for x in stocks:
        years = records[x["cik"]]["years"]
        bases[x["symbol"]] = basis(x, years[0] if years else {}, extra.get(x["cik"]))

    def evaluate(source):
        x = by_symbol[source["symbol"]]
        if (source["cik"] != x["cik"] or (source["close"] and (
                source["accession"] != x["accession"] or source["filed"] >= source["session"]))):
            raise ValueError("changed settlement identity")
        row = assess(x, source, bases[x["symbol"]])
        if row["price_hold"] == "annual filing not available before close":
            row["prior_candidate"] = prior_candidate(x, records[x["cik"]]["years"], session)
        return row

    meta = dict(version=VERSION, annual=folder.name, settlement=result["id"], session=session,
                consent_sha256=digest(encoded(consent)), authorized=allowed,
                facts=manifest["companyfacts_sha256"], roster=manifest["roster_as_of"],
                warning="Indicative stresses only. Incomplete event and claim evidence.")
    return export(out, meta, list(map(evaluate, selected)), list(map(evaluate, history)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("run", "facts", "review", "grant", "consent", "out"):
        parser.add_argument("--" + key, type=Path, required=key not in ("grant", "consent"))
    parser.add_argument("--session", required=True)
    parser.add_argument("--archives", type=Path, nargs="+", required=True)
    a = parser.parse_args()

    def load(path):
        return json.loads(path.read_bytes()) if path else {}

    result = run(a.run, a.facts, a.archives, a.session, load(a.review),
                 load(a.grant), load(a.consent), a.out)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
