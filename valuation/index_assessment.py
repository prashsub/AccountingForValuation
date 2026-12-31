"""Offline issuer assessments over an exclusive statement cutoff and optional pinned comparison."""

import argparse
import csv
import json
import math
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

from . import index_history as history
from . import index_model as model
from . import index_refresh as refresh
from .index_claims import require
from .index_market import frozen
from .index_screen import collect, csv_bytes, digest
from .index_sources import atomic, day, encoded, sha
from .model import project

VERSION = "unified-penman-1"
RATES = (8, 10, 12)
PINS = ("review", "grant", "consent", "approval", "sector-review", "sector-grant",
        "claims-review", "claims-grant", "eps-review", "eps-grant", "events-review",
        "events-grant", "expansion-review", "expansion-grant", "history-review", "history-grant")
IDENTITY = ("cik", "company", "symbol", "industry", "sector", "classes")
LEVELS = {"A": "indicative point", "B": "conditional interval", "C": "benchmark only",
          "D": "financial diagnostics only", "E": "paused or unavailable"}


def number(value):
    if value is None or value == "":
        return None
    n = float(value)
    require(math.isfinite(n), "invalid financial input")
    return n


def scenarios(eps, book, price, evidence):
    """A refusal to solve for growth does not invalidate a supported flat benchmark."""
    result = {}
    for n in RATES:
        rate = n / 100
        cap = eps / rate if eps is not None else None
        anchor = residual = premium = fraction = None
        if book is not None:
            require(book > 0 and eps is not None, "invalid book")
            projection = project(book, [(eps, eps)], rate)
            residual, anchor = projection.years[0].residual, projection.value
            require(math.isclose(anchor, cap, rel_tol=1e-10, abs_tol=1e-8), "anchor mismatch")
        if price is not None and cap is not None:
            require(price > 0, "invalid price")
            premium = price - cap
            fraction = premium / price
        growth, low, high, original = (number(evidence.get(f"{k}_{n}"))
                                        for k in ("growth", "low", "high", "residual"))
        hold = evidence.get(f"hold_{n}") or ""
        require((low is None) == (high is None), "incomplete interval")
        if low is not None:
            require(price and cap and not hold and low <= high < rate, "invalid interval")
        if original is not None:
            require(residual is not None and math.isclose(residual, original, abs_tol=1e-9),
                    "residual mismatch")
        if growth is not None:
            require(book and low is not None and low <= growth <= high
                    and abs(book + residual / (rate - growth) - price) <= .01, "growth mismatch")
        point = dict(capitalization=cap, anchor=anchor, residual=residual, premium=premium,
                     premium_fraction=fraction, growth=growth, low=low, high=high,
                     hold=hold if low is not None or hold else
                     evidence.get("hold_10") or "no compatible comparison")
        result.update({f"{key}_{n}": value for key, value in point.items()})
    return result


def category(paused, data, diagnostics):
    if paused:
        return "E"
    if data["growth_10"] is not None:
        return "A"
    if data["low_10"] is not None:
        return "B"
    if data["capitalization_10"] is not None:
        return "C"
    return "D" if diagnostics else "E"


def replay(packet, folder, facts, session, snapshot):
    """Re-execute the existing permission chain. Never trust an editable results CSV."""
    if packet is None:
        return {}, None
    config = json.loads(packet.read_bytes())
    if not all(config.get(k) for k in PINS):
        return {}, None
    pins = []
    for k in PINS:
        path = packet.parent / config[k]
        if not path.is_file():
            return {}, None
        pins.append(json.loads(path.read_bytes()))
    if not all(pins):
        return {}, None
    archives = [packet.parent / p for p in config["archives"]]
    with TemporaryDirectory() as tmp:
        out = Path(tmp)
        result = history.run(folder, facts, archives, session, *pins[:-2], snapshot, *pins[-2:], out)
        root = out / "runs" / result["id"]
        meta = json.loads((root / "manifest.json").read_bytes())
        if not meta["authorized"]:
            return {}, None
        require(result["id"] == config["expected"] and meta["snapshot"] == snapshot.name,
                "historical comparison changed")
        with (root / "issuers.csv").open(encoding="utf-8-sig", newline="") as stream:
            rows = list(csv.DictReader(stream))
        require(len(rows) == len({r["cik"] for r in rows}) == 500, "incomplete comparison")
        return {r["cik"]: r for r in rows}, result["id"]


def independent(stocks, records, cut):
    """Freeze all listing-level standalone answers before opening market inputs."""
    screens = {}
    for x in stocks:
        cik = x["cik"]
        years = records[cik]["years"]
        require(all(day(y["filed"]) < cut for y in years), "future filing")
        screens[x["symbol"]] = model.screen({k: x[k] for k in IDENTITY}, years)
    return screens


def reconcile(base, row):
    if not row:
        return "standalone only"
    if not (row["book"] or row["ceiling_per_share"]):
        return "market claim withheld"
    if row["extension"] == "median":
        return "five-year median sensitivity"
    if row["interim"]:
        return "trailing period and interim book"
    if base.get("accession") != row["accession"]:
        return "different filing or predecessor"
    if not base.get("book_proxy"):
        return "supplementary claim evidence"
    if number(row["eps"]) != base["eps"]:
        return "different earnings basis"
    if number(row["book"]) != base["book_proxy"]:
        return "different book or units"
    return "same annual inputs"


def assess(base, years, row, session):
    v = years[0]["values"] if years else {}
    paused = "REIT" in base["industry"].upper()
    if row:
        require(all(row[k] == base[k] for k in ("cik", "symbol", "company", "industry")),
                "identity mismatch")
    quoted = bool(row.get("close"))
    if quoted:
        require(not paused and row["session"] == session and row["filed"] and row["accession"]
                and day(row["filed"]) < day(session)
                and all(not row[k] or day(row[k]) < day(session)
                        for k in ("interim_filed", "share_date")), "incompatible session")
    joined = quoted and bool(row["book"] or row["ceiling_per_share"])
    if joined:
        require(day(row["end"]) < day(session),
                "future economic period")
        eps, book = number(row["eps"]), number(row["book"])
        ceiling = number(row["ceiling_per_share"])
        require(eps and eps > 0 and bool(book) != bool(ceiling)
                and (book or ceiling) > 0, "ambiguous claim")
    else:
        eps, book, ceiling = base.get("eps"), base.get("book_proxy"), None
    close = number(row.get("close"))
    require(close is None or close > 0, "invalid close")
    # A raw quote without a supported claim cannot be attached to a different annual basis.
    data = scenarios(eps, book, close if joined else None, row)
    level = category(paused, data, any(y["values"] for y in years))
    if row:
        require(row["after"] == {"A": "point", "B": "range"}.get(level, "held"),
                "historical result changed")
    median = row.get("extension") == "median"
    basis = row["route"] if joined else "reported annual" if eps else "unavailable"
    hold = row.get("hold_10") or base.get("reason") or "comparison unavailable"
    if level == "A":
        limitation = "historical sensitivity, no sustainability conclusion"
    elif level == "B":
        limitation = "common book unresolved, conditional growth only"
    else:
        limitation = "REIT policy paused" if paused else hold
    source = row if joined else base
    result = {k: base[k] for k in IDENTITY}
    result.update(category=level, confidence=LEVELS[level], limitation=limitation,
                  next_step=row.get("next_step") or limitation, as_of=session,
                  annual_end=base.get("end"), annual_filed=base.get("filed"),
                  annual_accession=base.get("accession"), years=len(years),
                  usable_five_years=model.usable(years), net_income=v.get("net_income"),
                  reported_basic_eps=v.get("basic_eps"), parent_equity=v.get("parent_equity"),
                  return_on_opening_parent_equity=years[0]["metrics"]["return_on_opening_parent_equity"]
                  if years and not years[0]["flags"] else None,
                  normalized_eps=eps if median else None,
                  normalization="historical median only" if median else "no approved adjustment",
                  basis=basis, assessment_eps=eps, common_book_proxy=book, book_ceiling=ceiling,
                  basis_accession=source.get("accession"), basis_end=source.get("end"),
                  basis_filed=source.get("filed"), shares=source.get("shares"),
                  evidence=source.get("proof") or source.get("preferred_source"),
                  share_date=row["share_date"] if joined else base.get("end") if book else None,
                  price_session=session if quoted else None, close=row.get("close") or None,
                  price_quality="indicative SEC settlement" if quoted else "unavailable",
                  price_file=row.get("file"), price_line=row.get("line"),
                  comparison="matched" if joined else "unlinked" if quoted else "unavailable",
                  reconciliation=reconcile(base, row),
                  standalone_eps=base.get("eps"), standalone_book=base.get("book_proxy"),
                  standalone_limit=base.get("reason"), historical_status=row.get("after"),
                  original_hold=row.get("hold_10"), route=row.get("route"),
                  method=row.get("method"),
                  earning_history=row.get("history_eps") if median else None,
                  sign_interpretation=("negative residual, growth compounds a deficit"
                                       if data["residual_10"] is not None and data["residual_10"] < 0
                                       else None),
                  settlement=row.get("settlement"),
                  interim_accession=row.get("interim"), interim_end=row.get("interim_end"),
                  interim_filed=row.get("interim_filed"), sources=row.get("sources"))
    for n in RATES:
        pt = next((q for q in base["benchmarks"] if q["rate"] == n / 100), {})
        for k in ("anchor", "capitalization", "residual"):
            result[f"standalone_{k}_{n}"] = pt.get(k)
    result.update(data)
    return result

def summarize(rows):
    def count(field):
        return sum(r[field] is not None for r in rows)

    return dict(issuers=len(rows), categories=dict(Counter(r["category"] for r in rows)),
                histories=sum(r["usable_five_years"] for r in rows),
                standalone_eps=count("standalone_eps"), standalone_books=count("standalone_book"),
                normalized_sensitivities=count("normalized_eps"),
                benchmarks=count("capitalization_10"), books=count("anchor_10"),
                opening_parent_returns=count("return_on_opening_parent_equity"),
                price_matches=count("close"), comparable_prices=count("premium_10"),
                covered_without_inverse=sum(r["category"] == "C" and r["premium_10"] is not None
                                            for r in rows),
                by_rate={str(n): dict(points=count(f"growth_{n}"),
                                      intervals=count(f"low_{n}") - count(f"growth_{n}"))
                         for n in RATES},
                all_rates=sum(all(r[f"growth_{n}"] is not None for n in RATES) for r in rows),
                points_with_history=sum(r["usable_five_years"] and r["category"] == "A" for r in rows),
                reconciliation=dict(Counter(r["reconciliation"] for r in rows)),
                limitations=dict(Counter(r["limitation"] for r in rows if r["category"] not in "AB")),
                sustainability="unmeasured", two_date_attribution="unmeasured")


def table(records):
    return csv_bytes(tuple(dict.fromkeys(k for row in records for k in row)), records)


def report(screens, records, comparisons, session, statements):
    groups = {}
    for symbol, stock in screens.items():
        groups.setdefault(stock["cik"], []).append(symbol)
    require(not comparisons or comparisons.keys() == groups.keys(), "different comparison cohort")
    rows, annuals = [], []
    for cik, names in sorted(groups.items()):
        row = comparisons.get(cik, {})
        symbol = row.get("symbol", min(names))
        require(symbol in names, "wrong listing")
        years = records[cik]["years"]
        item = assess(screens[symbol], years, row, session)
        item["listings"] = " ".join(sorted(names))
        q = statements[cik].get("quarter") or {}
        item.update(annual_flags=", ".join(years[0]["flags"]) if years else "missing",
                    quarter_end=q.get("end"), quarter_filed=q.get("filed"),
                    quarter_accession=q.get("accession"),
                    quarter_flags=", ".join(q["flags"]) if q else "missing",
                    refresh_status=("annual missing" if not years else
                                    "newer quarter available" if q.get("end", "") > years[0]["end"]
                                    else "no newer quarter"))
        rows.append(item)
        for y in years:
            rec = dict(cik=cik, symbol=symbol, start=y["start"], end=y["end"], filed=y["filed"],
                       accession=y["accession"], flags=", ".join(y["flags"]))
            annuals.append(dict(rec, **dict(sorted(y["values"].items())),
                                **dict(sorted(y["metrics"].items()))))
    summary = summarize(rows)
    summary["listings"] = len(screens)
    return {"assessments.csv": table(rows), "financials.csv": table(annuals),
            "evidence.json": encoded(records), "standalone.json": encoded(screens),
            "coverage.json": encoded(summary)}, summary


def comparison_evidence(comparisons):
    """Carry dated financial inputs, not retrospective notes or superseding filings."""
    fields = set(("symbol company cik session settlement file line close accession filed end "
                  "route method eps book ceiling_per_share equity proof denominator shares "
                  "share_date equity_amount parent_amount preferred_amount reported_eps "
                  "interim interim_end interim_filed prior_end annual_income current_ytd "
                  "prior_ytd income_tag history_eps sources factor").split())
    return {cik: {k: v for k, v in row.items() if k in fields}
            for cik, row in comparisons.items() if row["close"]}


def commit(out, files):
    hashes = {name: digest(data) for name, data in files.items()}
    key = digest(encoded(hashes))
    for name, data in files.items():
        refresh.persist(out / "runs" / key / name, data)
    atomic(out / "latest", (key + "\n").encode())
    return key


def run(folder, facts, snapshot, out, *, packet=None, later=None):
    if (any(out.resolve().is_relative_to(p.parent.parent.resolve())
            for p in (folder, snapshot, later) if p is not None)
            or (out.exists() and any(out.iterdir()) and not (out / VERSION).is_file())):
        raise ValueError("use a dedicated private assessment directory")
    manifest, stocks, roster = frozen(folder)
    frozen_statements = refresh.read_snapshot(snapshot)
    session = frozen_statements["as_of"]
    cut = day(session)
    source = sha(facts)
    before = frozen_statements["records"]
    require(frozen_statements["cohort"] == folder.name and source == frozen_statements["facts"]
            == manifest["companyfacts_sha256"] and before.keys() == roster.keys()
            and cut <= day(manifest["cutoff"]), "incompatible archive or cohort")
    refresh.persist(out / VERSION, VERSION.encode())
    records, hits = collect(facts, None, set(roster), cut, out)
    for cik, record in records.items():
        first = record["years"][0] if record["years"] else {}
        quarter = before[cik].get("quarter")
        if quarter:
            require(day(quarter["end"]) <= day(quarter["filed"]) < cut, "future quarterly filing")
        require(record.get("sources", {}).get("facts") == before[cik]["member"]
                and {k: v for k, v in first.items() if k != "metrics"} == (before[cik].get("annual") or {}),
                "annual refresh mismatch")
    screens = independent(stocks, records, cut)
    standalone = digest(encoded(screens))
    comparisons, comparison_id = replay(packet, folder, facts, session, snapshot)
    files, summary = report(screens, records, comparisons, session, before)
    require(digest(files["standalone.json"]) == standalone and sha(facts) == source,
            "changed standalone result or facts")
    if comparisons:
        # Keep the original comparison by pinned ID. Do not copy later filing metadata
        # from legacy holds into this historical assessment.
        files["comparison.json"] = encoded(comparison_evidence(comparisons))
    if later:
        after = refresh.read_snapshot(later)
        require(after["cohort"] == folder.name and day(after["as_of"]) >= cut
                and after["records"].keys() == before.keys(), "incompatible refresh")
        changes = refresh.ledger(before, after["records"])
        files["refresh.csv"] = table([
            dict(r, first_cut=session, next_cut=after["as_of"],
                 prior_growth=comparisons.get(r["cik"], {}).get("after"),
                 new_period=any(r[k] in ("added", "advanced") for k in ("annual", "quarter")))
            for r in changes])
    files["manifest.json"] = encoded(dict(
        version=VERSION, session=session, annual=folder.name, roster_as_of=manifest["roster_as_of"],
        facts=source, snapshot=snapshot.name, later=later.name if later else None,
        standalone=standalone, historical_run=comparison_id,
        scope="indicative" if comparison_id else "standalone only",
        assumption="Flat earnings at each hurdle. No forecast or investment recommendation.",
        currency="USD", rates=RATES))
    return dict(id=commit(out, files), reused=hits, comparison=comparison_id, coverage=summary)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("run", "facts", "snapshot", "out", "packet", "later"):
        parser.add_argument("--" + name, type=Path, required=name not in ("packet", "later"))
    a = parser.parse_args()
    print(json.dumps(run(a.run, a.facts, a.snapshot, a.out, packet=a.packet, later=a.later), indent=2))


if __name__ == "__main__":
    main()
