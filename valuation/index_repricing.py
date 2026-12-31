"""Private, fixed-claim repricing of the historical growth study."""
import argparse
import csv
import io
import json
from collections import Counter
from pathlib import Path
from zipfile import ZipFile

from . import index_assessment as ua
from . import index_settlement as sec
from . import index_sustainability as study
from .index_claims import require
from .index_events import stress
from .index_implied import solve
from .index_screen import digest
from .index_sources import day, encoded, load_member, members, sha

VERSION = "index-repricing-1"


def select(row, quotes, target):
    start = row["as_of"]
    require(start < target and start[:7] == target[:7], "outside approved month")
    original = [q for q in quotes if q["session"] == start]
    require(len(original) == 1, "missing or duplicate original")
    base = original[0]
    require(base["file"] == row["price_file"] and base["line"] == int(row["price_line"])
            and base["close"] and float(base["close"]) == float(row["close"])
            and all(q["symbol"] == row["symbol"] and q["cusip"] == base["cusip"] for q in quotes),
            "different observation or claim")
    return max((q for q in quotes if start < q["session"] <= target and q["close"]),
               key=lambda q: q["session"], default=None)


def filing_hold(doc, start, end, shares):
    # A dated diagnostic. Never incorporate the new financial values into the inverse.
    periodic = False
    for namespace in doc["facts"].values():
        for tag, concept in namespace.items():
            for values in concept.get("units", {}).values():
                for p in values:
                    if not start <= p["filed"] <= end:
                        continue
                    if "StockSplit" in tag or tag.startswith(("StockDividend", "StockholdersEquityNoteStockDividend")):
                        return "check intervening split or stock dividend"
                    if p["form"] in ("10-K", "10-Q", "10-K/A", "10-Q/A"):
                        periodic = True
    if any(start <= filed <= end and stamp <= filed and not .75 < value / shares < 1.25
           for stamp, filed, value in sec.share_points(doc)):
        return "check intervening share basis"
    return "new periodic filing" if periodic else ""


def screen(case, metrics, mixed):
    if case["finding"] != "repeated":
        return case["finding"]
    if case["stress_low"] <= 0:
        return "decline or flat within stress range"
    if metrics["financial"]:
        return "sector cash test inapplicable"
    if mixed:
        return "dividend scope changed"
    for key, value, floor in (
        ("cash conversion", metrics["cash_conversion"], 1),
        ("incremental return", case["incremental_parent_return"], case["hurdle"] / 100),
        ("retention", case["retention_headroom"], 0),
    ):
        if value is None:
            return key + " unavailable"
        if value < floor:
            return key + " shortfall"
    return "shortlist"


def inverse(row, price, n):
    book, eps = float(row["common_book_proxy"]), float(row["assessment_eps"])
    result = solve(book, eps, price, n, row["method"])
    if row["basis"] not in ("trailing income", "income per closing unit") or "hold" in result:
        return result
    # Unit share scale preserves the original per-share amounts. Vary the
    # denominator of both book and income together, as in the dated assessment.
    single = {f"hold_{other}": "other hurdle" for other in study.RATES if other != n}
    single.update({f"{key}_{n}": value for key, value in result.items()})
    stress(single, dict(shares=1, equity_amount=book, method=row["method"]), eps, price)
    return {k.removesuffix(f"_{n}"): v for k, v in single.items() if k.endswith(f"_{n}")}


def reprice(row, history, metrics, price, n):
    eps = float(row["assessment_eps"])
    result = inverse(row, price, n)
    rate = n / 100
    old = float(row[f"growth_{n}"])
    premium = 1 - eps / (rate * price)
    data = dict(hurdle=n, prior_growth=old, prior_premium=float(row[f"premium_fraction_{n}"]),
                premium_fraction=premium, price_change=price / float(row["close"]) - 1)
    if "growth" not in result:
        return dict(data, finding="unavailable", hold=result["hold"], screen="inverse held")
    updated = dict(row, close=price)
    updated.update({f"{k}_{n}": v for k, v in result.items()})
    updated[f"premium_fraction_{n}"] = premium
    case = study.challenge(updated, history, metrics, n)
    steps = []
    if case["historical_growth"] is not None:
        values = [h[f"residual_per_share_{n}"] for h in history[1:]]
        steps = [b / a - 1 for a, b in zip(values, values[1:])]
    weak = min(steps) if steps else None
    mixed = len({h["dividend_scope"] for h in history if h["dividend_scope"]}) > 1
    notes = study.evidence_notes(metrics, case)
    data.update(case)
    return dict(data, growth_change=case["implied_growth"] - old,
                weakest_growth=weak, weakest_end=history[2 + steps.index(weak)]["end"] if steps else None,
                cushion=study.difference(weak, case["stress_high"]), mixed_dividends=mixed,
                screen=screen(case, metrics, mixed), **notes)


def quotes_for(packet, folder, session, target):
    config = json.loads(packet.read_bytes())
    def pin(name):
        return json.loads((packet.parent / config[name]).read_bytes())
    paths = [packet.parent / p for p in config["archives"]]
    manifest, _, _, hashes, quotes = sec.intake(folder, paths)
    require(sec.approve(pin("review"), pin("grant"), folder.name, hashes, manifest["cutoff"]),
            "missing settlement permission")
    consent = pin("consent")
    require(consent["month"] == session[:7] == target[:7]
            and max(q["session"] for group in quotes.values() for q in group) == target
            and all(sha(p) == hashes[p.name] for p in paths), "wrong final session or changed archive")
    return quotes, hashes


def report(rows, records, facts, quotes, target):
    selected = [r for r in rows if study.eligible(r)]
    ciks = {r["cik"] for r in selected}
    require(len(ciks) == len(selected) and ciks, "empty or duplicate issuer cohort")
    ledger, cases, common, earlier = [], [], [], []
    with ZipFile(facts) as archive:
        index = members(archive, ciks)
        for row in selected:
            cik = row["cik"]
            identity = {k: row[k] for k in ("symbol", "company", "cik", "sector", "as_of", "close",
                        "price_file", "price_line", "basis", "basis_accession", "interim_accession",
                        "assessment_eps", "common_book_proxy", "method", "shares")}
            for n in study.RATES:
                prior = inverse(row, float(row["close"]), n)
                require(all(k in prior and abs(prior[k] - float(row[f"{k}_{n}"])) < 1e-12
                            for k in ("growth", "low", "high")), "prior growth or stress changed")
            entry = dict(identity, target=target, status="no later observation")
            ledger.append(entry)
            quote = select(row, quotes.get(row["symbol"], []), target)
            if quote is None:
                continue
            session = quote["session"]
            entry.update(session=session, settlement=quote["settlement"], new_file=quote["file"],
                         new_line=quote["line"], new_close=quote["close"], cusip=quote["cusip"],
                         age_days=(day(target) - day(session)).days)
            doc, fingerprint = load_member(archive, index, cik)
            record = records[cik]
            require(doc is not None and fingerprint == record["sources"]["facts"], "wrong issuer archive")
            hold = filing_hold(doc, row["as_of"], session, float(row["shares"]))
            if hold:
                entry["status"] = hold
                continue
            entry["status"] = "common" if session == target else "earlier"
            _, history, _ = study.analyze(row, record["years"], doc)
            metrics = study.fundamentals(history, row["sector"] == "Financials")
            tests = [reprice(row, history, metrics, float(quote["close"]), n) for n in study.RATES]
            cases.extend({**entry, **test} for test in tests)
            main = tests[1]
            entry.update(main)
            for n, test in zip(study.RATES, tests):
                entry[f"screen_{n}"] = test["screen"]
                entry[f"implied_{n}"] = test.get("implied_growth")
                entry[f"cushion_{n}"] = test.get("cushion")
            entry.update(metrics)
            if main["screen"] == "shortlist":
                (common if session == target else earlier).append(entry)
    common.sort(key=lambda x: (-x["cushion"], x["cik"]))
    earlier.sort(key=lambda x: (x["session"], x["cik"]))
    coverage = dict(authorized=True, companies=len(ledger), target=target,
                    observations=sum("session" in r for r in ledger),
                    status=Counter(r["status"] for r in ledger),
                    common_shortlist=len(common), earlier_candidates=len(earlier))
    for group in ("common", "earlier"):
        subset = [r for r in cases if r["status"] == group]
        coverage[group] = {str(n): dict(
            findings=Counter(r["finding"] for r in subset if r["hurdle"] == n),
            screens=Counter(r["screen"] for r in subset if r["hurdle"] == n),
            changes=Counter("higher" if r["growth_change"] > 0 else
                            "lower" if r["growth_change"] < 0 else "flat"
                            for r in subset if r["hurdle"] == n and "growth_change" in r))
            for n in study.RATES}
    columns = tuple(dict.fromkeys(k for r in ledger for k in r))
    return {"repricing.csv": ua.table(ledger), "hurdles.csv": ua.table(cases),
            "shortlist.csv": ua.csv_bytes(columns, common),
            "earlier.csv": ua.csv_bytes(columns, earlier)}, coverage


def permissions(packet):
    if not packet or not packet.is_file():
        return None
    config = json.loads(packet.read_bytes())
    paths = [packet.parent / config[k] for k in ua.PINS if config.get(k)]
    if len(paths) != len(ua.PINS) or not all(p.is_file() for p in paths):
        return None
    return digest(encoded([config, *[sha(p) for p in paths]]))


def run(assessment, folder, facts, snapshot, packet, out, target):
    if (any(out.resolve().is_relative_to(p.parent.parent.resolve()) for p in (assessment, folder, snapshot))
            or (out.exists() and any(out.iterdir()) and not (out / VERSION).is_file())):
        raise ValueError("use a dedicated private repricing directory")
    day(target)
    packet_id = permissions(packet)
    verified = study.verified_input(assessment, folder, facts, snapshot, packet) if packet_id else None
    if verified is None:
        files, coverage = {}, dict(authorized=False, reason="no current market permission")
    else:
        raw, records, meta = verified
        quotes, hashes = quotes_for(packet, folder, meta["session"], target)
        rows = list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))))
        files, coverage = report(rows, records, facts, quotes, target)
        require(sha(facts) == meta["facts"] and permissions(packet) == packet_id,
                "inputs changed during repricing")
        files["manifest.json"] = encoded(dict(version=VERSION, assessment=assessment.name,
            facts=meta["facts"], snapshot=snapshot.name, session=meta["session"], target=target,
            history=meta["historical_run"], archives=hashes, rates=study.RATES,
            limitation="Fixed claims, historical USD closes, decimal rates. No return or forecast."))
    files["coverage.json"] = encoded(coverage)
    ua.refresh.persist(out / VERSION, VERSION.encode())
    return dict(id=ua.commit(out, files), coverage=coverage)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("assessment", "run", "facts", "snapshot", "packet", "out"):
        parser.add_argument("--" + key, type=Path, required=key != "packet")
    parser.add_argument("--target", required=True)
    a = parser.parse_args()
    print(json.dumps(run(a.assessment, a.run, a.facts, a.snapshot, a.packet, a.out, a.target), indent=2))


if __name__ == "__main__":
    main()
