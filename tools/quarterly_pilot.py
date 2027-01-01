"""Build or reopen a quarterly release and publish a verified local research snapshot."""
import argparse
from collections import Counter
from datetime import date
from decimal import Decimal
import json
from pathlib import Path

import duckdb

from valuation import coverage_delta, index_platform, index_quarterly
from valuation.index_claims import require
from valuation.index_sources import atomic, encoded, sha
import replay_platform as replay


def check_panel(rows, periods):
    keys = {(r["cik"], str(r["cutoff"]), r["hurdle"]) for r in rows}
    roster = {r["cik"] for r in rows}
    require(len(roster) == 500 and len(keys) == len(rows) and
            keys == {(c, d, h) for c in roster for d in periods for h in (8, 10, 12)},
            "incomplete or duplicated research panel")


def continuity(old, new):
    require(old == new[:len(old)], "prior quarterly history changed, use a separate review directory")


def dictionaries(cursor):
    keys = [d[0] for d in cursor.description]
    for row in cursor.fetchall():
        yield dict(zip(keys, row, strict=True))


def research(db, periods):
    rows = []
    for hurdle in (8, 10, 12):
        query = """
            SELECT a.category, a.five_annual_eps, a.earnings_benchmark,
                b.cik, b.symbol, i.company, i.sector, b.cutoff, b.hurdle, b.earnings_basis,
                b.earnings_end, b.input_eps, b.statement_book, b.baseline_hold, b.approach,
                b.anchor, b.fade, b.growth, b.low_growth, b.high_growth, b.growth_hold,
                b.session_date, b.comparable_close, b.price_hold, b.unit_factor,
                b.intervening_events_unconfirmed, b.later_filing, b.valuation_id, b.financial_id,
                f.accession AS annual, g.accession AS interim, s.ttm_hold, a.review_hold
            FROM (""" + coverage_delta.QUERY + """) a JOIN book_screening b
                ON b.financial_id=a.financial_id AND b.hurdle=a.hurdle
            JOIN dim_issuer i ON b.cik=i.cik
            JOIN fact_snapshot s ON s.financial_id=b.financial_id
            LEFT JOIN dim_filing f ON f.filing_id=s.annual_filing_id
            LEFT JOIN dim_filing g ON g.filing_id=s.quarter_filing_id
            ORDER BY b.cutoff, b.cik"""
        rows.extend(dictionaries(db.execute(query, [hurdle])))
    check_panel(rows, periods)
    history = {}
    for key, slot, end, measure, value in db.execute("""
        SELECT financial_id,slot,end_date,measure,amount FROM fact_unified_statement
        WHERE slot LIKE 'annual%' AND measure IN
            ('income','book','eps','cash_flow','sales','dividends_paid','buybacks')
        AND amount IS NOT NULL ORDER BY financial_id,slot,measure""").fetchall():
        item = history.setdefault(key, {}).setdefault(slot, {"end": end})
        require(item["end"] == end and measure not in item, "ambiguous annual observation")
        item[measure] = value
    flags = {}
    for key, tag, conflict in db.execute(
            "SELECT financial_id,tag,conflict FROM fact_signal ORDER BY financial_id,tag").fetchall():
        flags.setdefault(key, []).append(tag + (" (conflict)" if conflict else ""))
    return dict(rows=rows, history=history, flags=flags)


def encode_view(obj):
    def convert(value):
        if isinstance(value, date):
            return value.isoformat()
        if isinstance(value, Decimal):
            return str(value)
        raise TypeError(type(value))
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False,
                      default=convert).encode()


def publish(folder, out):
    meta = coverage_delta.verify(folder)
    periods = meta["periods"]
    require(meta.get("statements") and meta.get("book_review"), "expected unified release")
    checks = [replay.verify(folder, d) for d in periods]
    require(all(c["issuers"] == 500 for c in checks), "unexpected universe")
    with duckdb.connect(str(folder / "platform.duckdb"), read_only=True) as db:
        view = research(db, periods)
    record = dict(version="afv-research-1", release=folder.name, periods=periods,
                  checks=checks, **view)
    out.mkdir(parents=True, exist_ok=True)
    path = out / (folder.name + ".json")
    latest = out / "current.json"
    data = encode_view(record)
    if latest.exists():
        old = json.loads(latest.read_bytes())
        prior = out / (old["release"] + ".json")
        require(prior.parent == out and prior.read_bytes() == latest.read_bytes(), "changed latest")
        continuity(old["checks"], checks)
        current = json.loads(data)
        previous_dates = set(old["periods"])
        prior_rows = [r for r in current["rows"] if r["cutoff"] in previous_dates]
        require(prior_rows == old["rows"], "prior research rows changed")
        prior_ids = {r["financial_id"] for r in prior_rows}
        for field in ("history", "flags"):
            require({k: v for k, v in current[field].items() if k in prior_ids} == old[field],
                    "prior supporting data changed")
    if path.exists():
        require(path.read_bytes() == data, "conflicting snapshot")
    else:
        atomic(path, data)
    if not latest.exists() or latest.read_bytes() != data:
        atomic(latest, data)
    return dict(release=folder.name, checks=checks, sha256=sha(path),
                counts=Counter(r["category"] for r in view["rows"]
                               if r["hurdle"] == 10 and str(r["cutoff"]) == periods[-1]))


def append(config, cutoff, facts):
    plan = json.loads(config.read_bytes())
    require(index_quarterly.day(cutoff) > index_quarterly.day(plan["periods"][-1]["cutoff"]),
            "later cutoff required")
    plan["periods"].append(dict(cutoff=cutoff, facts=str(facts.resolve()), facts_sha256=sha(facts)))
    raw = encoded(plan)
    target = config.with_name("candidate-" + index_quarterly.digest(raw) + ".json")
    index_quarterly.investment.refresh.persist(target, raw)
    return target


def main():
    p = argparse.ArgumentParser(description=__doc__)
    source = p.add_mutually_exclusive_group(required=True)
    source.add_argument("--release", type=Path)
    source.add_argument("--config", type=Path)
    p.add_argument("--supplement", type=Path)
    p.add_argument("--statements", type=Path)
    p.add_argument("--cutoff")
    p.add_argument("--facts", type=Path)
    p.add_argument("--out", type=Path, required=True)
    args = p.parse_args()
    if bool(args.cutoff) != bool(args.facts) or (args.release and
            any((args.cutoff, args.supplement, args.statements))):
        p.error("append only with --config, --cutoff and --facts together")
    folder = args.release
    if not folder:
        if not args.statements:
            p.error("a pinned statement configuration is required")
        plan = append(args.config, args.cutoff, args.facts) if args.cutoff else args.config
        folder = index_platform.build(plan, args.out / "platform", supplement=args.supplement,
                                      book_review=True, statements_config=args.statements)
        print("Verified input plan candidate", plan)
    result = publish(folder, args.out / "research")
    if not args.release:
        atomic(args.out / "verified-plan.json", encoded(dict(path=str(plan.resolve()), sha256=sha(plan))))
    print(json.dumps(result))


if __name__ == "__main__":
    main()
