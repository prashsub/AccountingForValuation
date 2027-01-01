"""Verify paired local releases and measure coverage without mixing proxy and primary results."""
import argparse
import csv
import json
from collections import Counter
from pathlib import Path

from .history import digest
from .index_claims import require
from .index_sources import sha
from .unified_statements import VERSION


def verify(folder):
    meta = json.loads((folder / "manifest.json").read_bytes())
    expected = meta.pop("database_sha256")
    require(digest(meta) == folder.name and sha(folder / "platform.duckdb") == expected,
            "changed release")
    for name, table in meta["tables"].items():
        require(name.isidentifier() and sha(folder / "parquet" / (name + ".parquet")) == table["sha256"],
                "changed table")
    return meta


def paired(before, after):
    require(before.get("book_review") and "statements" not in before
            and after.get("statements", {}).get("version") == VERSION,
            "expected book review baseline and unified release")
    require({k: v for k, v in before.items() if k != "tables"} ==
            {k: v for k, v in after.items() if k not in ("tables", "statements")},
            "different screening inputs")
    require(all(after["tables"].get(k) == v for k, v in before["tables"].items()),
            "baseline tables changed")


QUERY = """
WITH lines AS (
    SELECT financial_id,
       count(*) FILTER (WHERE line_id IS NOT NULL AND state='supplemented') AS filled,
       count(*) FILTER (WHERE line_id IS NOT NULL AND amount IS NOT NULL) AS aligned,
       count(*) FILTER (WHERE state='source conflict') AS conflicts,
       count(*) FILTER (WHERE line_id IS NULL AND amount IS NOT NULL) AS additional,
       count(*) FILTER (WHERE state='undisclosed') AS undisclosed,
       count(*) FILTER (WHERE state='undisclosed' AND line_id IS NOT NULL) AS reclassified,
       count(DISTINCT slot) FILTER (WHERE slot LIKE 'annual%' AND amount IS NOT NULL
                                      AND measure='eps') AS annual_eps_slots,
       count(*) FILTER (WHERE slot='annual' AND amount IS NOT NULL AND measure IN
           ('income','common_income','eps'))>0 AS has_earnings,
       count(*) FILTER (WHERE slot='annual' AND amount IS NOT NULL AND measure='book')>0 AS has_equity
    FROM fact_unified_statement GROUP BY financial_id
)
SELECT b.cik,b.symbol,b.cutoff,b.hurdle,b.financial_id,
       b.earnings_basis,b.earnings_end,b.baseline_hold,b.approach,r.hold AS review_hold,
       i.missing_inputs,i.other_reason,b.price_hold,b.growth_hold,
       a.eligible AS earnings_benchmark,b.baseline_eligible AS primary_anchor,
       b.anchor IS NOT NULL AS reviewed_anchor,
       b.anchor IS NOT NULL AND b.comparable_close IS NOT NULL AS priced_anchor,
       b.growth IS NOT NULL AS point_estimate,
       b.low_growth IS NOT NULL AND b.high_growth IS NOT NULL AND b.growth IS NULL AS interval_only,
       b.deficit_low IS NOT NULL AS deficit_diagnostic,
       x.anchor IS NOT NULL AS separate_sensitivity,x.fallback_reason,x.equity_basis,x.hold AS ratio_hold,
       coalesce(l.has_earnings AND l.has_equity,false) AS annual_pair,
       coalesce(l.annual_eps_slots,0)=5 AS five_annual_eps,
       coalesce(l.aligned,0) AS aligned,coalesce(l.filled,0) AS filled, coalesce(l.additional,0) AS additional,
       coalesce(l.undisclosed,0) AS undisclosed,coalesce(l.reclassified,0) AS reclassified,
       coalesce(l.conflicts,0) AS conflicts,
       CASE WHEN point_estimate THEN 'A' WHEN interval_only THEN 'B'
            WHEN a.eligible THEN 'C'
            WHEN b.baseline_hold IN ('REIT paused','missing annual report') OR l.financial_id IS NULL THEN 'E'
            ELSE 'D' END AS category
FROM book_screening b
JOIN screening a ON a.financial_id=b.financial_id AND a.hurdle=b.hurdle
    AND a.method_name='capitalization' AND a.treatment='reported'
JOIN fact_method_input i ON i.valuation_id=b.valuation_id
LEFT JOIN fact_book_review r ON r.financial_id=b.financial_id
LEFT JOIN fact_annual_sensitivity x ON x.valuation_id=b.valuation_id
LEFT JOIN lines l ON l.financial_id=b.financial_id
WHERE b.hurdle=? ORDER BY b.cutoff,b.cik
"""


def summarize(rows):
    require(rows and len({r["cik"] for r in rows}) == len(rows), "missing or duplicate issuer")
    counts = Counter(r["category"] for r in rows)
    for r in rows:
        require(not (r["separate_sensitivity"] and r["reviewed_anchor"]), "duplicate sensitivity")
    fields = ("annual_pair five_annual_eps earnings_benchmark primary_anchor reviewed_anchor "
              "priced_anchor point_estimate interval_only deficit_diagnostic separate_sensitivity "
              "filled additional reclassified undisclosed conflicts")
    metrics = {k: sum(r[k] for r in rows) for k in fields.split()}
    return dict(issuers=len(rows), categories=dict(counts), **metrics,
                unified_amounts=sum(r["aligned"] for r in rows) + metrics["additional"],
                missing_anchor_reasons=dict(Counter(r["baseline_hold"] for r in rows
                                                     if not r["reviewed_anchor"])))


def compare(before, after, hurdle=10):
    import duckdb

    left, right = verify(before), verify(after)
    paired(left, right)
    with duckdb.connect(str(after / "platform.duckdb"), read_only=True) as db:
        db.execute("SET threads=4")
        cursor = db.execute(QUERY, [hurdle])
        fields = [c[0] for c in cursor.description]
        rows = [dict(zip(fields, row)) for row in cursor.fetchall()]
        universe = {r[0] for r in db.execute("SELECT cik FROM dim_issuer").fetchall()}
    result = {}
    with duckdb.connect(str(before / "platform.duckdb"), read_only=True) as db:
        original = {str(at): n for at, n in db.execute("""SELECT cutoff,count(amount)
            FROM fact_statement JOIN fact_snapshot USING(financial_id) GROUP BY cutoff""").fetchall()}
    for cutoff in right["periods"]:
        selected = [r for r in rows if str(r["cutoff"]) == cutoff]
        require({r["cik"] for r in selected} == universe, "incomplete issuer coverage")
        result[cutoff] = dict(summarize(selected), original_amounts=original[cutoff])
    return result, rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("--hurdle", type=int, default=10)
    parser.add_argument("--details", type=Path, help="New private CSV with one row per issuer and cutoff")
    args = parser.parse_args()
    result, rows = compare(args.before, args.after, args.hurdle)
    if args.details:
        with args.details.open("x", newline="", encoding="utf-8") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
