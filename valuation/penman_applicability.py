"""Optional applicability diagnostics on a verified, immutable quarterly release."""
import argparse
import json
from collections import Counter, defaultdict
from math import isclose, isfinite
from pathlib import Path
from tempfile import TemporaryDirectory

from .book_review import VERSION as BOOK, records
from .coverage_delta import verify
from .history import digest
from .index_claims import require
from .index_screen import csv_bytes
from .index_sources import encoded, sha
from .local_star import literal
from .unified_statements import VERSION as STATEMENTS

VERSION = "penman-applicability-1"
RATES = {8, 10, 12}
ROUTES = {"parent ceiling": "ceiling", "consolidated ceiling": "ceiling",
          "signed deficit": "deficit"}


def classify(approach, refusal):
    route = ROUTES.get(approach)
    if refusal == "nonpositive EPS":
        require(approach is None, "overlapping applicability groups")
        return "nonpositive"
    return route


def validate_grid(rows):
    seen = defaultdict(set)
    for row in rows:
        key = (row["cik"], row["cutoff"], row["financial_id"], row["route"])
        seen[key].add(row["hurdle"])
    require(all(hurdles == RATES for hurdles in seen.values())
            and len(rows) == len(seen) * len(RATES)
            and len({k[:2] for k in seen}) == len(seen), "incomplete or duplicate hurdle grid")


# The existing reported capitalization comparison owns the traded unit for reviewed cases.
# Keep every accounting calculation in reporting shares. Only the guarded market comparison
# converts a traded-unit price back to the equivalent reporting share.
QUERY = """
WITH annual AS (
    SELECT financial_id,count(amount) AS annual_eps_count,
           count(*) FILTER (WHERE amount>0) AS positive_annual_eps_count
    FROM fact_unified_statement
    WHERE measure='eps' AND slot IN ('annual','annual_1','annual_2','annual_3','annual_4')
    GROUP BY financial_id
), inputs AS (
    SELECT b.financial_id,b.valuation_id,b.cik,b.symbol,b.cutoff,b.hurdle,b.hurdle/100.0 AS rate,
           b.earnings_end,b.earnings_basis,f.ttm_hold,f.income_basis,b.input_eps AS eps,
           b.baseline_hold,f.book_hold,b.approach,
           CASE WHEN b.baseline_hold='nonpositive EPS' THEN 'nonpositive'
                WHEN b.approach='signed deficit' THEN 'deficit' ELSE 'ceiling' END AS route,
           coalesce(b.share_basis,f.share_basis) AS share_basis,f.equity_basis,
           b.statement_book AS book,b.upper_book,b.price_hold,b.growth_hold,
           b.session_date,b.age_days,b.age_band,b.later_filing,b.intervening_events_unconfirmed,
           k.restricted AS bound_only,a.unit_factor,a.valuation_id AS reference_id,
           a.flat*a.unit_factor AS capitalization_reference,
           b.low_growth AS conditional_low,b.high_growth AS conditional_high,
           b.deficit_low AS algebraic_low,b.deficit_high AS algebraic_high,
           coalesce(y.annual_eps_count,0) AS annual_eps_count,
           coalesce(y.positive_annual_eps_count,0) AS positive_annual_eps_count,
           CASE WHEN NOT k.restricted AND b.price_hold IS NULL AND b.comparable_close IS NOT NULL
                THEN b.comparable_close*a.unit_factor END AS aligned_price
    FROM book_screening b JOIN fact_snapshot f USING(financial_id)
    JOIN screening a ON b.financial_id=a.financial_id AND b.hurdle=a.hurdle
          AND a.method_name='capitalization' AND a.treatment='reported'
    LEFT JOIN fact_book_case k ON k.valuation_id=b.valuation_id
    LEFT JOIN annual y ON y.financial_id=b.financial_id
    WHERE b.approach IN ('parent ceiling','consolidated ceiling','signed deficit')
       OR b.baseline_hold='nonpositive EPS'
)
SELECT *,
    CASE WHEN route='ceiling' THEN eps-rate*upper_book END AS residual_floor,
    CASE WHEN route='ceiling' THEN eps END AS residual_upper_exclusive,
    CASE WHEN route='deficit' THEN -rate*book END AS mechanical_uplift,
    CASE WHEN route='nonpositive' THEN -eps END AS eps_to_zero,
    CASE WHEN route='nonpositive' AND book>0 AND coalesce(book_hold,'')=''
         THEN rate*book END AS charge_eps,
    CASE WHEN route='nonpositive' AND book>0 AND coalesce(book_hold,'')=''
         THEN rate*book-eps END AS eps_to_cover_charge,
    rate*aligned_price AS flat_eps_at_price,
    rate*aligned_price-eps AS flat_eps_gap,
    CASE WHEN route='ceiling' AND conditional_low IS NOT NULL THEN 'conditional interval'
         WHEN route='ceiling' THEN 'ceiling only'
         WHEN route='deficit' AND algebraic_low IS NOT NULL THEN 'signed stress only'
         WHEN route='deficit' THEN 'deficit only'
         WHEN book>0 AND coalesce(book_hold,'')='' THEN 'recovery to charge'
         ELSE 'break-even only' END AS treatment
FROM inputs
"""


def check_interval(row, prefix, owner):
    lo, hi = row[prefix + "_low"], row[prefix + "_high"]
    if lo is None and hi is None:
        return
    require(row["route"] == owner and lo is not None and hi is not None
            and isfinite(lo) and isfinite(hi) and lo <= hi < row["rate"]
            and not row["price_hold"] and not row["growth_hold"]
            and (owner == "ceiling" or not row["bound_only"]), "invalid interval")


def check(row):
    route = classify(row["approach"], row["baseline_hold"])
    e, b, u, r = (row[k] for k in ("eps", "book", "upper_book", "rate"))
    require(route == row["route"] and e is not None and isfinite(e) and row["unit_factor"] > 0
            and 0 <= row["positive_annual_eps_count"] <= row["annual_eps_count"] <= 5,
            "invalid applicability inputs")
    check_interval(row, "conditional", "ceiling")
    check_interval(row, "algebraic", "deficit")
    if route == "nonpositive":
        require(e <= 0 and u is None and row["capitalization_reference"] is None
                and row["aligned_price"] is None and (b is None or b > 0 and not row["book_hold"]),
                "invalid loss case")
    else:
        require(e > 0 and row["bound_only"] is not None and row["capitalization_reference"] is not None
                and isclose(e / r, row["capitalization_reference"], rel_tol=1e-12),
                "capitalization mismatch")
        if route == "ceiling":
            require(b is None and u is not None and u > 0, "invalid book ceiling")
        else:
            require(u is None and b is not None and b < 0, "invalid signed book")


def project(db, periods):
    # Require one complete, unchanged population on every date before selecting a subgroup.
    universe = {x[0] for x in db.execute("SELECT cik FROM dim_issuer").fetchall()}
    grid = records(db, """SELECT cik,cutoff,hurdle,financial_id,approach,baseline_hold,
                         anchor,growth,baseline_eligible FROM book_screening""")
    require(universe and {str(x["cutoff"]) for x in grid} == set(periods)
            and {x["cik"] for x in grid} == universe, "wrong roster or dates")
    selected = []
    for x in grid:
        x["route"] = classify(x["approach"], x["baseline_hold"])
        if x["route"]:
            require(not x["baseline_eligible"] and x["anchor"] is None and x["growth"] is None,
                    "overlap with point result")
            selected.append(x)
    validate_grid(grid)
    require(len(grid) == len(universe)*len(periods)*len(RATES), "incomplete universe")
    require(not db.execute("""SELECT 1 FROM book_screening b
        JOIN fact_book_case k USING(valuation_id,financial_id)
        JOIN screening a ON a.valuation_id=k.reference_id
        WHERE b.approach IN ('parent ceiling','consolidated ceiling','signed deficit')
          AND (a.financial_id<>b.financial_id OR a.method_name<>'capitalization'
            OR a.treatment<>'reported' OR a.hurdle<>b.hurdle OR k.restricted IS NULL
            OR a.close_usd IS DISTINCT FROM b.comparable_close
            OR ((b.low_growth IS NOT NULL OR b.deficit_low IS NOT NULL)
                AND (b.comparable_close IS NULL OR b.comparable_close<=0))) LIMIT 1""").fetchone(),
            "mismatched market reference")
    db.execute("CREATE TEMP TABLE applicability AS " + QUERY)
    rows = records(db, "SELECT * FROM applicability ORDER BY cutoff,hurdle,cik")
    validate_grid(rows)
    require(Counter(x["financial_id"] for x in selected) == Counter(x["financial_id"] for x in rows),
            "missing applicability rows")
    for row in rows:
        check(row)
    return rows


def summarize(rows, periods):
    result = []
    for cutoff in periods:
        for hurdle in sorted(RATES):
            group = [r for r in rows if str(r["cutoff"]) == cutoff and r["hurdle"] == hurdle]
            result.append(dict(cutoff=cutoff, hurdle=hurdle, issuers=len(group),
                               groups=dict(Counter(r["route"] for r in group)),
                               outcomes=dict(Counter(r["treatment"] for r in group))))
    return result


def build(release, out):
    import duckdb

    require(not out.resolve().is_relative_to(release.resolve()), "use a separate output directory")
    meta = verify(release)
    require(meta.get("book_review") == BOOK and meta.get("statements", {}).get("version") == STATEMENTS,
            "requires unified statements and book review")
    out.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=out) as temp:
        stage = Path(temp) / "run"
        stage.mkdir()
        parquet = stage / "fact_applicability.parquet"
        with duckdb.connect(str(release / "platform.duckdb"), read_only=True) as db:
            db.execute("SET threads=1")
            rows = project(db, meta["periods"])
            db.execute("COPY (SELECT * FROM applicability ORDER BY cutoff,hurdle,cik) TO "
                       + literal(parquet) + " (FORMAT PARQUET, COMPRESSION SNAPPY)")
            source = "SELECT * FROM applicability"
            saved = "SELECT * FROM read_parquet(" + literal(parquet) + ")"
            for a, b in ((source, saved), (saved, source)):
                require(not db.execute(f"({a} EXCEPT ALL {b}) LIMIT 1").fetchone(), "Parquet mismatch")
            columns = [x[0] for x in db.execute(source + " LIMIT 0").description]
        (stage / "applicability.csv").write_bytes(csv_bytes(columns, rows))
        summary = summarize(rows, meta["periods"])
        (stage / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True),
                                            encoding="utf8", newline="\n")
        manifest = dict(source=release.name, version=VERSION, rows=len(rows),
                        files={p.name: sha(p) for p in stage.iterdir()})
        (stage / "manifest.json").write_bytes(encoded(manifest))
        require(verify(release) == meta, "source changed")
        target = out / digest(manifest)
        if target.exists():
            require(all(sha(target/p.name) == sha(p) for p in stage.iterdir()), "changed prior run")
        else:
            stage.rename(target)
    return target


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    print(build(args.release, args.out))


if __name__ == "__main__":
    main()
