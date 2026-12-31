"""Replay price-independent valuations from an immutable local analytical release."""
import argparse
import json
from pathlib import Path

import duckdb

from valuation import bulk_methods, index_platform, index_quarterly, local_star
from valuation.index_claims import require
from valuation.index_screen import digest
from valuation.index_sources import encoded, sha

INPUTS = ("dim_security", "dim_filing", "fact_snapshot", "fact_adjustment")


def check_rows(expected, actual):
    def keyed(rows):
        index = {}
        for row in rows:
            require(row[0] and row[0] not in index, "duplicate or missing valuation ID")
            index[row[0]] = tuple(row)
        return index

    before, after = keyed(expected), keyed(actual)
    require(before and before.keys() == after.keys(), "valuation ID mismatch")
    for key, row in before.items():
        require(row == after[key], "valuation mismatch " + key)
    return digest(encoded([before[k] for k in sorted(before)]))


def manifest(folder):
    doc = json.loads((folder / "manifest.json").read_bytes())
    doc.pop("database_sha256")
    require(doc["version"] == index_platform.VERSION and digest(encoded(doc)) == folder.name,
            "local release mismatch")
    require(doc["methods"] == sorted(bulk_methods.ENGINES), "unexpected engines")
    return doc


def attach(db, base, tables, names):
    for name in names:
        path = base / (name + ".parquet")
        require(sha(path) == tables[name]["sha256"], "hash mismatch " + name)
        relation = db.read_parquet(str(path), hive_partitioning=False)
        require(relation.columns == [k for k, _ in local_star.columns(name)]
                and relation.shape[0] == tables[name]["rows"], "schema or count mismatch " + name)
        relation.create_view(name)


def adjustment(row, inputs):
    if not row["adjustment_id"]:
        return None
    for key in ("ttm_income", "deduction_usd"):
        require(row[key] is not None and row[key] == int(row[key]), "nonintegral " + key)
    inputs["ttm_income"] = int(row["ttm_income"])
    item = dict(cik=row["cik"], accession=row["accession"], end=str(row["earnings_end"]),
                kind=row["treatment"], usd=int(row["deduction_usd"]),
                description=row["description"], source=row["source_url"])
    require(digest(encoded(item)) == row["adjustment_id"], "unmatched reviewed adjustment")
    return item


def calculate(db):
    cur = db.execute("""
        SELECT s.*, d.cik, f.accession, a.adjustment_id, a.treatment, a.deduction_usd,
               a.description, a.source_url FROM fact_snapshot s
        JOIN dim_security d USING(security_id)
        LEFT JOIN dim_filing f ON f.filing_id=coalesce(s.quarter_filing_id,s.annual_filing_id)
        LEFT JOIN fact_adjustment a USING(financial_id) ORDER BY s.cutoff,d.cik""")
    keys = [v[0] for v in cur.description]
    policy = index_quarterly.scenarios.Policy()
    for vals in cur.fetchall():
        row = dict(zip(keys, vals))
        stamp = str(row["cutoff"])
        identity = dict(cutoff=stamp, security=row["security_id"], cik=row["cik"])
        inputs = dict(eps=row["eps"], book_per_share=row["book"], earnings_hold=row["earnings_hold"],
                      book_hold=row["book_hold"], earnings_basis=row["earnings_basis"],
                      rolling_average=row["rolling_shares"], ttm_income=row["ttm_income"],
                      earnings_end=str(row["earnings_end"]), earnings_accession=row["accession"])
        snap = dict(schema=row["input_schema"], financial=row["financial_id"], identity=identity,
                    inputs=inputs, cutoff=stamp)
        item = adjustment(row, inputs)
        for treatment, n, data, result in bulk_methods.run(snap, item, index_quarterly.RATES, policy):
            out = result["output"] or {}
            yield (result["record"], result["financial"], index_platform.uid(result["method"]),
                   index_platform.uid(treatment, n), result["policy"],
                   row["adjustment_id"] if treatment != "reported" else None,
                   result["eligible"], result["reason"], data["eps"], data["book_per_share"],
                   out.get("value"), out.get("residual"), out.get("fade"),
                   result["assumptions"].get("years"))


def coverage(db, periods):
    roster = db.execute("SELECT count(*), count(distinct cik), count(distinct security_id) "
                        "FROM dim_security").fetchone()
    require(roster[0] > 0 and len(set(roster)) == 1, "ambiguous roster")
    stats = db.execute("""
        SELECT cutoff, count(*), count(distinct s.security_id), count(d.cik),
               count(distinct financial_id)
        FROM fact_snapshot s LEFT JOIN dim_security d USING(security_id)
        GROUP BY cutoff ORDER BY cutoff""").fetchall()
    require(stats and [str(r[0]) for r in stats] == periods and
            all(r[1:] == (roster[0],) * 4 for r in stats), "incomplete cutoff or roster")
    for field in ("quarter_filing_id", "annual_filing_id"):
        missing = db.execute(f"""
            SELECT 1 FROM fact_snapshot s JOIN dim_security d USING(security_id)
            LEFT JOIN dim_filing f ON s.{field}=f.filing_id
            WHERE s.{field} IS NOT NULL AND
            (d.cik IS DISTINCT FROM f.cik OR f.filed IS NULL OR f.filed>=s.cutoff)
            LIMIT 1""").fetchone()
        require(not missing, "unknown, wrong or late filing")
    require(not db.execute("SELECT 1 FROM fact_adjustment ANTI JOIN fact_snapshot "
                           "USING(financial_id) LIMIT 1").fetchone(), "orphan adjustment")
    return roster[0]


def through(db, periods, until):
    require(until in periods, "unknown cutoff")
    db.execute("CREATE TEMP TABLE selected AS SELECT * FROM fact_snapshot WHERE cutoff<=?",
               [until])
    db.execute("CREATE OR REPLACE TEMP VIEW fact_snapshot AS SELECT * FROM selected")
    db.execute("CREATE TEMP TABLE adjustments AS SELECT * FROM fact_adjustment "
               "SEMI JOIN selected USING(financial_id)")
    db.execute("CREATE OR REPLACE TEMP VIEW fact_adjustment AS SELECT * FROM adjustments")
    return periods[:periods.index(until) + 1]


def verify(folder, until=None):
    doc = manifest(folder)
    with duckdb.connect() as db:
        attach(db, folder / "parquet", doc["tables"], INPUTS)
        periods = doc["periods"]
        if until is not None:
            periods = through(db, periods, until)
        issuers = coverage(db, periods)
        rows = list(calculate(db))
        attach(db, folder / "parquet", doc["tables"], ["fact_valuation"])
        query = "SELECT * FROM fact_valuation"
        if until is not None:
            query += " SEMI JOIN fact_snapshot USING(financial_id)"
        reference = db.execute(query).fetchall()
        return dict(rows=len(rows), issuers=issuers, periods=periods,
                    fingerprint=check_rows(reference, rows))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("--through", help="Include snapshots up to this exact existing cutoff")
    args = parser.parse_args()
    print(json.dumps(verify(args.release, args.through)))
