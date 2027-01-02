"""Free Edition research pilot. This module never reads the local answer table."""
import json
from pathlib import Path
import re
import sys

import duckdb
from valuation import local_star
from valuation.index_claims import require
from valuation.index_screen import digest
from valuation.index_sources import encoded
import replay_platform as replay

SCHEMA = "workspace.afv_quarterly_research"
INPUTS = (*replay.INPUTS, "dim_method", "dim_scenario", "dim_metric", "dim_period",
          "fact_statement", "fact_unified_statement", "fact_signal", "fact_book_review",
          "dim_statement_document", "fact_document_line")


def check_names(names):
    require(set(names) == set(INPUTS), "unexpected financial transfer scope")


def match(expected, actual):
    require(actual == expected, "pilot verification mismatch")


def key(spec):
    return digest(encoded(spec))


def calculate(folder, spec):
    check_names(spec["tables"])
    with duckdb.connect() as db:
        replay.attach(db, folder, spec["tables"], replay.INPUTS)
        for name in set(INPUTS) - set(replay.INPUTS):
            path = folder / (name + ".parquet")
            meta = spec["tables"][name]
            require(replay.sha(path) == meta["sha256"], "financial table changed")
            view = db.read_parquet(str(path), hive_partitioning=False)
            require(view.shape[0] == meta["rows"] and view.columns == meta["columns"],
                    "financial schema or count changed")
        require(replay.coverage(db, spec["periods"]) == 500, "incomplete roster")
        rows = list(replay.calculate(db))
        fingerprint = replay.check_rows(rows, rows)
        cols = ", ".join(f"{name} {local_star.TYPES[t]}" for name, t in
                         local_star.columns("fact_valuation"))
        db.execute("CREATE TABLE fact_valuation (" + cols + ")")
        db.executemany("INSERT INTO fact_valuation VALUES (" +
                       ", ".join("?" for _ in rows[0]) + ")", rows)
        target = folder / "fact_valuation.parquet"
        db.execute("COPY fact_valuation TO ? (FORMAT PARQUET)", [str(target)])
        match(fingerprint, replay.check_rows(rows, db.read_parquet(str(target)).fetchall()))
    return dict(count=len(rows), fingerprint=fingerprint, release=key(spec),
                periods=spec["periods"], issuers=500)


def persist(spark, folder, spec, result):
    from pyspark.sql import functions as fn

    release = result["release"]
    counts = {}
    for name in (*INPUTS, "fact_valuation"):
        incoming = spark.read.parquet(str(folder / (name + ".parquet")))
        table = SCHEMA + "." + name
        tagged = incoming.withColumn("pilot_release", fn.lit(release))
        if not spark.catalog.tableExists(table):
            # The default fails on collisions. Connect rejects the errorifexists alias.
            tagged.write.format("delta").saveAsTable(table)
        elif not spark.table(table).where(fn.col("pilot_release") == release).take(1):
            tagged.write.format("delta").mode("append").saveAsTable(table)
        saved = spark.table(table).where(fn.col("pilot_release") == release).drop("pilot_release")
        require(saved.columns == incoming.columns and saved.dtypes == incoming.dtypes,
                "persisted schema mismatch")
        require(not saved.exceptAll(incoming).unionByName(incoming.exceptAll(saved)).take(1),
                "persisted row mismatch")
        counts[name] = saved.count()
        if name == "fact_valuation":
            rows = [tuple(row) for row in saved.collect()]
            match(result["fingerprint"], replay.check_rows(rows, rows))
        else:
            match(spec["tables"][name]["rows"], counts[name])
    match(result["count"], counts["fact_valuation"])
    return counts


def main():
    from pyspark.sql import SparkSession
    token, expected = sys.argv[1:]
    require(re.fullmatch("[0-9a-f]{32}", token) and re.fullmatch("[0-9a-f]{64}", expected),
            "bad pilot parameters")
    folder = Path("/Volumes/workspace/afv_quarterly_research/incoming") / token
    spec = json.loads((folder / "inputs.json").read_bytes())
    match(expected, key(spec))
    result = calculate(folder, spec)
    counts = persist(SparkSession.builder.getOrCreate(), folder, spec, result)
    with (folder / "verified.json").open("x", encoding="utf8") as file:
        json.dump(dict(result, counts=counts, token=token), file)


if __name__ == "__main__":
    main()
