import sys
from unittest.mock import MagicMock, call

import pytest
import pilot_job as job


def test_market_data_and_local_answers_are_excluded():
    for name in ("fact_price", "fact_comparison", "fact_change", "fact_book_case", "fact_valuation"):
        with pytest.raises(ValueError):
            job.check_names(set(job.INPUTS) | {name})
    with pytest.raises(ValueError):
        job.check_names(set(job.INPUTS) - {"fact_snapshot"})


def test_probe_rejects_a_success_for_another_run():
    expected = {"token": "a", "count": 9060}
    with pytest.raises(ValueError):
        job.match(expected, dict(expected, token="b"))
    with pytest.raises(ValueError):
        job.match(expected, dict(expected, count=9059))
    job.match(expected, dict(expected))


@pytest.mark.parametrize("exists,present,expected_mode", [
    (False, False, "create"),
    (True, False, "append"),
    (True, True, None),
])
def test_connect_delta_writes_preserve_history(tmp_path, monkeypatch, exists, present, expected_mode):
    # Exercise the adapter without requiring Spark for local valuation.
    monkeypatch.setitem(sys.modules, "pyspark.sql", MagicMock())
    spark = MagicMock()
    spark.catalog.tableExists.return_value = exists
    incoming = spark.read.parquet.return_value
    writer = incoming.withColumn.return_value.write
    writer.format.return_value = writer
    writer.mode.return_value = writer
    selected = spark.table.return_value.where.return_value
    selected.take.return_value = [("record",)] if present else []
    saved = selected.drop.return_value
    saved.columns, saved.dtypes = incoming.columns, incoming.dtypes
    saved.exceptAll.return_value.unionByName.return_value.take.return_value = []
    rows = [("record",)]
    saved.count.return_value = len(rows)
    saved.collect.return_value = rows
    spec = {"tables": {n: {"rows": len(rows)} for n in job.INPUTS}}
    result = dict(release="release", count=len(rows), fingerprint=job.replay.check_rows(rows, rows))

    names = (*job.INPUTS, "fact_valuation")
    assert job.persist(spark, tmp_path, spec, result) == dict.fromkeys(names, len(rows))
    writes = []
    for name in names:
        if expected_mode:
            writes.append(call.format("delta"))
            if expected_mode == "append":
                writes.append(call.mode("append"))
            writes.append(call.saveAsTable(job.SCHEMA + "." + name))
    assert writer.method_calls == writes
    assert saved.exceptAll.call_count == incoming.exceptAll.call_count == len(names)
