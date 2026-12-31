import runpy
from pathlib import Path

import duckdb
import pytest

replay = runpy.run_path(str(Path(__file__).with_name("replay_platform.py")))


def test_mismatch_cannot_be_hidden_by_a_matching_row_count():
    with pytest.raises(ValueError, match="mismatch"):
        replay["check_rows"]([("a", None), ("b", 1)], [("a", 0), ("b", 1)])
    with pytest.raises(ValueError, match="duplicate"):
        replay["check_rows"]([("a", None)], [("a", None)] * 2)


def test_order_independent_but_refusals_are_exact():
    rows = [("a", None, "held"), ("b", 1.2, None)]
    assert replay["check_rows"](rows, rows) == replay["check_rows"](rows, reversed(rows))
    for bad in (rows[:1], [("a", None, "other"), rows[1]], [], [("c", None, "held"), rows[1]]):
        with pytest.raises(ValueError, match="mismatch"):
            replay["check_rows"](rows, bad)


def test_unmatched_review_is_rejected():
    row = dict(adjustment_id="invalid", ttm_income=20, deduction_usd=1, cik="A",
               accession="sample", earnings_end="2026-09-30", treatment="net",
               description="test", source_url="example")
    with pytest.raises(ValueError, match="unmatched"):
        replay["adjustment"](row, {})
    with pytest.raises(ValueError, match="nonintegral"):
        replay["adjustment"](dict(row, deduction_usd=0.1), {})


def test_incomplete_quarter_and_future_filing_are_rejected():
    with duckdb.connect() as db:
        db.execute("create table dim_security as select 'a' security_id, '1' cik")
        db.execute("""create table fact_snapshot as select 'a' security_id, 'f' financial_id,
                   date '2026-09-30' cutoff, 'q' quarter_filing_id, null::varchar annual_filing_id""")
        db.execute("""create table dim_filing as select 'q' filing_id, '1' cik,
                   date '2026-09-28' filed""")
        db.execute("create table fact_adjustment(financial_id varchar)")
        dates = ["2026-09-30"]
        assert replay["coverage"](db, dates) == 1
        with pytest.raises(ValueError, match="incomplete"):
            replay["coverage"](db, dates + ["2026-12-30"])
        db.execute("update dim_filing set filed='2026-09-30'")
        with pytest.raises(ValueError, match="late filing"):
            replay["coverage"](db, dates)


def test_modified_table_fails_before_loading(tmp_path):
    (tmp_path / "fact_snapshot.parquet").write_bytes(b"partial")
    with duckdb.connect() as db, pytest.raises(ValueError, match="hash mismatch"):
        replay["attach"](db, tmp_path, {"fact_snapshot": {"sha256": "old"}}, ["fact_snapshot"])


def test_cutoff_also_excludes_later_adjustments():
    with duckdb.connect() as db:
        db.execute("""CREATE VIEW fact_snapshot AS SELECT * FROM
                   (VALUES ('a', DATE '2026-09-30'), ('b', DATE '2026-12-30'))
                   AS data(financial_id, cutoff)""")
        db.execute("CREATE VIEW fact_adjustment AS SELECT 'b' financial_id")
        periods = ["2026-09-30", "2026-12-30"]
        with pytest.raises(ValueError, match="unknown cutoff"):
            replay["through"](db, periods, "2026-11-01")
        assert replay["through"](db, periods, periods[0]) == periods[:1]
        assert db.execute("SELECT financial_id FROM fact_snapshot").fetchall() == [("a",)]
        assert not db.execute("SELECT * FROM fact_adjustment").fetchall()
