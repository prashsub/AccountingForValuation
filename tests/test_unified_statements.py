"""Statement routing and refusal semantics, without invented financial observations."""
import pytest

from valuation.unified_statements import resolve, unique_periods, status


def test_unified_gap_requires_specific_disclosure_review():
    assert resolve("absent", None, "undisclosed", None) == (None, "undisclosed")
    assert resolve("absent", None, "missing", None) == (None, "absent")
    assert resolve("conflict", None, "undisclosed", None) == (None, "conflict")
    assert resolve("annual selection withheld", None, "reported", 0) == (
        None, "annual selection withheld")
    assert resolve(None, 0, "missing", None) == (0, "reported")
    assert resolve("absent", None, "reported", 0) == (0, "supplemented")


def test_contradictory_sources_stay_visible():
    assert resolve(None, 0, "undisclosed", None) == (None, "source conflict")
    assert resolve(None, 0, "conflict", None) == (None, "source conflict")


def test_duplicate_statement_package_rejected():
    p = dict(cik="0000000001", accession="filing", start="2025-01-01", end="2025-12-31")
    with pytest.raises(ValueError, match="duplicate"):
        unique_periods([p, p])


def test_unified_method_gaps_and_holds_are_independent():
    assert status("eps,book_per_share", 0, None, "review") == ("book_per_share", "review")
    assert status("eps", 0, None, None) == ("", None)
    assert status("eps", None, None, "missing eps") == ("eps", None)


@pytest.mark.parametrize("enabled", [False, True])
def test_platform_routes_optional_statement_config(monkeypatch, enabled):
    from pathlib import Path
    from valuation import index_platform

    calls = []
    monkeypatch.setattr(index_platform, "build", lambda *a, **opts: calls.append(opts))
    extra = ["--statements", "manifest.json"] if enabled else []
    monkeypatch.setattr("sys.argv", ["platform", "--config", "periods.json", "--out", "runs", *extra])
    index_platform.main()
    assert calls[0]["statements_config"] == (Path("manifest.json") if enabled else None)


def test_different_release_inputs_or_changed_baseline_rejected():
    from valuation.coverage_delta import paired
    from valuation.unified_statements import VERSION

    old = dict(book_review="book", quarterly="q", tables={"baseline": "original"})
    new = dict(old, statements=dict(version=VERSION), tables=dict(old["tables"], extra="new"))
    paired(old, new)
    with pytest.raises(ValueError, match="inputs"):
        paired(old, dict(new, quarterly="later"))
    with pytest.raises(ValueError, match="tables"):
        paired(old, dict(new, tables={"baseline": "different"}))


def test_missing_original_common_income_requires_abstention():
    from valuation.annual_sensitivity import warning
    from unittest.mock import patch

    row = dict(start_date="2025-01-01", earnings_end="2025-12-31", cutoff="2026-12-30",
               accession="pinned", filed="2026-02-15", income=None, average=None)
    with patch("valuation.annual_sensitivity.index_valuation.points", return_value={}):
        assert warning({}, row) == "annual source mismatch"


def test_preferred_and_participating_claims_are_not_common():
    from valuation.annual_sensitivity import allocation_tag

    assert allocation_tag("PreferredStockSharesOutstanding")
    assert allocation_tag("RedeemablePreferredStockCarryingAmount")
    assert allocation_tag("UndistributedEarningsLossAllocatedToParticipatingSecuritiesBasic")
    assert not allocation_tag("PreferredStockSharesAuthorized")
    assert not allocation_tag("CommonStockSharesOutstanding")


def test_document_join_matches_both_dates_and_cutoff():
    import duckdb
    from valuation.unified_statements import combine

    with duckdb.connect() as db:
        db.execute("""
            CREATE TABLE dim_filing AS SELECT 'f' filing_id,'c' cik,'a' accession,
                '6-K' form,DATE '2026-11-01' filed;
            CREATE TABLE dim_metric AS SELECT 'operating_income' metric,'operating' measure,'USD' unit;
            CREATE TABLE dim_period AS SELECT 'p' period_id,DATE '2026-07-01' start_date,
                DATE '2026-09-30' end_date;
            CREATE TABLE fact_statement AS SELECT 'l' line_id,'s' financial_id,'f' filing_id,
                'p' period_id,'quarter' slot,'operating_income' metric,
                NULL::DECIMAL(38,10) amount,'absent' missing_reason;
            CREATE TABLE dim_security AS SELECT 'sec' security_id,'c' cik;
            CREATE TABLE fact_snapshot AS SELECT * FROM (VALUES
                ('s','sec',DATE '2026-12-30'),('early','sec',DATE '2026-11-01'))
                t(financial_id,security_id,cutoff);
            CREATE TABLE dim_statement_document AS SELECT 'd' document_id,'c' cik,'a' accession,
                '6-K' form,DATE '2026-11-01' filed,DATE '2026-11-02' available,
                DATE '2026-09-30' period_end;
            CREATE TABLE fact_document_line AS SELECT 'd' document_id,'operating' measure,
                'USD' unit,DATE '2026-01-01' start_date,NULL::DECIMAL(38,10) amount,
                'undisclosed' state;
        """)
        combine(db)
        assert db.execute("""SELECT financial_id,slot,state FROM fact_unified_statement
                             ORDER BY slot""").fetchall() == [
            ("s", "document", "undisclosed"), ("s", "quarter", "absent")]
