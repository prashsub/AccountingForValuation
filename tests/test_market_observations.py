"""Public filing references only. No prices or generated financial examples."""

import pytest

from valuation.market_observations import import_bulk, reference


def test_joint_filers_are_not_independent_quotes():
    root = "https://www.sec.gov/Archives/edgar/data/"
    path = "/000183988225072381/ms12566_424b2-42610.htm"
    first, second = [reference(root + cik + path) for cik in ("895421", "1666268")]
    assert first[0] != second[0] and first[1] == second[1]


def test_missing_attempts_not_counted_as_coverage(tmp_path):
    with pytest.raises(ValueError, match="missing attempts"):
        import_bulk([], {"MSFT": "0000789019"}, ["2025-12-19", "2026-12-18"], tmp_path)
