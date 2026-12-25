"""Calendar and permission boundaries. Statement bodies stay in the private trial."""

import pytest

from valuation.filing_leads import classify, timeline


def test_timestamp_fallback_never_becomes_verified():
    assert classify("sgml", "utc")
    assert not classify("sgml", "unresolved")
    for label in (
        "live_file_inferred",
        "provisional_live_file_inferred",
        "unresolved_raw_as_eastern",
        None,
        "",
    ):
        assert not classify(label, "utc")


def test_historical_calendar_retains_unverified_amendment():
    # Existing availability boundary in test_refresh. No assertion about filing contents.
    amendment = dict(form="10-K/A", filed="2022-03-29", available=None, end="2021-12-31")
    assert not timeline([amendment], "2022-03-29")["leads"]
    result = timeline([amendment], "2022-03-30")
    assert result["amendments"] == result["unconfirmed"] == 1
    assert result["leads"] == [amendment]
    assert not result["reports"]
    with pytest.raises(ValueError):
        timeline([dict(amendment, available="2022-03-29")], "2022-03-30")


def test_untrusted_archive_refused_before_read(tmp_path):
    from valuation.filing_leads import verify

    (tmp_path / "manifest.json").write_text("{}")
    with pytest.raises(ValueError):
        verify(tmp_path)


def test_missing_catalog_keeps_study_available(tmp_path):
    from valuation.local_list import entries, resolve
    from valuation.local_study import study

    at = "2025-12-19"
    rows = resolve(entries("DEMO"), [], at)
    result, _ = study(rows, {"catalog": str(tmp_path / "missing")}, [at])
    assert result["rows"][0]["catalog_gap"]
    assert result["coverage"][at]["anchors"] == 0
