import pytest

from valuation.financial_reader import reopen


def test_no_financial_reader_fallback(tmp_path):
    from valuation.financial_store import Archive

    db = Archive(tmp_path, tmp_path / "absent")
    with pytest.raises(ValueError):
        reopen(db, "../report", "2025-12-19")
    with pytest.raises(FileNotFoundError):
        reopen(db, "0" * 64, "2025-12-19")


def test_presentation_does_not_trust_a_stale_result(tmp_path):
    from valuation.financial_store import Archive
    from valuation.ledger_view import view

    db = Archive(tmp_path, tmp_path / "absent")
    request = dict(input="", cutoff="2025-12-19", issues=[], financial="0" * 64, estimate="1" * 64)
    r = view(db, request)
    assert "model" not in r and "market" not in r and r["issues"][0]["reason"] == "integrity"
