import pytest

from valuation.financial_reader import reopen


def test_no_financial_reader_fallback(tmp_path):
    from valuation.financial_store import Archive

    db = Archive(tmp_path, tmp_path / "absent")
    with pytest.raises(ValueError):
        reopen(db, "../report", "2025-12-19")
    with pytest.raises(FileNotFoundError):
        reopen(db, "0" * 64, "2025-12-19")
