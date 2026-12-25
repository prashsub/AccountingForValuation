import pytest

from valuation.ledger_market import parse_close, preceding


def test_cns_does_not_equal_settlement():
    assert preceding("2025-12-22") == "2025-12-19"
    assert preceding("2025-12-26") == "2025-12-24"
    with pytest.raises(ValueError):
        preceding("2025-12-25")
    with pytest.raises(ValueError):
        parse_close(b"", {"settlement": "2025-12-22", "session": "2025-12-22"})
