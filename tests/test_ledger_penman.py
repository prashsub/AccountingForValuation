import pytest

from valuation.ledger_penman import forward


def test_financial_only_and_explicit_policy():
    with pytest.raises(ValueError):
        forward({"schema": "statements-1", "status": "partial"}, {})
    with pytest.raises(ValueError):
        forward({"schema": "statements-1", "status": "reconciled", "price": None}, {})
    with pytest.raises(ValueError):
        forward({"schema": "statements-1", "status": "reconciled"}, {"version": "unknown"})
