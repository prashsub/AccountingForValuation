import pytest

from valuation.ledger_penman import forward


def test_financial_only_and_explicit_policy():
    with pytest.raises(ValueError):
        forward({"schema": "statements-1", "status": "partial"}, {})
    with pytest.raises(ValueError):
        forward({"schema": "statements-1", "status": "reconciled", "price": None}, {})
    with pytest.raises(ValueError):
        forward({"schema": "statements-1", "status": "reconciled"}, {"version": "unknown"})


def test_combined_path_rejects_incomplete_program_evidence():
    from valuation.operating_estimate import program

    for absent in ([], [{"concept": "unidentified"}]):
        with pytest.raises(ValueError):
            program(absent)


def test_controller_refuses_mismatched_claim_and_treatment():
    from valuation.operating_estimate import match

    assert match("combined-capital", "combined-replacement")
    assert not match("combined-capital", "treasury-proxy")
    assert not match(None, "combined-replacement")
    assert not match("unsupported", "treasury-proxy")
    assert match(None, "treasury-proxy")
