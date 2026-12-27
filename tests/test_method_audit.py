"""Isolation and refusal boundaries, without publishing the private trial."""

import pytest


def test_refusal_keeps_other_method():
    from valuation.method_audit import audit

    row = {
        "methods": {
            "penman": {"eligible": False, "reason": "No scoped approval."},
            "capitalization": {"eligible": True},
        }
    }
    assert audit(None, row)["status"] == "withheld"
    assert row["methods"]["capitalization"]["eligible"]


def test_mismatched_financial_ids_cannot_bridge():
    from valuation.method_audit import audit

    row = {
        "financial": "first",
        "methods": {
            name: dict(eligible=True, financial=key)
            for name, key in [("penman", "first"), ("capitalization", "other")]
        },
    }
    with pytest.raises(ValueError, match="snapshot"):
        audit(None, row)


def test_no_approval_from_standard_policy_check():
    from valuation.method_audit import screen

    for row in (
        {"stop": "identity"},
        {"stop": "normalization"},
        {"stop": "valuation"},
        {"stop": "admission"},
        {"stop": "rights"},
    ):
        assert screen(row)["approval"] is False
        assert screen(row)["blocker"]
