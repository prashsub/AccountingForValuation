import pytest

from valuation.ledger_facts import extract, numeric


def test_unverified_markup_and_unsupported_transforms_refuse():
    with pytest.raises(ValueError):
        extract(b"<!ENTITY", {})
    for fmt in ("unknown", "ixt:num-comma-decimal"):
        with pytest.raises(ValueError):
            numeric("", fmt, None, "0")


def test_stage_missing_history_preserves_gaps():
    from valuation.ledger_transform import choose, reconcile_periods

    assert choose([]) == {}
    result = reconcile_periods({}, {}, "2025-12-19", [])
    assert result["issues"][0]["reason"] == "missing_original"
    assert "trailing" not in result


def test_decision_does_not_travel_after_expiry():
    from valuation.history import digest
    from valuation.ledger_transform import review

    rule = dict(
        security="first",
        review="assisted",
        active=True,
        since="2025-12-19",
        through="2025-12-19",
        reason="check",
        evidence=["source"],
        exclusions="other periods",
        invalidate="change",
        rollback="withdraw",
    )
    rule["id"] = digest(rule)
    assert review(rule, {"security": "first"}, "2025-12-19")
    assert not review(rule, {"security": "first"}, "2025-12-20")
    assert not review(rule, {"security": "other"}, "2025-12-19")
    assert not review(dict(rule, evidence=["changed"]), {"security": "first"}, "2025-12-19")
