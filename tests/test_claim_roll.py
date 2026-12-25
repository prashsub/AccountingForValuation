"""No inferred capital terms, rounding allowances or automatic authorizations."""

import pytest


def test_eps_resolution_from_original_facts_only():
    from valuation.claim_roll import radius

    assert radius([{"decimals": "INF"}]) == 0
    for missing in ([], [{}], [{"decimals": None}], [{"decimals": "unknown"}]):
        with pytest.raises(ValueError):
            radius(missing)


def test_missing_columns_are_not_zero():
    from valuation.claim_roll import columns

    with pytest.raises(ValueError):
        columns(dict(equity_columns=[]))


def test_missing_claim_or_changed_evidence_stops_approval():
    from valuation.claim_roll import bind
    from valuation.history import digest

    scope = dict(security="dated common")
    rule = dict(
        active=True,
        review="assisted",
        security=scope["security"],
        treatment="combined-capital",
        since="2025-12-19",
        through="2025-12-19",
        reason="column scope",
        exclusions="other claims",
        invalidate="revision",
        rollback="withdraw",
        evidence=["original"],
        presentation="debit-other",
    )
    rule["id"] = digest(rule)
    bind(rule, scope, "2025-12-19", ["original"])
    for other, at, keys in [
        (scope, "2025-12-19", ["replacement"]),
        (scope, "2025-12-20", ["original"]),
        (dict(security="different"), "2025-12-19", ["original"]),
    ]:
        with pytest.raises(ValueError):
            bind(rule, other, at, keys)
