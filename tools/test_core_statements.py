"""Structural tests. Full origin checks require the private retained originals."""

import pytest

from valuation.financial_platform import CORE
from valuation.statement_audit import counts, field_status, scope_matches


def test_each_statement_needs_every_required_period_and_field():
    complete = {k: {name: "verified" for name in names} for k, names in CORE.items()}
    slots = ("annual", "prior", "current")
    periods = dict.fromkeys(slots, complete)
    assert all(x["complete"] for x in counts(periods, slots, CORE).values())
    assert not any(x["complete"] for x in counts({"annual": complete}, slots, CORE).values())
    periods["current"] = dict(complete, balance=dict(complete["balance"], liabilities="absent"))
    result = counts(periods, slots, CORE)
    assert result["income"]["complete"] and result["cash"]["complete"]
    assert not result["balance"]["complete"]
    assert result["balance"]["reasons"] == {"absent": 1}


def test_incompatible_reporting_contexts_never_score():
    c = dict(entity="issuer", scope="undimensioned", start="start", end="end", instant=None)
    assert scope_matches(c, "issuer", "start", "end")
    assert not scope_matches(c, "issuer", None, "end")
    for change in (dict(entity="other"), dict(scope="unknown"), dict(end="earlier")):
        assert not scope_matches(dict(c, **change), "issuer", "start", "end")


@pytest.mark.parametrize(
    "reason", ["competing contexts", "standardization unavailable", "no supported fact locator"]
)
def test_reported_line_cannot_clear_a_gap(reason):
    assert field_status({"gap": reason}, None, None, None) == reason
    assert field_status(None, None, None, None) == "absent"


def test_original_and_stored_axes_are_compared_in_their_persisted_form():
    from valuation.statement_audit import same_context

    extracted = dict(axes=[("segment", "axis", "member")])
    stored = dict(axes=[["segment", "axis", "member"]])
    assert same_context(extracted, stored)
    assert not same_context(extracted, dict(axes=[["segment", "axis", "other"]]))
    assert not same_context(extracted, dict(axes=[]))
    assert not same_context(extracted, dict(stored, extra="unreviewed"))
