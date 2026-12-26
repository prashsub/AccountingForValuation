"""Failure boundaries for opt-in treasury and deferred-unit intake."""

import pytest

from valuation.deferred_units import amendment, check_counts
from valuation.operating_estimate import match


def test_economic_claim_requires_named_review():
    assert match("deferred-units", "net-delivery")
    assert not match("employee-plan", "net-delivery")
    assert not match("deferred-units", "treasury-proxy")


def test_guidance_scope_excludes_financial_amendments():
    doc = dict(
        form="8-K/A",
        items="2.02,9.01",
        original_candidates=["prior"],
        end="2024-10-31",
        available="2024-11-01",
    )
    original = dict(doc, form="8-K", acc="prior")
    assert (
        amendment(doc, [original], "2025-09-30", "outlook-only: reviewed updated outlook")
        == "prior"
    )
    for change in (
        dict(items="4.02,9.01"),
        dict(form="10-Q/A"),
        dict(original_candidates=[]),
        dict(original_candidates=["prior", "other"]),
    ):
        with pytest.raises(ValueError):
            amendment(dict(doc, **change), [original], "2025-09-30", "outlook-only: reviewed")
    for reason in ("", "outlook-only:", "earnings restatement"):
        with pytest.raises(ValueError):
            amendment(doc, [original], "2025-09-30", reason)


def test_no_precision_inferred_for_shares():
    with pytest.raises((KeyError, ValueError)):
        check_counts({}, {})
