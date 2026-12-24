"""Structural regressions from the 2024 and 2025 treasury share presentations."""

from types import SimpleNamespace

import pytest

from valuation.annual_adapter import TREASURY, X, component, reviewed_basis
from valuation.annual_feed import admission
from valuation.assessment import recovery
from valuation.context_evidence import ATTRIBUTION, attributed_income


def test_treasury_component_preserves_axes():
    ns = "{http://fasb.org/us-gaap/2025}"
    axis = (X + "segment", ns + "StatementEquityComponentsAxis", ns + TREASURY)
    ctx = dict(scope="dimensional", axes=[axis])
    assert component(dict(scope="undimensioned", axes=[]), ns) == ""
    assert component(ctx, ns) == TREASURY
    assert component(ctx, "{http://fasb.org/us-gaap/2024}") is None
    assert component(dict(ctx, axes=[axis, axis]), ns) is None
    assert component(dict(ctx, scope="unknown"), ns) is None


def test_no_inferred_split_from_balanced_share_roll():
    assert reviewed_basis(None, {}, "2024-01-01", "2025-12-19") is None
    with pytest.raises(ValueError):
        reviewed_basis({}, {}, "2024-01-01", "2025-12-19")


@pytest.mark.parametrize(
    ("issue", "reason", "explanation"),
    [
        ("common_income", "claim", "Common earnings differ"),
        ("note_less_declared", "conflict", "Dividend disclosures disagree"),
    ],
)
def test_real_disclosure_blockers_survive_review(issue, reason, explanation):
    trace = dict(
        version="annual-inventory-1",
        proof={"source": "redacted"},
        review={"source": "redacted"},
        issues={issue: "private reference"},
        missing=["payable"],
    )
    doc = dict(normalization=trace)
    with pytest.raises(ValueError, match=reason):
        admission(doc)
    message = recovery(SimpleNamespace(audit={"source": doc}), reason)
    assert explanation in message and "distribution liability" in message
    assert "private reference" not in message


def test_attribution_rejects_incomplete_or_mixed_vintages():
    # Redacted metadata from two annual filings. Reject before reading any money.
    original = ("{http://fasb.org/us-gaap/2024", "2024-01-01", None)
    later = ("{http://fasb.org/us-gaap/2025", "2025-01-01", None)
    for tag in ATTRIBUTION:
        seen = dict.fromkeys(ATTRIBUTION, original)
        del seen[tag]
        assert not attributed_income(seen)
        seen[tag] = later
        assert not attributed_income(seen)
