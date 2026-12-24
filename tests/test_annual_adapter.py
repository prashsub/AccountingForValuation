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


def test_incomplete_scope_review_is_not_a_claim():
    trace = dict(
        version="annual-inventory-1",
        proof={"source": "redacted"},
        review={"source": "redacted"},
        issues={},
        missing=[],
    )
    with pytest.raises(ValueError, match="context"):
        admission(dict(normalization=trace))


def test_all_required_fields_have_individual_recovery():
    from valuation.annual_adapter import DIRECT

    required = set(DIRECT) | set(
        "opening opening_shares shares issued_shares repurchased_shares minority split oci issues dividends buybacks direct lease_inside lease_outside scope_review".split()
    )

    def message(field):
        trace = dict(version="annual-inventory-1", issues={}, missing=[field])
        return recovery(SimpleNamespace(audit={"source": {"normalization": trace}}), "missing")

    instructions = {message(f) for f in required}
    assert len(instructions) == len(required)
    assert message("unknown") not in instructions
    assert "total equity" in message("total_equity")
    for field in ("lease_inside", "lease_outside"):
        assert "lease" in message(field)


def test_common_role_requires_basic_reference_and_separate_denominator():
    from valuation.annual_notes import common_formula

    role = "net income available for common shareholders (a)"
    basic, diluted = "basic (a/b)", "diluted (a/c)"
    assert common_formula(role, basic, diluted)
    assert not common_formula("net income", basic, diluted)
    assert not common_formula(role, diluted, basic)
    assert not common_formula(role, basic, basic)


def test_basic_and_diluted_measures_remain_separate():
    from valuation.annual_notes import BASIC, COMMON, DEPS, DILUTED, EPS, PART, measure

    assert BASIC != DILUTED and EPS != DEPS
    assert measure(BASIC) == measure(DILUTED)
    assert measure(PART) == measure(COMMON)
    assert measure(COMMON) != measure(BASIC) != measure(EPS)


def test_annual_precision_checks_exact_against_reported_counts():
    from decimal import Decimal

    from valuation.annual_anchor import precision_equal

    # Treasury purchases, 0000018230-25-000008 and 0000018230-26-000008.
    earlier, later = map(Decimal, ("23417282", "14078415"))
    for exact, stated in ((earlier, Decimal("23.4e6")), (later, Decimal("14.1e6"))):
        assert precision_equal(exact, stated, "-5")
        assert not precision_equal(exact, stated, "INF")
        assert not precision_equal(exact, stated, "-4")
    assert not precision_equal(earlier, Decimal("14.1e6"), "-5")


def test_annual_ownership_preflight_excludes_market_inputs():
    import pytest

    from valuation.earnings import research

    with pytest.raises(ValueError, match="without prices"):
        research(None, None, None, None, None, market=object(), portable=True, annual_anchors=True)


def test_annual_control_is_printable_in_redirected_windows_output():
    from valuation.annual_anchor import describe

    report = dict(
        date="2024-12-31",
        available="2025-02-22",
        accession="0000093410-25-000009",
        shares=dict(
            opening="1865647804", issued="3809078", purchased="100444608", closing="1769012274"
        ),
        gaps=[],
    )
    assert b"1769012274" in describe(report).encode("cp1252")
