"""Structural intake checks. Financial runs use private originals."""

import pytest

from valuation.component_bridge import contiguous, precise


def test_duplicate_precision_does_not_resolve_different_concepts_or_disjoint_values():
    exact = dict(concept="x", value="1254", decimals="0")
    coarse = dict(exact, value="1300", decimals="-2")
    assert precise([coarse, exact]) == 1254
    assert precise([exact, coarse]) == 1254
    for bad in (
        dict(coarse, value="1100"),
        dict(coarse, concept="y"),
        dict(coarse, decimals=None),
        dict(exact, value="1255"),
    ):
        with pytest.raises(ValueError):
            precise([exact, bad])


def test_column_aggregation_rejects_holes_and_overlaps():
    q1 = ("2024-01-01", "2024-03-31")
    q2 = ("2024-04-01", "2024-06-30")
    assert contiguous([q1, q2], q1[0], q2[1])
    for rows in ([q1], [q2], [q1, q1, q2], [q1, (q1[1], q2[1])], [(q1[0], q2[1]), q2]):
        assert not contiguous(rows, q1[0], q2[1])


@pytest.mark.parametrize(
    "form,verified,review",
    [("8-K/A", True, True), ("8-K", False, True), ("8-K", True, False), ("8-K/A", False, False)],
)
def test_selected_event_never_drops_without_review(form, verified, review):
    from valuation.ledger_transform import event_gaps

    doc = dict(form=form, acc="notice", original_candidates=["original"])
    row = dict(
        report=doc,
        requested=True,
        sources={"index": "evidence"},
        state="verified" if verified else "missing",
    )
    gaps = event_gaps([row], {"notice"}, scoped=review)
    assert gaps and "notice" in gaps[0]["scope"]
    assert "evidence" in gaps[0]["evidence"]
    if form == "8-K/A":
        assert "original" in gaps[0]["evidence"]
    elif verified:
        assert not event_gaps([row], {"notice"}, scoped=True)
    row["requested"] = False
    assert event_gaps([row], {"notice"}, scoped=True)


def test_precision_diagnostic_keeps_all_bounds_without_choosing_a_value():
    from valuation.statement_audit import precision_bounds

    # Same observations as the component control above, tested without adjudication.
    fine = dict(value="1254", decimals="0")
    coarse = dict(value="1300", decimals="-2")
    expected = dict(relation="overlap", lower="1253.5", upper="1254.5")
    assert precision_bounds([fine, coarse]) == expected
    assert precision_bounds([coarse, fine]) == expected
    assert precision_bounds([fine, fine])["relation"] == "identical"
    for amount, relation in [("1255", "boundary"), ("1100", "disjoint")]:
        assert precision_bounds([fine, dict(fine, value=amount)])["relation"] == relation
    assert precision_bounds([dict(fine, decimals="INF"), coarse])["relation"] == "exact point"
    for bad in [dict(fine, decimals=None), dict(fine, value="NaN")]:
        with pytest.raises(ValueError):
            precision_bounds([fine, bad])
    with pytest.raises(ValueError):
        precision_bounds([fine])
    assert precision_bounds([fine, coarse]) == expected
