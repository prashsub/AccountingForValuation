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
