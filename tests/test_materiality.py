"""Boundary checks use the archived annual observations, in millions."""

from decimal import Decimal as D

import pytest

from valuation.materiality import envelope, precision


def test_declaration_precision_preserves_residual_and_conflict():
    events = [(v, 0) for v in (6170, 6169, 6169, 6170)]
    assert precision((24678, 0), events)["status"] == "exact"
    # A numerical interval alone cannot make the distinct equity disclosure comparable.
    check = precision((24677, 0), events)
    assert check["status"] == "rounding-compatible" and check["residual"] == "-1"
    assert precision((24677, 0), [(24678, 0)], duplicate=True)["status"] == "conflict"


def test_exposure_overlap_and_unbounded_entitlement():
    gap = D(24678 - 24677)
    one = (["declaration"], -gap, gap)
    assert envelope([one]) == ["-1", "1"]
    assert envelope([one, (["settlement"], None, None)]) is None
    with pytest.raises(ValueError, match="overlap"):
        envelope([one, one])
