"""Measurement controls. No invented issuers or estimates."""

import pytest

from valuation.field_audit import totals


def test_field_totals_keep_missing_states_and_reject_duplicate_use():
    states = "absent nil zero inapplicable conflict restricted unsupported".split()
    records = [dict(use="statement", field=s, status=s, verified=False) for s in states]
    out = totals([records])
    assert out["statement"]["required"] == 6
    assert out["statement"]["verified"] == 0
    assert set(out["statement"]["states"]) == set(states)
    with pytest.raises(ValueError):
        totals([records + records])
    assert totals([records, records])["statement"]["required"] == 12
