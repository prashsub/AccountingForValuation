"""Pricing, settlement and capitalization controls from the October offering."""

from datetime import date
from decimal import Decimal as D

import pytest

from valuation.financing import elapsed, floating_index, reconcile


def test_settlement_to_close_excludes_pre_issue_stub():
    start = date.fromisoformat("2026-11-04")
    cutoff = date.fromisoformat("2026-12-18")
    assert elapsed(start, cutoff) == (44, 44)
    assert elapsed(start, date.fromisoformat("2028-11-03")) == (719, 730)
    with pytest.raises(ValueError):
        elapsed(cutoff, start)


def test_net_proceeds_match_debt_not_common():
    terms = (25000, D("24911.915"), D("34.7"), 35481, 60358, 470509, 470509)
    assert reconcile(*terms) == D("24877.215")
    with pytest.raises(ValueError):
        reconcile(*terms[:4], terms[0] + terms[3], *terms[5:])


def test_float_needs_an_observed_index_or_explicit_scenario():
    with pytest.raises(ValueError):
        floating_index(None, None, None)
