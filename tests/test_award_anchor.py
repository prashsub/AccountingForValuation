"""Actual dividend timelines and eligibility boundaries."""

import pytest

from valuation.award_anchor import detached, funding, replacement


def test_ex_date_paid_by_session():
    event = dict(
        declared="2026-11-16",
        ex="2026-12-04",
        record="2026-12-04",
        payment="2026-12-18",
        amount=0.945,
    )
    assert detached(event, "2026-09-30", "2026-12-18", 0.1) == 0.945
    with pytest.raises(ValueError):
        detached(event, "2026-09-30", "2026-12-03", 0.1)
    with pytest.raises(ValueError):
        detached(event, "2026-12-04", "2026-12-18", 0.1)


def test_positive_program_volume_required():
    current = dict(debit=1600000000, bought=7065000)
    assert replacement(current, 1445000) == 1600000000 * 1445000 / 7065000
    for missing in ({}, dict(current, bought=0)):
        with pytest.raises(ValueError):
            replacement(missing, 1445000)


def test_insufficient_cash_before_award_replacement():
    with pytest.raises(ValueError):
        funding(6897000000, 4817000000, 4949000000, 940000000 * 7 / 5)
