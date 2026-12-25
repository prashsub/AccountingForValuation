from datetime import date

import pytest

from valuation.local_study import study


def test_unavailable_capital_review_isolated(tmp_path):
    bank = dict(input="DEMO", cutoff="2025-12-19", review={"classification": {"route": "bank"}})
    other = dict(input="OTHER", cutoff=bank["cutoff"], status="unresolved")
    report, _ = study([bank, other], {"capital": str(tmp_path / "missing")}, [bank["cutoff"]])
    assert bank["status"] == "withheld" and "capital_gap" in bank
    assert "capital_gap" not in other
    assert not report["coverage"][bank["cutoff"]]["anchors"]


def test_schedule_excludes_future_and_expired_periods():
    from valuation.capital_review import schedule

    assert schedule(date(2025, 10, 1)).page == 4
    assert schedule(date(2026, 12, 18)).page == 3
    for at in (date(2025, 9, 30), date(2026, 1, 1), date(2027, 1, 1)):
        with pytest.raises(ValueError):
            schedule(at)


def test_missing_surcharge_is_not_zero():
    from valuation.capital_review import components

    with pytest.raises(ValueError):
        components(["", "", "", ""])
