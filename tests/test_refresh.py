"""Fiscal dates and availability boundaries observed in the development set."""

import pytest

from valuation.discovery import select


def test_latest_as_of_weekly_comparative():
    docs = [
        dict(form="10-K", end="2024-09-01", available="2024-10-10", accepted=True),
        dict(form="10-Q", end="2024-11-24", available="2024-12-20", accepted=True),
        dict(form="10-K", end="2025-08-31", available="2025-10-09", accepted=True),
        dict(form="10-Q", end="2025-11-23", available="2025-12-18", accepted=True),
    ]
    assert select(docs, "2025-12-17", "weeks")["interim"] is None
    scope = select(docs, "2025-12-18", "weeks")
    assert scope["like"]["end"] == "2024-11-24"
    assert scope == select(docs, "2025-12-19", "weeks")
    assert scope["interim"]["end"] == "2025-11-23"
    with pytest.raises(ValueError):
        select(docs, "2025-12-19", "calendar")
    with pytest.raises(ValueError):
        select(docs + docs[-1:], "2025-12-19", "weeks")


def test_amendment_becomes_blocking_only_on_availability():
    rows = [
        dict(form="10-K", end="2020-12-31", accepted=True, available="2021-02-23"),
        dict(form="10-K", end="2021-12-31", accepted=True, available="2022-02-16"),
    ]
    # Mutate only the eligibility boundary. No financial examples.
    amended = dict(rows[-1], form="10-K/A", available="2022-03-30")
    assert select(rows + [amended], "2022-02-28", "calendar") == select(
        rows, "2022-02-28", "calendar"
    )
    with pytest.raises(ValueError, match="amendments"):
        select(rows + [amended], "2022-03-30", "calendar")


def test_trailing_parent_net_after_minority():
    from valuation.refresh_facts import reconcile

    actual = dict(
        assets=106843, liabilities=85361, total=21482, minority=-1, profit=9427, outside=-2
    )
    amounts = reconcile(actual)
    assert amounts["parent"] == 21483 and amounts["income"] == 9429
    assert "income" not in actual
    with pytest.raises(ValueError):
        reconcile(dict(actual, income=9427))
    assert "parent" not in reconcile(dict(assets=199210, liabilities=117666, total=81544))
