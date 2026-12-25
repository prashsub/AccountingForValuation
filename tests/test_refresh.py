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


def test_signed_pattern_requires_both_roles_and_reverses():
    from valuation.interventions import signed_parent

    v = dict(profit=9427, outside=-2)
    assert signed_parent(v)["after"] == 9429
    assert signed_parent(v, disabled=True)["after"] is None
    assert signed_parent(dict(profit=9427))["state"] == "rejected"
    assert signed_parent(dict(profit=2329, outside=1, income=2328))["state"] == "confirmed"
    with pytest.raises(ValueError):
        signed_parent(dict(v, income=9427))


def test_detached_cash_timing():
    from valuation.treasury_bridge import entitlement

    event = dict(
        declared="2025-11-18",
        record="2025-12-05",
        ex="2025-12-05",
        payment="2025-12-30",
        amount=1.38,
    )
    assert entitlement(event, "2025-09-30", "2025-12-19", 0.1) * 1.1 ** (11 / 365) == pytest.approx(
        1.38
    )
    with pytest.raises(ValueError):
        entitlement(event, "2025-09-30", "2025-12-04", 0.1)


def test_refresh_current_survives_interruption(tmp_path, monkeypatch):
    from valuation import refresh_watch
    from valuation.assessment import load
    from valuation.history import digest

    old = dict(rows=[], schema="research-watch-1")
    new = dict(old, schema="interrupted")
    refresh_watch.commit(tmp_path, old, "previous page")
    publish = refresh_watch.atomic

    def stop(path, data):
        if path.name == "current":
            raise OSError("interrupted")
        publish(path, data)

    monkeypatch.setattr(refresh_watch, "atomic", stop)
    with pytest.raises(OSError):
        refresh_watch.commit(tmp_path, new, "pending page")
    key = (tmp_path / "current").read_text()
    assert key == digest(old) and load(tmp_path, "runs", key) == old
    assert (tmp_path / "pages" / (key + ".html")).read_text() == "previous page"
    monkeypatch.setattr(refresh_watch, "atomic", publish)
    assert refresh_watch.commit(tmp_path, new, "pending page") == digest(new)


def test_audit_counts_outside_applications_separately_from_valuations():
    from valuation.research_watch import support

    x = dict(
        issuer="0000018230",
        cutoff="2026-12-18",
        recovery=dict(periods=dict(current=dict(outside_check=dict(state="derived")))),
    )
    counts = support([x, dict(x, cutoff="2025-12-19")])
    assert counts["derived"] == 2 and counts["parent_balances"] == 0
    assert counts["reviewed_slots"] == 2 and counts["distinct_issuers"] == 1
