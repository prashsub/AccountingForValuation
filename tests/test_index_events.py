"""Evidence-free guard tests for the optional private historical comparison."""

import pytest

from valuation import index_events as events


def test_event_grant_binds_session_review_and_upstream():
    review = {"entries": {}}
    prior = {"scope": "eps"}
    g = events.grant_for(review, prior, "2026-11-12")
    assert g != events.grant_for({}, prior, "2026-11-12")
    assert g != events.grant_for(review, {}, "2026-11-12")
    assert g != events.grant_for(review, prior, "2026-11-13")


def test_event_split_requires_dated_post_distribution_confirmation():
    points = [["2026-04-30", "2026-05-05", 100], ["2026-09-30", "2026-11-06", 202]]
    assert events.adjust(points, 100, "2026-08-11") == [
        ["2026-04-30", "2026-05-05", 200], points[1]]
    for wrong in (points[:1], points[1:], points + [["2026-10-30", "2026-11-06", 99]]):
        with pytest.raises(ValueError):
            events.adjust(wrong, 100, "2026-08-11")


def test_event_issuer_selection_rejects_two_prices():
    primary = dict(cik="1", close="1", selection="class A")
    alternate = dict(cik="1", close="")
    assert events.primary([primary, alternate]) == [primary]
    with pytest.raises(ValueError):
        events.primary([primary, dict(alternate, close="2")])


def test_event_period_alignment_and_conflicts():
    assert events.comparable("2026-09-30", "2025-09-30")
    assert not events.comparable("2026-09-30", "2025-06-30")
    with pytest.raises(ValueError):
        events.one({1, 2})
    with pytest.raises(ValueError):
        events.one(set())


def test_event_trailing_scope_is_price_independent_within_hold_cohort():
    row = dict(after="held", next_step="report model limitation", segment="prior",
               method="annual", close="1", industry="Operating")
    assert events.secondary(row)
    for change in (dict(segment="financial"), dict(after="point"), dict(close=""),
                   dict(industry="Retail REITs"), dict(method="cover bound")):
        assert not events.secondary(dict(row, **change))


def test_event_primary_listing_checked_in_either_order():
    first = dict(cik="1", close="1")
    second = dict(cik="1", close="")
    for rows in ([first, second], [second, first]):
        with pytest.raises(ValueError, match="class"):
            events.primary(rows)


def test_event_missing_or_amended_quarter_stays_unresolved():
    y = dict(end="2025-12-31", filed="2026-02-25")
    facts = {"us-gaap": {}}
    with pytest.raises(ValueError, match="no later"):
        events.interim({"facts": facts}, y, "2026-11-12")
    fact = dict(accn="q", form="10-Q/A", end="2026-09-30", filed="2026-11-12")
    facts["us-gaap"]["StockholdersEquity"] = {"units": {"USD": [fact]}}
    with pytest.raises(ValueError, match="no later"):
        events.interim({"facts": facts}, y, "2026-11-12")
    with pytest.raises(ValueError, match="amendment"):
        events.interim({"facts": facts}, y, "2026-11-13")


def test_event_missing_permission_suppresses_upstream(monkeypatch, tmp_path):
    def upstream(*args):
        assert not args[-1]
        return False, []

    monkeypatch.setattr(events.ep, "compute", upstream)
    assert events.compute(tmp_path, None, [], "2026-11-12", *([{"x": 1}] * 11), {}) == (False, [])
