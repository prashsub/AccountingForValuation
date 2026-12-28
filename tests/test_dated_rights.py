"""Guardrails for a separately elected, ordinary post-record right."""

import pytest

from valuation.dated_rights import terms, validate_dates


def test_unconfirmed_or_edited_election_cannot_promote_history():
    for form in ({}, {"approved": True}, {"approved": True, "price": True}):
        with pytest.raises(ValueError):
            terms(form)


@pytest.mark.parametrize("position", range(5))
def test_ordered_event_dates_are_required(position):
    from datetime import date, timedelta

    dates = [date.today() + timedelta(days=i) for i in range(6)]
    dates[position + 1] = dates[position]
    with pytest.raises(ValueError):
        validate_dates(*dates)


def test_undisclosed_gap_before_repurchase_window():
    from datetime import date, timedelta

    dates = [date.today() + timedelta(days=2 * i) for i in range(6)]
    with pytest.raises(ValueError):
        validate_dates(*dates)


def test_estimate_cannot_swap_in_a_decision_for_another_snapshot(tmp_path, monkeypatch):
    from valuation.financial_store import Archive

    store = Archive(tmp_path, tmp_path / "unused")
    approval = dict(scope=dict(basis=dict(financial="original")))

    def get(key, at):
        return dict(kind="decision" if key == "form" else "financial", data=dict(value=approval))

    monkeypatch.setattr(store, "get", get)
    data = dict(value=dict(judgment="form", assumptions=dict(decision=approval)))
    with pytest.raises(ValueError, match="incompatible stage"):
        store.put("estimate", "2025-12-19", ["form"], data, "test")
    with pytest.raises(ValueError, match="unbound decision"):
        store.put("estimate", "2025-12-19", ["changed", "form"], data, "test")
    assert store.put("estimate", "2025-12-19", ["original", "form"], data, "test")


def test_stress_form_rejects_unknown_or_nonfinite_measures():
    from valuation.dated_rights import ASSUMPTIONS, FIELDS

    form = dict(
        approved=True,
        scope={},
        reason="review",
        exclusions="limits",
        review="record",
        assumptions=ASSUMPTIONS,
        stress=dict.fromkeys(FIELDS, float("inf")),
    )
    for fields in (form["stress"], dict(form["stress"], price=True)):
        with pytest.raises(ValueError, match="stress inputs|separate approval required"):
            terms(dict(form, stress=fields))
