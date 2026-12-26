"""Fail closed at history boundaries without creating a new financial example."""

import pytest

from valuation.investment_history import archive, load, validate_pair
from valuation.realized import comparable, eligible


def test_immutable_link_integrity(tmp_path):
    link = {"schema": "visit-1", "prior": None}
    key = archive(tmp_path, link)
    assert load(tmp_path, key) == link
    assert archive(tmp_path, link) == key
    with pytest.raises(ValueError):
        load(tmp_path, "../latest")
    (tmp_path / "visits" / (key + ".json")).write_text("{}")
    with pytest.raises(ValueError):
        load(tmp_path, key)
    with pytest.raises(ValueError):
        archive(tmp_path, link)


def test_later_filing_requires_same_security_and_new_information():
    old = dict(security="common", cutoff="2025-12-19", end="2025-09-30", available="2025-11-01")
    new = dict(old, cutoff="2026-12-18", end="2026-09-30", available="2026-10-31")
    validate_pair(old, new)
    for invalid in (
        dict(new, security="other"),
        dict(new, available=old["cutoff"]),
        dict(new, available="2026-12-19"),
        dict(new, cutoff=old["cutoff"]),
        dict(new, end=old["end"]),
    ):
        with pytest.raises(ValueError):
            validate_pair(old, invalid)


@pytest.mark.parametrize("scope", ["amendment review", "event amendment review"])
def test_unresolved_amendment_preserves_gap(scope):
    with pytest.raises(ValueError, match="amendment"):
        eligible({"issues": [{"scope": scope}]})


def test_actual_period_requires_identical_opening_vintage():
    early = dict(start="2024-10-01", end="2025-09-30", current="a", prior="b", basis="tag")
    later = dict(start="2025-10-01", end="2026-09-30", current="c", prior="a", basis="tag")
    comparable(early, later)
    for change in (
        dict(prior="revision"),
        dict(start="2025-10-02"),
        dict(end="2026-06-30"),
        dict(basis="other"),
    ):
        with pytest.raises(ValueError):
            comparable(early, dict(later, **change))


def test_replay_is_offline_and_does_not_accept_replacement_inputs(tmp_path):
    from valuation.investment_history import run
    from valuation.ledger_cli import main

    config = tmp_path / "request.json"
    config.write_text("{}")
    with pytest.raises(SystemExit):
        main(["history", "--config", str(config), "--store", str(tmp_path), "--acquire"])
    with pytest.raises(ValueError, match="only a visit ID"):
        run(None, dict(rights="private", replay="key", cutoff="2026-12-18"))


def test_no_later_model_means_no_value_or_price_change():
    from valuation.investment_history import revisions

    change = revisions({"model": {}}, {})
    assert change["status"] == "withheld"
    assert all(change[k] is None for k in ("value_change", "price_change", "unexplained"))


def test_annual_comparison_does_not_import_revised_earnings(monkeypatch):
    from valuation import investment_history as h

    def unavailable(*_):
        raise ValueError("unreviewed amendment")

    monkeypatch.setattr(h, "realized", unavailable)
    earlier = {"model": {"forecast": {}}, "statements": {"decisions": []}}
    later = {"statements": {"decisions": []}}
    outcome = h.change(None, earlier, later)
    assert outcome["gap"] == "unreviewed amendment" and "reported" not in outcome
    assert "expectations" not in outcome and "amendment" in h.summary(outcome)
