"""Dated annual EPS supplement controls."""

import pytest

from valuation import index_eps as eps


def test_reported_eps_needs_consistent_income_and_mean():
    y = dict(values=dict(common_income=100, basic_shares=50), missing=dict(basic_eps="absent"))
    note = dict(eps=2, average=50)
    eps.check_earnings(y, note)
    for change in (dict(eps=2.01), dict(average=49), dict(eps=float("nan")), dict(average=True)):
        with pytest.raises(ValueError):
            eps.check_earnings(y, dict(note, **change))
    with pytest.raises(ValueError):
        eps.check_earnings(dict(y, missing=dict(basic_eps="competing amounts")), note)


def test_supplemental_cover_checks_date_totals_and_each_class():
    note = dict(shares=100, average=99, equivalent=True, classes=[80, 20],
                cover=dict(date="2026-01-20", classes=[79, 20]))
    y = dict(end="2025-12-31", filed="2026-02-01")
    observations = []
    assert eps.count(note, {}, None, observations, y) == 100
    assert observations == [["2026-01-20", "2026-02-01", 99]]
    for change in (dict(classes=[75, 24]), dict(date="2026-02-02"), dict(classes=[99])):
        with pytest.raises(ValueError):
            eps.count(dict(note, cover=note["cover"] | change), {}, None, [], y)


def test_supplemented_shares_never_replace_conflicts():
    note = dict(shares=100, average=100)
    with pytest.raises(ValueError):
        eps.count(note, dict(CommonStockSharesOutstanding=99), None, [], {})
    with pytest.raises(ValueError):
        eps.count(note, dict(CommonStockSharesIssued=120, TreasuryStockCommonShares=21),
                  None, [], {})
    with pytest.raises(ValueError):
        eps.count(note, {}, ("2026-01-01", 110), [], {})


def test_supplement_review_pins_both_inputs_and_session():
    grant = eps.grant_for({}, {}, "date")
    assert grant != eps.grant_for({"entries": {}}, {}, "date")
    assert grant != eps.grant_for({}, {"grant": 1}, "date")
    assert grant != eps.grant_for({}, {}, "other")


def test_earnings_scope_refuses_prior_results_and_specialists():
    row = dict(after="held", close="", hold_10="basic EPS absent", company="Example",
               cik="0000000001", accession="a", end="2025-12-31", filed="2026-02-10")
    x = dict(row, classes=1, reason=row["hold_10"], sector="Other", industry="Other")
    note = dict(row, reason="unresolved", decision="hold")
    assert eps.recover(row, x, {"cik": 1}, None, note, "2026-11-12")["after"] == "held"
    for change in (dict(sector="Financials"), dict(industry="REIT"), dict(classes=2),
                   dict(accession="new")):
        with pytest.raises(ValueError):
            eps.recover(row, x | change, {"cik": 1}, None, note, "2026-11-12")
    with pytest.raises(ValueError):
        eps.recover(dict(row, after="point"), x, {"cik": 1}, None, note, "2026-11-12")
