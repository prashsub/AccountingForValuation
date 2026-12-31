"""Guardrails for the opt-in private filing expansion."""

import pytest

from valuation import index_expansion as ex


def test_expansion_grant_links_the_previous_permission():
    g = ex.grant_for({"entries": {}}, {"events": True}, "2026-11-12")
    assert g != ex.grant_for({"entries": {}}, {}, "2026-11-12")
    assert g != ex.grant_for({}, {"events": True}, "2026-11-12")


def test_expansion_withdrawal_clears_the_chain(monkeypatch, tmp_path):
    def prior(*args):
        assert not args[-1]
        return False, []
    monkeypatch.setattr(ex.ev, "compute", prior)
    assert ex.compute(tmp_path, None, [], "2026-11-12", *([{"x": 1}] * 13), {}) == (False, [])


def test_expansion_avoids_rerating_existing_points_and_reits():
    assert not ex.target(dict(after="point", industry="Industrial"))
    assert not ex.target(dict(after="held", industry="Equity REITs"))
    assert ex.target(dict(after="range", industry="Industrial"))


def test_expansion_requires_consistent_units_and_intervals():
    fact = dict(end="2026-09-30", val=1)
    group = [("item", "USD", fact)]
    assert ex.field(group, "item", fact["end"]) == 1
    assert ex.field(group, "item", fact["end"], "2026-01-01") is None
    with pytest.raises(ValueError):
        ex.field(group, "item", fact["end"], unit="shares")
    with pytest.raises(ValueError):
        ex.field(group + [("item", "USD", dict(fact, val=2))], "item", fact["end"])


def test_expansion_conversion_uses_complete_positive_units():
    assert ex.units([[1, 1], [2, 3]]) == 7
    for parts in ([], [[1, 0]], [[True, 1]], [[1, 1.5]]):
        with pytest.raises(ValueError):
            ex.units(parts)


def test_expansion_rejects_other_issuers_and_other_filings():
    url = "https://www.sec.gov/Archives/edgar/data/123/000000012326000004/R1.htm"
    ex.check_url(url, "0000000123", "0000000123-26-000004")
    for bad in (url + "/..", url.replace("/123/", "/321/"), url.replace("0004/", "0005/")):
        with pytest.raises(ValueError):
            ex.check_url(bad, "0000000123", "0000000123-26-000004")


def test_expansion_senior_evidence_cannot_be_ignored():
    end = "2026-09-30"
    group = [("StockholdersEquity", "USD", dict(end=end, val=3)),
             ("PreferredStockSharesOutstanding", "shares", dict(end=end, val=1))]
    with pytest.raises(ValueError, match="senior"):
        ex.capital(group, end, dict(parent=3, basis="common"))
    with pytest.raises(ValueError, match="senior"):
        ex.capital(group, end, dict(parent=3, basis="deduct", preferred=3))
    assert ex.capital(group, end, dict(parent=3, basis="ceiling"))["equity_amount"] == 3


def test_expansion_cover_cannot_replace_a_direct_observation():
    end = "2026-09-30"
    group = [("CommonStockSharesOutstanding", "shares", dict(end=end, val=1))]
    note = dict(end=end, shares=2, stamp=end, count="cover")
    with pytest.raises(ValueError, match="cover"):
        ex.count(group, {"facts": {}}, note)


def test_expansion_does_not_deduct_treasury_twice_without_review():
    end = "2026-09-30"
    group = [(tag, "shares", dict(end=end, val=1)) for tag in
             ("CommonStockSharesOutstanding", "CommonStockSharesIssued", "TreasuryStockCommonShares")]
    note = dict(end=end, shares=1, stamp=end, count="direct")
    with pytest.raises(ValueError, match="treasury"):
        ex.count(group, {"facts": {}}, note)
