"""Evidence gates for optional recovery of priced holds."""

import pytest

from valuation import index_claims as claims


def test_net_count_cannot_deduct_treasury_twice():
    a = dict(CommonStockSharesIssued=100, TreasuryStockCommonShares=40)
    x = dict(end="2025-12-31")
    note = dict(route="issued net")
    assert claims.shares(note, a, x, ("2026-01-01", 100), 100)[0] == 100
    with pytest.raises(ValueError):
        claims.shares(note, a, x, ("2026-01-01", 60), 100)


def test_equivalent_units_require_positive_integer_counts_and_economic_review():
    x = dict(end="2025-12-31")
    note = dict(route="classes", counts=[85, 15], equal=True)
    assert claims.shares(note, {}, x, None, 100)[0] == 100
    for change in (dict(equal="true"), dict(counts=[80, 0]), dict(counts=[85, 5]),
                   dict(counts=[99, True]), dict(counts=[100])):
        with pytest.raises(ValueError):
            claims.shares(dict(note, **change), {}, x, None, 100)


def test_class_sum_must_explain_combined_treasury():
    x = dict(end="2025-12-31")
    a = dict(CommonStockSharesIssued=100000, TreasuryStockCommonShares=20000,
             CommonStockSharesOutstanding=85000)
    note = dict(route="classes", equal=True, counts=[85000, 15000], other_issued=20000)
    assert claims.shares(note, a, x, None, 100000)[0] == 100000
    with pytest.raises(ValueError):
        claims.shares(dict(note, other_issued=19000), a, x, None, 100000)
    rounded = dict(note, other_issued=19000, reported_thousands=True)
    assert claims.shares(rounded, a, x, None, 100000)[0] == 100000
    for other in (19001, 18000):
        with pytest.raises(ValueError):
            claims.shares(dict(rounded, other_issued=other), a, x, None, 100000)


def test_cover_must_fit_disclosed_rounding_and_average():
    x = dict(end="2025-12-31")
    a = dict(CommonStockSharesIssued=2000000000, TreasuryStockCommonShares=100000000)
    note = dict(route="rounded cover", quantum=100000000)
    assert claims.shares(note, a, x, ("2026-01-01", 1890000000), 1900000000)[1] == "2026-01-01"
    with pytest.raises(ValueError):
        claims.shares(note, a, x, ("2026-01-01", 1849999999), 1900000000)


def test_cross_holdings_adjust_the_cover_only():
    x = dict(end="2025-12-31")
    a = dict(CommonStockSharesOutstanding=100)
    note = dict(route="cross holding", excluded=20)
    assert claims.shares(note, a, x, ("2026-01-01", 120), 100)[0] == 100
    with pytest.raises(ValueError):
        claims.shares(note, a, x, ("2026-01-01", 100), 100)


def test_senior_claims_and_bounds_cannot_be_promoted():
    y = dict(senior_evidence=True, values=dict(common_income=10))
    a = dict(StockholdersEquity=300, PreferredStockValue=40)
    assert claims.allocation(dict(proof="preferred"), a, y, {})["equity_amount"] == 260
    for key in ("PreferredStockSharesOutstanding", "PreferredStockSharesIssued"):
        with pytest.raises(ValueError):
            claims.allocation(dict(proof="preferred"), {**a, key: 0}, y, {})
    for proof in ("common", "unissued", "outside", "ceiling"):
        with pytest.raises(ValueError):
            claims.allocation(dict(proof=proof), a, y, {})
    with pytest.raises(ValueError):
        claims.allocation(dict(proof="ceiling", common_eps_verified="false"),
                          dict(StockholdersEquity=100), y, {})


def test_preferred_roll_requires_reported_cash_and_issuance():
    y = dict(start="2025-01-01", end="2025-12-31", accession="r", filed="2026-02-01")
    fields = dict(form="10-K", filed=y["filed"])
    addition = dict(fields, start="2024-01-01", end="2024-12-31", val=120)
    removal = dict(fields, accn="r", start=y["start"], end=y["end"], val=-20)
    gaap = {
        "ProceedsFromIssuanceOfPreferredStockAndPreferenceStock": {"units": {"USD": [addition]}},
        "ProceedsFromRepurchaseOfRedeemablePreferredStock": {"units": {"USD": [removal]}},
    }
    doc = {"facts": {"us-gaap": gaap}}
    note = dict(issuance=[120], redemption=25, gain=5, cash=20, complete_history=True,
                sources=["a", "b", "c"], first_year=2024)
    assert claims.preferred_roll(note, y, doc) == 95
    for delta in (dict(issuance=[110]), dict(redemption=20), dict(cash=21, gain=4),
                  dict(complete_history="false"), dict(sources=["a#page=1", "a#page=2", "b"])):
        with pytest.raises(ValueError):
            claims.preferred_roll(dict(note, **delta), y, doc)


def test_only_priced_holds_and_no_reits():
    row = dict(close="1", after="held", hold_10="closing shares unresolved", industry="Other")
    assert claims.eligible(row)
    for change in (dict(close=""), dict(industry="REIT"), dict(after="range"),
                   dict(hold_10="no convergent solution")):
        assert not claims.eligible(dict(row, **change))


def test_authorization_binds_upstream_and_evidence():
    grant = claims.grant_for({}, {}, "date")
    assert grant != claims.grant_for({"entries": {}}, {}, "date")
    assert grant != claims.grant_for({}, {"grant": 1}, "date")
    assert grant != claims.grant_for({}, {}, "other")


def test_same_document_is_not_unification_evidence():
    x = dict(end="2025-12-31")
    note = dict(route="classes", counts=[80, 20], equal=True, unified=True,
                sources=["x#page=1", "x#page=2"])
    with pytest.raises(ValueError):
        claims.shares(note, {}, x, ("2026-01-01", 85), 100)
    assert claims.shares(dict(note, sources=["x", "y"]), {}, x, ("2026-01-01", 85), 100)[0] == 100
