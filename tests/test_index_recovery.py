"""Evidence controls for optional recovery. All amounts here are fictional."""

import pytest

from valuation.index_recovery import components, denominator, instant_facts


def test_components_require_exact_common_reconciliation():
    a = dict(CommonStockValue=10, AdditionalPaidInCapitalCommonStock=100,
             RetainedEarningsAccumulatedDeficit=30,
             AccumulatedOtherComprehensiveIncomeLossNetOfTax=-2,
             TreasuryStockCommonValue=18)
    assert components(a, 120)
    assert not components(a, 121)
    assert not components(a | dict(TreasuryStockValue=17), 120)
    assert not components(a | dict(PreferredStockValue=2), 120)
    assert not components(a | dict(CommonStocksIncludingAdditionalPaidInCapital=111), 120)
    del a["AdditionalPaidInCapitalCommonStock"]
    assert not components(a, 120)


def test_shares_require_direct_input_or_independent_cover_check():
    a = dict(CommonStockSharesIssued=120, TreasuryStockCommonShares=20)
    assert denominator(a, ("2026-01-10", 100), None)[0] == 100
    assert denominator(a, ("2026-01-10", 80), None) is None
    assert denominator(a, None, None) is None
    assert denominator(dict(CommonStockSharesIssued=100), None, None) is None
    assert denominator(a | dict(CommonStockSharesOutstanding=99), None, None)[0] == 99


def test_facts_reject_wrong_accession_period_and_unit():
    year = dict(accession="a", filed="2026-01-15", end="2025-12-31")
    fact = dict(accn="a", filed=year["filed"], end=year["end"], form="10-K", val=10)
    def get(*points, unit="USD"):
        return instant_facts({"StockholdersEquity": {"units": {unit: points}}}, year)

    assert get(fact)["StockholdersEquity"] == 10
    for change in (dict(start="2025-01-01"), dict(accn="b"), dict(end="2025-12-30"),
                   dict(form="10-K/A"), dict(filed="2026-01-16")):
        assert "StockholdersEquity" not in get(fact | change)
    with pytest.raises(ValueError):
        get(fact, fact | dict(val=9))
    with pytest.raises(ValueError):
        get(fact, unit="shares")

def test_rematch_requires_new_annual_identity_and_later_share_points(monkeypatch):
    from valuation import index_recovery as r

    stock = dict(symbol="T", cik="0000000001", industry="Tools", sector="Tools",
                 company="One", classes=1, accession="new", filed="2026-11-15")
    entry = dict(cik=stock["cik"], company="One", accession="new", decision="match",
                 description="TEST", cusip="123456789", points=[["2026-03-31", "2026-04-10", 100]])
    pin = dict(cik=stock["cik"], cusip="123456789", accession="old", superseding="new")
    point = dict(symbol="T", session="2026-11-12", settlement="2026-11-13", close="30.00",
                 description="TEST", cusip="123456789", file="test", line=2)
    year = dict(accession="old", end="2025-10-31", filed="2025-12-01", flags=[],
                values=dict(basic_eps=2, basic_shares=100), missing={})
    monkeypatch.setattr(r, "annual", lambda doc, cutoff: [year])
    doc = dict(cik=1, facts={})

    def match(key=pin, review=entry, price=point):
        return r.rematch(stock, doc, "2026-11-12", price, review, key)

    assert match()[2]["hold"] == "no subsequent share evidence"
    assert match(review=dict(entry, decision="hold")) is None
    with pytest.raises(ValueError):
        match(dict(pin, accession="wrong"))
    with pytest.raises(ValueError):
        match(review=dict(entry, company="another"))
    monkeypatch.setattr(r.prices, "share_points", lambda doc: [["2026-01-31", "2026-02-10", 100]])
    assert match()[2]["close"] == "30.00" and match()[2]["accession"] == "old"
    assert "close" not in match(price=dict(point, cusip="changed"))[2]
    monkeypatch.setattr(r.prices, "share_points", lambda doc: [["2026-01-31", "2026-02-10", 250]])
    assert "close" not in match()[2]


def test_unsupported_claims_are_never_promoted_to_points():
    from valuation.index_recovery import recover

    x = dict(cik="1".zfill(10), end="2025-12-31", filed="2026-02-01", accession="test",
             eps=2, benchmarks=[1])
    v = dict(parent_equity=1000, common_income=200, basic_shares=100)
    year = x | dict(values=v, missing={}, senior_evidence=True)

    def check(count=100, y=year):
        f = dict(end=x["end"], filed=x["filed"], form="10-K", accn=x["accession"])
        def concept(unit, value):
            return dict(units={unit: [f | dict(val=value)]})

        tags = dict(StockholdersEquity=concept("USD", 1000),
                    CommonStockSharesOutstanding=concept("shares", 100))
        doc = dict(cik=1, facts={"us-gaap": tags,
                                 "dei": {"EntityCommonStockSharesOutstanding": concept("shares", count)}})
        return recover(x, y, doc)

    assert check()["method"] == "parent bound"
    assert "book" not in check()
    assert "hold" in check(110)
    assert "hold" in check(y=year | dict(values=v | dict(common_income=300)))

def test_recovery_pin_and_withdrawal(monkeypatch):
    from valuation import index_recovery as r

    monkeypatch.setattr(r.prices, "approve", lambda *args: True)
    grant = {"review_sha256": "test"}
    consent = dict(grant_sha256=r.digest(r.encoded(grant)), scope=r.prior.VERSION,
                   month="2026-11", origin=r.prices.ORIGIN)
    approval = dict(earlier={}, scope=r.VERSION, session="2026-11-12",
                    consent_sha256=r.digest(r.encoded(consent)))

    def check(g=grant, c=consent, a=approval):
        return r.validate({}, g, c, a, "run", {}, "2026-12-30", "2026-11-12")

    assert check()
    assert not check(g={}) and not check(c={}) and not check(a={})
    with pytest.raises(ValueError):
        check(g={"review_sha256": "other"})
    with pytest.raises(ValueError):
        check(a=dict(approval, session="2026-11-13"))


def test_recovery_rejects_duplicate_points():
    from valuation.index_recovery import summarize

    rows = [dict(cik=str(i), before="held", hold_10="absent") for i in range(500)]
    point = dict(cik="0", before="range", low_10=.04, growth_10=.05,
                 close="10.00", denominator="reported")
    rows[0] = point
    assert summarize(rows)["transitions"]["range to point"] == 1
    with pytest.raises(ValueError):
        summarize(rows + [point])

def test_earlier_direct_book_retains_reported_equity():
    from valuation.index_recovery import recover

    x = dict(benchmarks=[1], book_proxy=12.5, parent_equity=1250, shares=100,
             preferred_source="preferred", end="2025-09-30")
    info = recover(x, {}, {"facts": {}})
    assert info["equity_amount"] == 1250
    assert info["book"] == info["equity_amount"] / info["shares"]

def test_direct_discrepancy_requires_cover_corroboration():
    from valuation.index_recovery import share_check

    facts = {"CommonStockSharesIssued": 130, "TreasuryStockCommonShares": 50}
    assert share_check(facts, 100, None) == "unresolved share discrepancy"
    assert share_check(facts, 100, ("2026-01-20", 80)) == "unresolved share discrepancy"
    assert share_check(facts, 100, ("2026-01-20", 101)) == "direct corroborated by cover"
    assert share_check(facts, 80, None) == "within 5%"
