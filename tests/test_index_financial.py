"""Offline tests for the optional financial-sector screen."""

import pytest

from valuation import index_financial as sector


def test_carrying_value_excludes_liquidation_and_par():
    a = dict(PreferredStockLiquidationPreference=120, PreferredStockValue=0)
    assert sector.carrying(a) is None
    a["PreferredStockIncludingAdditionalPaidInCapital"] = 95
    assert sector.carrying(a) == 95
    with pytest.raises(ValueError):
        sector.carrying(a, 90)
    with pytest.raises(ValueError):
        sector.carrying(dict(PreferredStockValue=80, PreferredStockValueOutstanding=79))


def test_financial_boundary():
    x = dict(sector="Financials", industry="Banks", reason="specialist")
    assert sector.eligible(x)
    assert not sector.eligible(dict(x, industry="Mortgage REITs"))
    assert not sector.eligible(dict(x, sector="Other"))
    assert not sector.eligible(dict(x, reason="ordinary"))


def test_sector_grant_binds_both_reviews_and_session():
    review = dict(run="id", session="date", entries={"A": {}})
    approval = {"original": 1}
    grant = dict(scope=sector.VERSION, session="date",
                 review_sha256=sector.digest(sector.encoded(review)),
                 approval_sha256=sector.digest(sector.encoded(approval)))
    assert sector.validate(review, grant, approval, "id", "date", {"A"})
    assert not sector.validate(review, {}, approval, "id", "date", {"A"})
    for args in [(review, {}, "date", {"A"}), (review, approval, "date", {"B"}),
                 (review, approval, "other", {"A"}), (dict(review, x=1), approval, "date", {"A"})]:
        with pytest.raises(ValueError):
            sector.validate(args[0], grant, args[1], "id", *args[2:])


def test_preferred_requires_common_eps_and_corroboration():
    x = dict(cik="0000000001", eps=2, accession="a", filed="2026-02-01", end="2025-12-31")
    v = dict(parent_equity=1000, common_income=200, basic_shares=100)
    y = dict(x, values=v, senior_evidence=True)
    def concept(n, unit):
        return {"units": {unit: [dict(x, val=n, form="10-K", accn="a")]}}
    a = dict(PreferredStockValue=concept(200, "USD"), CommonStockSharesOutstanding=concept(100, "shares"))
    doc = dict(cik=1, facts={"us-gaap": a})
    result = sector.allocation(x, y, doc, {})
    assert result["book"] == 8 and result["preferred_amount"] == 200
    v["common_income"] = 210
    assert "hold" in sector.allocation(x, y, doc, {})
    v["common_income"] = 200
    a["PreferredStockValue"] = concept(1000, "USD")
    assert "hold" in sector.allocation(x, y, doc, {})


def test_class_note_cannot_ignore_seniority_or_different_shares():
    x = dict(cik="0000000001", eps=2, accession="a", filed="2026-02-01", end="2025-12-31")
    y = dict(x, values=dict(parent_equity=1000, basic_shares=100), senior_evidence=False)
    note = dict(classes=[80, 20], rights="equal common")
    doc = dict(cik=1, facts={})
    assert sector.allocation(x, y, doc, note)["book"] == 10
    assert "hold" in sector.allocation(x, y, doc, dict(note, classes=[80, 40]))
    assert "hold" in sector.allocation(x, dict(y, senior_evidence=True), doc, note)


def test_note_rejects_wrong_issuer_and_future_evidence():
    x = dict(cik="0000000001")
    y = dict(values=dict(basic_eps=2), end="2025-12-31", filed="2026-01-28")
    note = dict(end=y["end"], eps=2, available_by="2026-02-01", reason="class rights",
                sources=["https://www.sec.gov/Archives/edgar/data/1/example"])
    sector.check_note(note, x, y, "2026-02-02")
    for change in (dict(available_by="2026-01-27"), dict(eps_reviewed="false"),
                   dict(issued_label=1), dict(eps_reviewed=False)):
        with pytest.raises(ValueError):
            sector.check_note(dict(note, **change), x, y, "2026-02-02")
    with pytest.raises(ValueError):
        sector.check_note(note, x, y, "2026-02-01")
    with pytest.raises(ValueError):
        sector.check_note(note, dict(cik="2"), y, "2026-02-02")


def test_amendment_must_match_without_revised_amounts():
    y = dict(flags=["amendment"], end="2025-12-31", filed="2026-01-01",
             evidence={k: [] for k in sector.FIELDS | {"net_income", "minority"}})
    y["evidence"]["basic_eps"] = [dict(tag="EPS", start="2025-01-01", value=1, unit="USD/shares")]
    p = dict(form="10-K/A", end=y["end"], start="2025-01-01", filed="2026-02-01", accn="a", val=1)
    doc = {"facts": {"us-gaap": {"EPS": {"units": {"USD/shares": [p]}}}}}
    note = dict(correction="format", amendment="a", available_by="2026-02-01")
    y["accession"] = "b"
    assert sector.amendment_ok(doc, y, note, "2026-03-01")
    assert not sector.amendment_ok(doc, y, {}, "2026-03-01")
    assert not sector.amendment_ok(doc, y, dict(note, available_by="2026-01-30"), "2026-03-01")
    gaap = doc["facts"]["us-gaap"]
    for tag in ("TreasuryStockCommonShares", "CommonStockSharesIssued",
                "AdditionalPaidInCapitalCommonStock", "PreferredStockIncludingAdditionalPaidInCapital"):
        amended = dict(p, start=None)
        original = dict(amended, accn="b", filed=y["filed"], form="10-K")
        unit = "shares" if tag in sector.rec.SHARES else "USD"
        gaap[tag] = {"units": {unit: [original, amended]}}
        assert sector.amendment_ok(doc, y, note, "2026-03-01")
        amended["val"] = 2
        assert not sector.amendment_ok(doc, y, note, "2026-03-01")
        del gaap[tag]
    p["val"] = 2
    assert not sector.amendment_ok(doc, y, note, "2026-03-01")


def test_issuer_counts_are_exclusive_even_with_multiple_listings():
    rows = [dict(cik=i, hold_10="multiple indexed classes", after="held", before="held",
                 segment="prior", next_step="resolve classes and events") for i in range(500)]
    stats, items = sector.summarize(rows + rows[:3])
    assert len(items) == sum(stats["roadmap"].values()) == 500
    assert stats["insights"] == 0
    with pytest.raises(ValueError):
        sector.summarize(rows + [dict(rows[0], next_step="resolve price identity")])
