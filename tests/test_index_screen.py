"""Offline acceptance checks for the opt-in index path. No paid data or network."""

import json
from datetime import date
from zipfile import ZipFile

import pytest

from valuation.index_annual import annual
from valuation.index_model import compare, screen
from valuation.index_screen import run
from valuation.index_sources import roster

AT = date(2026, 12, 30)
ITEM = dict(symbol="TEST", cik="0000000001", classes=1, sector="Industrials", industry="Tools")


def sample():
    data = {}
    for y in range(2021, 2026):
        record = dict(
            end=f"{y}-12-31", filed=f"{y+1}-02-01", form="10-K", fp="FY",
            accn=f"0000000001-{str(y+1)[2:]}-000001",
        )
        for tag, unit, value, flow in [
            ("NetIncomeLoss", "USD", 100, True),
            ("EarningsPerShareBasic", "USD/shares", 10, True),
            ("Assets", "USD", 1200, False),
            ("StockholdersEquity", "USD", 500, False),
            ("PreferredStockSharesOutstanding", "shares", 0, False),
            ("CommonStockSharesOutstanding", "shares", 10, False),
            ("WeightedAverageNumberOfSharesOutstandingBasic", "shares", 9, True),
        ]:
            point = dict(record, val=value)
            if flow:
                point["start"] = f"{y}-01-01"
            data.setdefault(tag, {"units": {unit: []}})["units"][unit].append(point)
    return dict(cik=1, entityName="Test", facts={"us-gaap": data})


def test_price_cannot_change_annual_screen():
    s = screen(ITEM, annual(sample(), AT))
    assert s["book_proxy"] == 50
    b = s["benchmarks"][1]
    assert b["anchor"] == b["capitalization"] == 100 and b["residual"] == 5
    quote = dict(symbol="TEST", cik=ITEM["cik"], accession=s["accession"], basis="raw USD",
                 permitted=True, events_checked=True, same_claim=True, split_checked=True,
                 close=180, session="2026-03-16", source="test", book_error=0.01, eps_error=0.005)
    result = compare(s, quote, AT)["points"][1]
    assert result["implied_residual_growth"] == pytest.approx(0.1 - 5 / 130)
    assert result["premium"] == 80
    for edits in (dict(close=50), dict(close=40), dict(eps_error=5)):
        assert "reason" in compare(s, quote | edits, AT)["points"][1]
    for edits in (dict(same_claim=False), dict(permitted=False), dict(cik="2"),
                  dict(split_checked=False), dict(session="2027-01-01")):
        assert "reason" in compare(s, quote | edits, AT)
    assert s == screen(ITEM, annual(sample(), AT))


@pytest.mark.parametrize("key", ["CommonStockSharesOutstanding", "PreferredStockSharesOutstanding"])
def test_missing_equity_evidence_preserves_eps_only(key):
    facts = sample()
    del facts["facts"]["us-gaap"][key]
    s = screen(ITEM, annual(facts, AT))
    assert "book_proxy" not in s and s["benchmarks"][1] == {"rate": 0.10, "capitalization": 100}
    assert not screen(ITEM | dict(classes=2), annual(facts, AT))["benchmarks"]
    assert not screen(ITEM | dict(sector="Financials"), annual(facts, AT))["benchmarks"]


def test_conflict_amendment_and_cutoff():
    facts = sample()
    rows = facts["facts"]["us-gaap"]["EarningsPerShareBasic"]["units"]["USD/shares"]
    latest = rows[-1]
    before = annual(facts, AT)
    assert len(before) == 5
    assert annual(facts, date(2026, 2, 1))[0]["end"] == "2024-12-31"
    for updates in (dict(filed="2026-12-30"), dict(filed="2027-02-01"),
                    dict(form="10-Q"), dict(start="2025-10-01")):
        rows.append(dict(latest, val=99, **updates))
        assert annual(facts, AT) == before
        rows.pop()
    for updates in (dict(form="10-K/A"), dict(val=11)):
        rows.append(dict(latest, **updates))
        assert not screen(ITEM, annual(facts, AT))["benchmarks"]
        rows.pop()
    assert annual(facts, AT) == before


def test_full_denominator_immutable_replay_and_changed_member(tmp_path):
    raw = "Symbol,Security,CIK,GICS Sector,GICS Sub-Industry\n"
    raw += "".join(f"T{i},Issuer,{i},Industrials,Tools\n" for i in range(1, 501))
    path = tmp_path / "members.csv"
    path.write_bytes(raw.encode())
    with pytest.raises(ValueError):
        roster((raw + raw.splitlines(True)[1]).encode())
    archive = tmp_path / "facts.zip"
    out = tmp_path / "output"

    def batch():
        return run(path, archive, AT, out, roster_date=AT)

    def write(cik):
        with ZipFile(archive, "w") as z:
            z.writestr("CIK0000000001.json", json.dumps(sample() | dict(cik=cik)))

    write(1)
    first = batch()
    report = first["report"]
    assert report["companies"] == 500 and report["book_screens"] == report["five_years"] == 1
    assert report["reasons"]["no company facts"] == 499
    second = batch()
    assert second["cache_hits"] == 1 and first["folder"] == second["folder"]
    write(2)
    third = batch()
    assert third["report"]["earnings_screens"] == 0
    assert third["folder"] != first["folder"]
    assert (out / "latest").read_text().strip() in third["folder"]

@pytest.mark.parametrize("form", ["10-K", "10-KT", "10-K/A"])
def test_known_late_or_transition_blocks_fallback(form):
    from valuation.index_model import usable
    facts = sample()
    data = facts["facts"]["us-gaap"]["EarningsPerShareBasic"]["units"]["USD/shares"]
    same = form == "10-K/A"
    end = "2025-12-31" if same else "2026-03-31"
    acc = "0000000001-26-000009"
    sub = dict(filings=dict(recent=dict(accessionNumber=[acc], form=[form],
                                        filingDate=["2026-11-02"], reportDate=[end])))
    with_meta = annual(facts, AT, sub)
    data.append(dict(data[-1], form=form, accn=acc, filed="2026-11-02", end=end))
    for years in [with_meta, annual(facts, AT)]:
        assert not screen(ITEM, years)["benchmarks"]
        assert not usable(years)


def test_competing_filings_and_shares():
    from valuation.index_model import usable
    facts = sample()
    gaap = facts["facts"]["us-gaap"]
    shares = gaap["WeightedAverageNumberOfSharesOutstandingBasic"]["units"]["shares"]
    shares.append(dict(shares[-1], val=30))
    s = screen(ITEM, annual(facts, AT))
    assert s["confidence"] == "limited" and "book_proxy" not in s
    eps = gaap["EarningsPerShareBasic"]["units"]["USD/shares"]
    eps.append(dict(eps[-1], accn="0000000001-26-000003"))
    assert not usable(annual(facts, AT))


@pytest.mark.parametrize("eps,price,b,e", [(5.03, 60, 0, .03), (5.05, 50.10, .095, .005)])
def test_exact_uncertainty_boundaries(eps, price, b, e):
    facts = sample()
    facts["facts"]["us-gaap"]["EarningsPerShareBasic"]["units"]["USD/shares"][-1]["val"] = eps
    s = screen(ITEM, annual(facts, AT))
    q = dict(symbol="TEST", cik=ITEM["cik"], accession=s["accession"], basis="raw USD",
             permitted=True, events_checked=True, same_claim=True, split_checked=True,
             close=price, session="2026-03-16", source="test", book_error=b, eps_error=e)
    assert compare(s, q, AT)["points"][1]["reason"] == "indeterminate at supplied precision"

def test_preferred_issued_zero_requires_direct_uncontested_report():
    facts = sample()
    gaap = facts["facts"]["us-gaap"]
    original = gaap.pop("PreferredStockSharesOutstanding")
    point = original["units"]["shares"][-1]

    def check():
        return screen(ITEM, annual(facts, AT))

    for tag in ("PreferredStockSharesAuthorized", "PreferredStockParOrStatedValuePerShare"):
        gaap[tag] = original
        assert check()["confidence"] == "limited"
    issued = gaap["PreferredStockSharesIssued"] = {"units": {}}
    for edits in [dict(val=1), dict(end="2024-12-31"), dict(form="10-Q")]:
        issued["units"] = {"shares": [dict(point, **edits)]}
        assert check()["confidence"] == "limited"
    issued["units"] = {"USD": [point]}
    assert check()["confidence"] == "limited"
    issued["units"] = {"shares": [point]}
    assert check()["book_proxy"] == 50
    assert check()["preferred_source"] == "preferred_issued_shares"
    for tag in ("PreferredStockSharesOutstanding", "RedeemablePreferredStockSharesOutstanding"):
        gaap[tag] = {"units": {"shares": [dict(point, val=1)]}}
        assert check()["confidence"] == "limited"
        del gaap[tag]
    gaap["PreferredStockValue"] = {"units": {"USD": [dict(point, val=100)]}}
    assert check()["confidence"] == "limited"
    del gaap["PreferredStockValue"]
    del gaap["CommonStockSharesOutstanding"]
    assert check()["confidence"] == "limited"
