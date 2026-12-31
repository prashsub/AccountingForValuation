"""Private repricing guardrails. No market observations or issuer data."""
import pytest

from valuation import index_repricing as rp


def quote(session, line=5, **kwargs):
    return dict(session=session, line=line, file="sample.zip", close="11.00",
                symbol="X", cusip="123456789", **kwargs)


def test_reprice_latest_never_carries_an_earlier_close_to_target():
    row = dict(as_of="2026-11-12", symbol="X", price_line="5", close="11", price_file="sample.zip")
    first = quote(row["as_of"])
    earlier = quote("2026-11-13", 6)
    end = dict(quote("2026-11-27", 7), close=None)
    assert rp.select(row, [first, earlier, end], end["session"]) == earlier
    assert rp.select(row, [first, end], end["session"]) is None
    with pytest.raises(ValueError):
        rp.select(row, [first, dict(earlier, cusip="999999999")], end["session"])
    with pytest.raises(ValueError):
        rp.select(dict(row, price_line="8"), [first, earlier], end["session"])

def test_reprice_interval_includes_both_boundary_filing_days():
    def doc(tag, date, form="10-Q"):
        point = dict(form=form, filed=date, end="2026-09-30", val=100)
        return {"facts": {"us-gaap": {tag: {"units": {"shares": [point]}}}}}
    start, end = "2026-11-12", "2026-11-27"
    for stamp in (start, end):
        assert rp.filing_hold(doc("A", stamp), start, end, 100) == "new periodic filing"
        assert "split" in rp.filing_hold(doc("StockSplitRatio", stamp, "8-K"), start, end, 100)
        assert "share basis" in rp.filing_hold(
            doc("CommonStockSharesOutstanding", stamp), start, end, 200)
    assert rp.filing_hold(doc("CommonStockDividendsPerShareCashPaid", end),
                          start, end, 100) == "new periodic filing"
    assert not rp.filing_hold(doc("A", "2026-11-28"), start, end, 100)


def test_reprice_shortlist_is_conjunctive():
    case = dict(finding="repeated", stress_low=.01, hurdle=10,
                incremental_parent_return=.1, retention_headroom=0)
    metrics = dict(financial=False, cash_conversion=1)
    assert rp.screen(case, metrics, False) == "shortlist"
    assert rp.screen(case, metrics, True) == "dividend scope changed"
    for change in (dict(finding="uneven"), dict(stress_low=0), dict(incremental_parent_return=.09),
                   dict(retention_headroom=None), dict(retention_headroom=-.01)):
        assert rp.screen({**case, **change}, metrics, False) != "shortlist"
    for change in (dict(financial=True), dict(cash_conversion=None), dict(cash_conversion=.99)):
        assert rp.screen(case, {**metrics, **change}, False) != "shortlist"


def test_reprice_weakest_year_uses_high_demand_and_preserves_sign(monkeypatch):
    row = dict(basis="annual", common_book_proxy=10, assessment_eps=2, method="annual", growth_10=.05,
               premium_fraction_10=1/3, close=30)
    history = [dict(residual_per_share_10=x, dividend_scope="common", end=i,
                    net_income=2, opening_parent_equity=10, basic_shares=1, roe=.2)
               for i, x in enumerate([None, 1, 1.1, 1.32, 1.65])]
    metrics = dict(median_roe=.2, retention_after_buybacks=.5, financial=False, cash_conversion=1,
                   acquisition_observed=False, leverage_change=None)
    monkeypatch.setattr(rp.study, "basis_hold", lambda *_: "")
    r = rp.reprice(row, history, metrics, 25, 10)
    assert r["implied_growth"] == pytest.approx(.1 - 1 / 15)
    assert r["growth_change"] == pytest.approx(.05 - 1 / 15)
    assert r["premium_fraction"] == pytest.approx(.2)
    assert r["weakest_end"] == 2 and r["cushion"] == pytest.approx(.10 - r["stress_high"])
    assert row["close"] == 30
    assert rp.reprice(row, history, metrics, 10, 10)["screen"] == "inverse held"
    history[3]["residual_per_share_10"] = 0
    assert rp.reprice(row, history, metrics, 25, 10)["cushion"] is None


def test_reprice_no_packet_writes_only_withdrawal(tmp_path):
    p = tmp_path / "private" / "runs" / "unused"
    out = tmp_path / "out"
    result = rp.run(p, p, p, p, None, out, "2026-11-27")
    assert not result["coverage"]["authorized"]
    assert [x.name for x in (out / "runs" / result["id"]).iterdir()] == ["coverage.json"]


def test_reprice_cannot_move_to_another_approved_month():
    with pytest.raises(ValueError, match="approved month"):
        rp.select({"as_of": "2026-11-12"}, [], "2026-12-01")

def test_reprice_preserves_joint_closing_share_uncertainty():
    base = dict(common_book_proxy=10, assessment_eps=2, method="annual", basis="annual")
    ordinary = rp.inverse(base, 25, 10)
    joint = rp.inverse(dict(base, basis="trailing income"), 25, 10)
    assert joint["growth"] == ordinary["growth"]
    assert joint["low"] < ordinary["low"] < ordinary["high"] < joint["high"]
    assert rp.inverse(dict(base, basis="income per closing unit"), 10.15, 10)["hold"]
