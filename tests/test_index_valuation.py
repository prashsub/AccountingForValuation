"""Offline controls for the optional index refresh valuation."""
import pytest

from valuation import index_valuation as iv


def test_refresh_bridge_requires_matched_ytd_and_retains_a_loss():
    year = dict(end="2025-12-31", start="2025-01-01", values={"basic_eps": 2, "basic_shares": 100})
    quarter = dict(end="2026-06-30")
    series = {"basic_eps": [1, 4], "basic_shares": [100, 100]}
    def read(field, start, end):
        return series.get(field, [None, None])[int(start == year["start"])]
    data = iv.bridge(year, quarter, read, {"2025-06-30"})
    assert data["eps"] == -1
    with pytest.raises(ValueError):
        iv.bridge(year, quarter, read, {"2025-03-31"})
    series["basic_shares"][0] = 200
    with pytest.raises(ValueError):
        iv.bridge(year, quarter, read, {"2025-06-30"})

def test_refresh_profile_scopes_tag_fallback_and_forbids_unrelated_amounts(tmp_path):
    from valuation import issuer_profiles as ip
    cik = "0000000001"
    stock = dict(cik=cik, symbol="TEST")
    identity = dict(issuer=cik, venue="venue", instrument="share", claim="common")
    lead = dict(input="TEST", identity=identity, cutoff="2025-01-01", catalog={"reports": []},
                verified_issuer=dict(issuer=cik, source="source", fields={"TradingSymbol": "TEST"}))
    ip.ensure(tmp_path, lead)
    rule = dict(symbol="TEST", security=cik + ":venue:share:common", since="2025-01-01",
                through="2026-01-01", aliases={"basic_eps": "EarningsPerShareBasicAndDiluted"})
    ip.update(tmp_path, cik, lambda doc: doc["classification"].update(bulk=rule))
    policy, info = iv.profile([tmp_path], stock, "2025-06-30")
    assert info["profile_status"] == "scoped policy"
    group = {("EarningsPerShareBasicAndDiluted", "start", "end"): {("USD/shares", 2)}}
    getter = iv.reader(group, policy["aliases"], set())
    assert getter("basic_eps", "start", "end") == 2
    group["EarningsPerShareBasic", "start", "end"] = {("USD/shares", 3)}
    assert getter("basic_eps", "start", "end") == 3
    with pytest.raises(ValueError):
        iv.profile([tmp_path], stock, "2026-05-01")
    rule["aliases"] = {"basic_eps": "CommonStockDividendsPerShareCashPaid"}
    ip.update(tmp_path, cik, lambda doc: doc["classification"].update(bulk=rule))
    with pytest.raises(ValueError):
        iv.profile([tmp_path], stock, "2025-06-30")


def test_refresh_ceiling_never_promoted_and_quote_cannot_change_anchor():
    x = dict(eps=2, book_per_share=10, earnings_hold="", book_hold="", symbol="TEST", cik="X",
             company="test", as_of="2026-11-12", annual_accession="a", ttm_hold="",
             earnings_basis="annual", equity_basis="parent proxy", share_basis="reported",
             aliases_used="", shares=100)
    quote = dict(symbol="TEST", cik="X", company="test", session=x["as_of"], accession="a",
                 close="30", ceiling_per_share="10", file="test", line="1", shares="100")
    before, after = iv.assess(x), iv.assess(x, quote)
    assert before["anchor_10"] == after["anchor_10"] == pytest.approx(20)
    assert after["growth_10"] is None and after["premium_10"] == 10
    assert iv.assess(x, dict(quote, session="2026-11-11"))["close"] is None
    assert iv.assess(x, dict(quote, denominator="converted units"))["close"] is None
    assert iv.assess(x, dict(quote, shares="100000"))["close"] is None

def test_refresh_partial_common_observations_cannot_silently_use_parent_income():
    year = dict(end="2025-12-31", start="2025-01-01",
                values={"basic_eps": 2, "basic_shares": 1000, "net_income": 2000})
    q = dict(end="2026-06-30")
    series = dict(basic_eps=[1.5, 1], basic_shares=[1000, 1000], net_income=[1500, 1000],
                  common_income=[1499, None])
    def read(field, start, end):
        return series[field][int(start == year["start"])]
    data = iv.bridge(year, q, read, {"2025-06-30"})
    assert data["eps"] == 2.5 and data["ttm_net_income"] == 2500
    assert data["income_basis"] == "basic EPS bridge proxy"
    series["common_income"][0] = 1500
    data = iv.bridge(year, q, read, {"2025-06-30"})
    assert data["income_basis"] == "net tied to EPS" and data["rolling_average"] == 1000


def test_refresh_preferred_deduction_and_weighted_average_are_distinct():
    end = "2025-12-31"
    doc = {"facts": {}}
    ann = dict(end=end, accession="original", filed="2026-01-30")
    group = {("StockholdersEquity", None, end): {("USD", 500)}}
    def book(**options):
        return iv.capital(doc, ann, "10-K", group, iv.reader(group, {}, set()), 100, options)
    assert book()["equity_basis"] == "parent proxy"
    assert book()["preferred_amount"] is None
    with pytest.raises(ValueError):
        book(allow_average=False)
    with pytest.raises(ValueError):
        book(allow_parent=False)
    group["PreferredStockValue", None, end] = {("USD", 50)}
    assert book()["book_per_share"] == 4.5
    assert book()["share_basis"] == "weighted average proxy"
    group["PreferredStockValueOutstanding", None, end] = {("USD", 20)}
    with pytest.raises(ValueError):
        book()


def test_refresh_rejects_incompatible_units_and_wrong_accession():
    period = dict(accession="selected", filed="2026-01-30")
    point = dict(**{"accn": "selected", "filed": period["filed"]}, form="10-K",
                 end="2025-12-31", val=10)
    doc = {"facts": {"us-gaap": {"CommonStockSharesOutstanding": {
        "units": {"USD": [point, dict(point, accn="other", val=20)]}}}}}
    group = iv.points(doc, period, "10-K")
    assert len(next(iter(group.values()))) == 1
    with pytest.raises(ValueError):
        iv.reader(group, {}, set())("closing_shares", None, point["end"])


def test_refresh_withheld_growth_preserves_supported_outputs():
    base = dict(earnings_hold="", book_hold="no allocation", eps=2, earnings_basis="annual")
    r = iv.assess(base)
    assert r["capitalization_10"] == 20 and r["anchor_10"] is None
    assert r["growth_10"] is None and r["price_session"] is None
    held = iv.assess(dict(base, eps=-2, earnings_hold="loss"))
    assert held["eps"] == -2 and held["capitalization_10"] is None
