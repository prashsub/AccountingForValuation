"""Offline tests for a dated price refresh of a fixed research cohort."""
import pytest

from valuation import index_followup as review


def example():
    return dict(symbol="X", company="Example", cik="0000000001", as_of="2026-11-25",
                annual_accession="original", earnings_accession="quarter", earnings_filed="2026-11-06",
                annual_filed="2026-02-05", book_end="2026-09-30", book_per_share=40,
                shares=100, eps=8, roe_end_proxy=.2, equity_basis="common", share_basis="reported",
                earnings_basis="TTM", ttm_hold="", book_hold="", earnings_hold="", classes=1,
                industry="Chemicals", sector="Materials", aliases_used="")


def test_split_scales_price_book_and_earnings_together():
    row = example()
    point = review.measure(row, 50, 1)
    split = review.measure(row, 6.25, 8)
    assert split["growth_10"] == pytest.approx(point["growth_10"])
    assert split["anchor_10"] * 8 == point["anchor_10"]
    assert split["book_per_share"] * 8 == row["book_per_share"]
    assert row["eps"] == 8 and split["eps"] == 1
    assert split["shares"] == 800
    with pytest.raises(ValueError):
        review.measure(row, 10, 0)


def test_measure_never_backfills_a_missing_quote():
    result = review.measure(example(), None, 1)
    assert result["anchor_10"] == 80 and result["close"] is None
    assert result["premium_10"] is result["growth_10"] is None

def quote():
    return dict(symbol="X", cik="0000000001", company="Example", split=1, basis="raw",
                security="0000000001:NYSE:common", session="2026-11-25", currency="USD",
                kind="session close", same_claim=True, close="42.50", accession="quarter",
                through="2026-11-25", events_checked=True, entitlement="unchanged",
                locator="https://example.org/evidence/1", locator_detail="portfolio, line X", observed="2026-12-01T12:00:00+00:00",
                split_source="https://example.org/split", event_source="https://example.org/event",
                identity_source="https://example.org/identity")


def test_baseline_date_identity_and_share_checks():
    prior = {"price_session": "2026-11-12"}
    view = dict(years=[dict(end="2025-12-31", values={"basic_shares": 100})], counts=[])

    def check(row, item):
        return review.check_point(row, view, item, prior, "2026-12-30")

    assert not check(example(), quote())
    assert check(dict(example(), earnings_hold="missing"), quote()) == "missing"
    assert "detached" in check(example(), dict(quote(), entitlement="detached"))
    split = dict(quote(), split=8, ex_date="2026-11-20", old_unit_accession="quarter")
    assert not check(example(), split)
    for item in [dict(split, ex_date="2026-11-21"), dict(split, split=1),
                 dict(quote(), accession="other"), dict(quote(), same_claim=False),
                 dict(quote(), security="0000000002:NYSE:common"), dict(quote(), symbol="Y"),
                 dict(quote(), session="2026-11-12"), dict(quote(), session="2026-12-31"),
                 dict(quote(), basis="adjusted"), dict(quote(), events_checked=False)]:
        with pytest.raises(ValueError):
            check(example(), item)
    with pytest.raises(ValueError):
        check(dict(example(), earnings_filed=quote()["session"]), quote())


def test_permission_digest_issuer_and_source(tmp_path):
    from valuation.index_sources import encoded, sha
    item = tmp_path / "receipt.json"
    grant = tmp_path / "authority.json"
    rights = dict(automation=False, local=True, derived=True, reputable=True, terms="https://example.org")
    q = dict(quote(), rights=rights, origin="sample", mode="export", source="sample",
             locator="https://example.org/evidence/1")
    item.write_bytes(encoded({"0000000001": q}))
    doc = dict(study="pinned", cutoff="2026-12-30", enabled=True, policy=review.VERSION,
               private=True, hosts={"sample": ["example.org"]}, paths={"sample": "/evidence/"},
               file=item.name, digest=sha(item), origins={"sample": rights})
    grant.write_bytes(encoded(doc))
    assert review.permit(grant, "pinned", doc["cutoff"])[0]["0000000001"] == q
    with pytest.raises(ValueError):
        review.permit(grant, "different", doc["cutoff"])
    grant.write_bytes(encoded(dict(doc, origins={})))
    with pytest.raises(ValueError):
        review.permit(grant, "pinned", doc["cutoff"])
    grant.write_bytes(encoded(doc))
    item.write_bytes(encoded({"0000000001": dict(q, close="10.00")}))
    with pytest.raises(ValueError):
        review.permit(grant, "pinned", doc["cutoff"])
    grant.write_bytes(encoded(dict(doc, enabled=False)))
    assert review.permit(grant, "pinned", doc["cutoff"]) == ({}, None)


def test_price_and_earnings_bridge_uses_new_units():
    prior = dict(example(), eps=6, price_session="2026-11-12", close=50, capitalization_10=60)
    view = dict(row=example(), years=[dict(end="2025-12-31", values={"basic_shares": 100})], counts=[])
    item = dict(quote(), split=2, close="23.00", ex_date="2026-11-20", old_unit_accession="quarter")
    report, cases = review.analyze(view, item, prior, "2026-12-30", review.scenarios.Policy())
    assert report["earnings_effect"] == 10 and report["price_effect"] == 2
    assert report["price_return"] == pytest.approx(-.08)
    assert report["break_even_eps"] == pytest.approx(2.3)
    assert len(cases) == 3 and all(x["bounded_hold"] for x in cases)
