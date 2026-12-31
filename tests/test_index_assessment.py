"""Offline invariants for the combined assessment."""

import pytest

from valuation import index_assessment as ua


def test_unified_held_inverse_keeps_anchor_and_signed_price_gap():
    data = ua.scenarios(2, 15, 16, {"hold_10": "model limit"})
    assert data["anchor_10"] == pytest.approx(20)
    assert data["residual_10"] == pytest.approx(.5)
    assert data["premium_10"] == pytest.approx(-4)
    assert data["premium_fraction_10"] == pytest.approx(-.25)
    assert data["growth_10"] is None and data["hold_10"] == "model limit"


def test_unified_interval_never_becomes_common_book():
    data = ua.scenarios(2, None, 25, {"low_10": "0", "high_10": ".04"})
    assert data["capitalization_10"] == 20 and data["growth_10"] is None
    assert data["anchor_10"] is data["residual_10"] is None
    assert data["low_10"] == 0
    assert ua.category(False, data, True) == "B"


def test_unified_availability_has_one_category_and_respects_pause():
    data = ua.scenarios(2, 10, None, {})
    assert data["premium_10"] is None
    assert ua.category(False, data, True) == "C"
    assert ua.category(True, data, True) == "E"
    data = ua.scenarios(None, None, None, {})
    assert ua.category(False, data, True) == "D"
    assert ua.category(False, data, False) == "E"


def test_unified_refuses_wrong_price_and_partial_interval():
    with pytest.raises(ValueError):
        ua.scenarios(2, 10, 25, {"growth_10": "0.02", "low_10": "0", "high_10": ".04"})
    with pytest.raises(ValueError):
        ua.scenarios(2, None, 25, {"low_10": "0"})


def test_unified_withdrawal_skips_private_replay(tmp_path):
    path = tmp_path / "inputs.json"
    path.write_text('{"history-grant": null}')
    assert ua.replay(path, None, None, None, None) == ({}, None)
    assert ua.replay(None, None, None, None, None) == ({}, None)


def test_unified_standalone_remains_when_close_unlinked():
    base = dict(cik="0000000001", symbol="X", company="Example", sector="Industry",
                industry="Products", classes=1, eps=2, benchmarks=[], end="2025-12-31")
    market = dict(cik=base["cik"], symbol="X", company="Example", industry="Products",
                  close="25", session="2026-11-12", filed="2026-02-15", accession="original",
                  interim_filed="", share_date="", book="", ceiling_per_share="", extension="",
                  after="held", hold_10="closing shares unresolved")
    item = ua.assess(base, [], market, market["session"])
    assert item["category"] == "C" and item["capitalization_10"] == 20
    assert item["comparison"] == "unlinked" and item["premium_10"] is None
    for change in (dict(filed=market["session"]), dict(symbol="Y"), dict(cik="0000000002")):
        with pytest.raises(ValueError):
            ua.assess(base, [], dict(market, **change), market["session"])


def test_unified_exclusive_cutoff_and_duplicate_classes():
    cut = ua.day("2026-11-12")
    stock = dict(cik="0000000001", symbol="X", company="Example", sector="Industry",
                 industry="Products", classes=2)
    with pytest.raises(ValueError):
        ua.independent([stock], {stock["cik"]: dict(years=[dict(filed=str(cut))])}, cut)
    records = {stock["cik"]: dict(years=[])}
    screens = ua.independent([stock, dict(stock, symbol="Y")], records, cut)
    files, summary = ua.report(screens, records, {}, str(cut), {stock["cik"]: {}})
    assert summary["issuers"] == 1 and summary["listings"] == 2
    assert summary["categories"] == {"E": 1}
    assert summary["price_matches"] == 0 and "comparison.json" not in files


def test_unified_tampered_result_never_replaces_latest(tmp_path):
    files = {"report": b"approved"}
    key = ua.commit(tmp_path, files)
    assert ua.commit(tmp_path, files) == key
    (tmp_path / "runs" / key / "report").write_bytes(b"unexpected")
    newest = ua.commit(tmp_path, {"report": b"new"})
    with pytest.raises(ValueError):
        ua.commit(tmp_path, files)
    assert (tmp_path / "latest").read_text().strip() == newest


def test_unified_conflicting_market_evidence_is_rejected():
    with pytest.raises(ValueError):
        ua.scenarios(2, 10, 25, {"low_10": "0", "high_10": ".04", "hold_10": "refused"})
    with pytest.raises(ValueError):
        ua.scenarios(2, 10, 25, {"residual_10": "1.4"})
    with pytest.raises(ValueError):
        ua.number("nan")


def test_unified_points_reprice_at_each_hurdle():
    eps, book, price = 3, 10, 25
    evidence = {}
    for n in (8, 10, 12):
        growth = (n / 100 * price - eps) / (price - book)
        evidence.update({f"growth_{n}": growth, f"low_{n}": growth - .001,
                         f"high_{n}": growth + .001})
    result = ua.scenarios(eps, book, price, evidence)
    assert ua.category(False, result, True) == "A"
    for n in (8, 10, 12):
        assert result[f"anchor_{n}"] == pytest.approx(100 * eps / n)
        assert result[f"premium_{n}"] + result[f"anchor_{n}"] == pytest.approx(price)


def test_unified_comparison_excludes_retrospective_metadata():
    quote = dict(close="16.00", session="2026-11-12", accession="prior",
                 superseding="later-filing", review_reason="Newer annual filed after the session",
                 note="retrospective", shares="20", line="8")
    result = ua.comparison_evidence({"1": quote, "2": dict(close="")})
    assert result == {"1": dict(close="16.00", session="2026-11-12",
                                accession="prior", shares="20", line="8")}
    assert quote["superseding"] == "later-filing"


def test_unified_empty_price_does_not_count_as_a_match():
    base = dict(cik="0000000001", symbol="X", company="Example", sector="Industry",
                industry="Products", classes=1, eps=2, benchmarks=[], end="2025-12-31")
    row = dict(cik=base["cik"], symbol="X", company="Example", industry="Products",
               close="", book="", ceiling_per_share="", extension="", after="held")
    item = ua.assess(base, [], row, "2026-11-12")
    assert ua.summarize([item])["price_matches"] == 0
    assert item["close"] is None
