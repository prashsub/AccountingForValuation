"""Opt-in reports never change the established issuer screen."""

import json
from datetime import date

import pytest

from valuation.index_market import frozen, specialist_row
from valuation.index_model import screen
from valuation.index_screen import digest
from valuation.index_sources import encoded

AT = date(2026, 12, 30)
ITEM = dict(symbol="TEST", company="Test", cik="0000000001", classes=1,
            industry="Tools", sector="Industrials")


def year(y=2025, **values):
    return dict(start=f"{y}-01-01", end=f"{y}-12-31", filed=f"{y+1}-02-02",
                accession=f"0000000001-{str(y+1)[2:]}-000001", values=values,
                flags=[], missing={k: "absent" for k in (
                    "preferred_shares", "preferred_issued_shares", "preferred_dividends"
                ) if k not in values}, senior_evidence=False)


def test_specialist_scope():
    years = [year(net_income=12, cash_flow=15, dividends_paid=10), year(2024, parent_equity=100)]
    bank = ITEM | {"sector": "Financials"}
    reit = ITEM | {"industry": "Office REITs"}
    first = specialist_row(bank, years)
    assert first["parent_return"] == .12 and first["parent_residual_10"] == 2
    second = specialist_row(reit, years)
    assert second["cash_flow_over_common_dividends"] == 1.5
    assert "parent_return" not in second and "anchor" not in first
    assert not screen(bank, years)["benchmarks"]
    years[1]["flags"] = ["amendment"]
    assert "parent_return" not in specialist_row(bank, years)
    years[0]["values"]["dividends_paid"] = 0
    assert "cash_flow_over_common_dividends" not in specialist_row(reit, years)
    years[0]["flags"] = ["competing filings"]
    assert "cash_flow" not in specialist_row(reit, years)


def pack(folder):
    items = [ITEM | dict(symbol=f"T{i}", cik=str(i).zfill(10)) for i in range(1, 501)]
    years = [year(basic_eps=10, parent_equity=500, closing_shares=10, preferred=0)]
    a = {x["cik"]: dict(years=years if i == 0 else []) for i, x in enumerate(items)}
    rows = [screen(x, a[x["cik"]]["years"]) for x in items]
    m = {"standalone_sha256": digest(encoded(rows)), "cutoff": AT.isoformat()}
    run = folder / digest(encoded(dict(manifest=m, records=a, results=rows)))
    run.mkdir()
    for name, data in [("annual", a), ("screen", rows), ("manifest", m)]:
        (run / f"{name}.json").write_bytes(encoded(data))
    return run


def test_immutable_input(tmp_path):
    run = pack(tmp_path)
    assert len(frozen(run)[1]) == 500
    p = run / "screen.json"
    rows = json.loads(p.read_bytes())
    rows[0]["eps"] *= 2
    p.write_bytes(encoded(rows))
    with pytest.raises(ValueError):
        frozen(run)


def package():
    security = ITEM["cik"] + ":Nasdaq:common"
    date_text = "2026-12-18"
    stamp = "2026-12-21T20:00:00+00:00"
    grant = dict(local=True, derived=True, terms="https://example.org/terms",
                 automation=False, reputable=True)
    proof = "https://example.org/issuer"
    item = dict(
        symbol="TEST", security=security, date=date_text, accession=year()["accession"],
        instrument=dict(security=security, symbol="TEST", currency="USD", basis="raw",
                        last_split="2022-01-01", through=date_text, identity_source=proof,
                        split_source=proof, distribution_source=proof,
                        entitlement="unchanged", session=date_text, reviewed=stamp),
        same_claim=True, events_checked=True, split_checked=True,
        eps_error=.005, book_error=.1,
        receipts=[dict(source="exchange", origin="one", locator="https://example.org/export",
                       mode="export", rights=grant, session=date_text, basis="raw",
                       currency="USD", security=security, symbol="TEST", kind="session close",
                       observed=stamp, close="180.00")])
    return item, {"one": grant}


def test_research_receipts_and_withdrawal():
    from valuation.index_market import match
    item, grants = package()
    s = screen(ITEM, [year(basic_eps=10, parent_equity=500, closing_shares=10, preferred=0)])

    def check(quote, rights=grants, stock=s):
        return match(stock, quote, rights, "2026-12-18", AT)

    good = check(item)
    assert good["tier"] == "B" and good["premium_10"] == 80
    assert good["growth_10"] == pytest.approx(.1 - 5 / 130)
    for rate in (8, 10, 12):
        assert 50 + (10 - rate / 2) / (rate / 100 - good[f"growth_{rate}"]) == pytest.approx(180)
    limited = check(item, stock=screen(ITEM, [year(basic_eps=10)]))
    assert limited["premium_10"] == 80 and "growth_10" not in limited
    assert "premium_10" not in check(item, {})
    assert check(item) == good
    for changes in (dict(accession="other"), dict(security="0000000002:NYSE:common"),
                    dict(events_checked=False), dict(same_claim=False), dict(date="2026-12-17"),
                    dict(instrument=item["instrument"] | {"last_split": "2026-04-01"}),
                    dict(receipts=[item["receipts"][0] | {"mode": "manual"}]),
                    dict(receipts=[item["receipts"][0] | {"basis": "adjusted"}]),
                    dict(receipts=[item["receipts"][0] | {"observed": "2026-12-22T01:00:00Z"}])):
        assert "premium_10" not in check(item | changes)


def test_one_session_ranking_and_replay(tmp_path):
    from valuation.index_market import run
    run_dir = pack(tmp_path)
    out = tmp_path / "out"
    item, grants = package()
    item["symbol"] = item["instrument"]["symbol"] = item["receipts"][0]["symbol"] = "T1"

    def batch(items, rights):
        return run(run_dir, out, "2026-12-18", items, rights)

    first = batch([item], grants)
    assert first["coverage"]["priced"] == first["coverage"]["inverted"] == 1
    assert first == batch([item], grants)
    assert batch([item], {})["coverage"]["priced"] == 0
    assert batch([], grants)["coverage"]["inverted"] == 0
    assert batch([item], grants) == first
    with pytest.raises(ValueError):
        batch([item, item], grants)
    with pytest.raises(ValueError):
        run(run_dir, out, "2026-12-25", [], grants)
    assert (out / "latest").read_text().strip() == first["id"]

def test_rank_is_fraction_not_dollars_and_breaks_ties_by_symbol():
    from valuation.index_market import ranked
    rows = [dict(symbol=s, fraction_10=f, premium_10=p) for s, f, p in (
        ("A", .5, 5), ("B", -.1, -1), ("C", .2, 2), ("D", .2, 1))]
    assert [x["symbol"] for x in ranked(rows[::-1] + [{"symbol": "U"}])] == list("BCDA")
    assert all("rank" not in x for x in rows)


def test_receipt_conflict_review_timing_and_boundaries():
    from valuation.index_market import match
    item, grants = package()
    s = screen(ITEM, [year(basic_eps=10, parent_equity=500, closing_shares=10, preferred=0)])
    p = item["receipts"][0]
    other = p | dict(source="other", origin="two", locator="https://example.org/two")
    grants["two"] = grants["one"]

    def check(change):
        return match(s, item | change, grants, "2026-12-18", AT)

    assert check(dict(receipts=[p, other]))["tier"] == "A"
    assert "premium_10" not in check(dict(receipts=[p, other | dict(close="180.01")]))
    assert "premium_10" not in check(dict(receipts=[p | dict(source=" ")]))
    assert "premium_10" not in check(dict(instrument=item["instrument"] | dict(through="2027-01-01")))
    assert "growth_10" not in check(dict(book_error=None))
    assert "premium_10" in check(dict(book_error=None))
    assert "premium_10" not in check(dict(instrument=item["instrument"] | dict(entitlement="detached")))

def test_exact_price_gap_agrees_across_earnings_and_book():
    from valuation.index_market import match, ranked
    item, grants = package()
    item["receipts"][0]["close"] = "12.30"
    rows = []
    for symbol, values in (("B", dict(parent_equity=1000, closing_shares=10, preferred=0)),
                           ("A", {})):
        item["symbol"] = item["instrument"]["symbol"] = item["receipts"][0]["symbol"] = symbol
        s = screen(ITEM | {"symbol": symbol}, [year(basic_eps=1.23, **values)])
        rows.append(match(s, item, grants, "2026-12-18", AT))
    assert all(r["fraction_10"] == r["premium_10"] == 0 for r in rows)
    assert [r["symbol"] for r in ranked(rows)] == ["A", "B"]
