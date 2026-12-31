"""A common close, one documented income bridge, and no replacement of reported facts."""
import pytest

from valuation import index_sustainable as study


def observation():
    return dict(session="2026-12-30", check_session="2026-12-31", last="42.505",
                change="-0.195", high="43.00", low="42.00", open="42.12", close="42.70",
                observed="2026-12-31T17:00:00+00:00", time="16:00:00", currency="USD",
                basis="raw", entitlement="settled-ex", ex="2026-12-01", paid="2026-12-30")


def test_close_requires_same_day_and_exact_next_session_evidence():
    q = observation()
    study.verify(q, q["session"])
    study.verify(dict(q, paid="2027-01-04", entitlement="detached"), q["session"])
    for error in (dict(session="2026-12-29"), dict(check_session="2027-01-04"),
                  dict(low="42.80"), dict(change="-0.196"), dict(close="42.69"),
                  dict(currency="CAD"), dict(basis="adjusted"), dict(paid="2027-01-04"),
                  dict(entitlement="unchanged"), dict(time="17:01:00")):
        with pytest.raises(ValueError):
            study.verify(dict(q, **error), q["session"])


def bridge():
    row = dict(cik="0000000001", earnings_accession="quarter", earnings_end="2026-09-30",
               earnings_basis="TTM", ttm_income=800, rolling_average=100, eps=8,
               earnings_hold="", book_per_share=40)
    item = dict(cik=row["cik"], accession="quarter", end=row["earnings_end"], usd=300,
                kind="net", description="Discontinued net income",
                source="https://www.sec.gov/Archives/edgar/data/1/000000000126000001/test.htm")
    return row, item


def test_only_one_income_bridge_at_matching_vintage():
    row, item = bridge()
    assert study.bridge(row, item)["eps"] == 5
    assert row["eps"] == 8 and row["ttm_income"] == 800
    for error in (dict(accession="other"), dict(end="2025-09-30"), dict(cik="other"),
                  dict(usd=True), dict(usd=0), dict(kind="estimate"), dict(extra=item),
                  dict(source="https://www.sec.gov/Archives/edgar/data/2/test.htm")):
        with pytest.raises(ValueError):
            study.bridge(row, dict(item, **error))
    with pytest.raises(ValueError):
        study.bridge(dict(row, eps=9), item)
    loss = study.bridge(row, dict(item, kind="gross stress", usd=900))
    assert loss["eps"] == -1 and loss["earnings_hold"]


def test_dividend_hold_survives_adjustment_and_split_applies_once():
    row, event = bridge()
    q = dict(observation(), symbol="X", cik=row["cik"], company="Example", split=2,
             security="0000000001:NYSE:common", kind="session close", same_claim=True,
             accession="quarter", through="2026-12-30", events_checked=True,
             locator="https://example.org/all", locator_detail="session", split_source="https://example.org/split",
             event_source="https://example.org/event", identity_source="https://example.org/id",
             ex_date="2026-11-20", old_unit_accession="quarter")
    row.update(symbol="X", company="Example", as_of=q["session"], earnings_filed="2026-11-06",
               annual_accession="annual", annual_filed="2026-02-05", book_end="2026-09-30",
               ttm_hold="", book_hold="", classes=1, industry="Chemicals", sector="Materials",
               aliases_used="", equity_basis="common", share_basis="reported", shares=100)
    prior = dict(row, price_session="2026-11-12", close=50, capitalization_10=80)
    view = dict(row=row, years=[dict(end="2025-12-31", values={"basic_shares": 100})], counts=[])

    def run(item, change):
        return study.cases(view, item, prior, study.scenarios.Policy(), change)

    base, reported, tests = run(q, event)
    assert base["eps"] == 4 and len(reported) == len(tests) == 3
    assert all(x["eps"] == 2.5 and x["book"] == 20 and x["close"] == 42.7 for x in tests)
    _, _, loss = run(q, dict(event, usd=900))
    assert all(x["eps"] == -.5 and x["flat"] is x["implied_growth"] is None for x in loss)
    held, reported, tests = run(dict(q, entitlement="detached", paid="2027-01-04"), event)
    assert held["price_hold"] and all(x["close"] is None for x in reported + tests)


def test_sensitivity_permission_fails_closed(tmp_path, monkeypatch):
    raw, grant = tmp_path / "adjustments.json", tmp_path / "grant.json"
    row, item = bridge()
    raw.write_bytes(study.encoded({row["cik"]: item}))
    grant.write_bytes(study.encoded(dict(sensitivity=study.VERSION, adjustments_sha256=study.follow.sha(raw))))
    params = dict(cutoff="2026-12-30"), tmp_path, grant, None
    monkeypatch.setattr(study.follow, "permit", lambda *_: ({row["cik"]: {}}, study.follow.sha(grant)))
    assert study.access(*params) == ({}, {}, None)
    monkeypatch.setattr(study.follow, "approved", lambda *_: True)
    assert study.access(*params)[1][row["cik"]] == item
    raw.write_text("{}")
    with pytest.raises(ValueError):
        study.access(*params)
