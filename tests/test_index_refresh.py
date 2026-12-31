"""Regression checks for offline refresh and optional history review."""

import json
from zipfile import ZipFile

import pytest

from valuation import index_history as ih
from valuation import index_refresh as rf

CUT = "2026-11-12"
END = "2026-09-30"


def test_refresh_quarter_excludes_same_day_and_ytd():
    def fact(start, filed, value):
        return dict(accn="0000000001-26-000001", form="10-Q", filed=filed, end=END,
                    start=start, val=value)
    values = [fact("2026-07-01", "2026-11-01", 1), fact("2026-01-01", "2026-11-01", 3),
              fact("2026-07-01", CUT, 9)]
    doc = {"facts": {"us-gaap": {"EarningsPerShareBasic": {"units": {"USD/shares": values}}}}}
    q = rf.quarterly(doc, rf.day(CUT))
    assert q["values"] == {"basic_eps": 1}
    assert "missing parent_equity" in q["flags"]
    values.append(fact("2026-07-01", "2026-11-01", 2))
    assert "basic_eps" not in rf.quarterly(doc, rf.day(CUT))["values"]
    values.append(dict(values[0], form="10-Q/A", filed="2026-11-09", accn="0000000001-26-000002"))
    assert "review filing" in rf.quarterly(doc, rf.day(CUT))["flags"]


def test_refresh_comparative_history_keeps_losses_and_rejects_gaps():
    periods, values = [], []
    for year in range(2025, 2020, -1):
        acc, filed = str(year), f"{year+1}-02-15"
        periods.append(dict(accession=acc, filed=filed, flags=[], end=f"{year}-12-31",
                            values=dict(basic_eps=year-2023)))
        values.append(dict(form="10-K", fp="FY", filed=periods[min(2, len(periods)-1)]["filed"],
                           accn=str(max(2023, year)), start=f"{year}-01-01", end=f"{year}-12-31",
                           val=year-2023))
    doc = {"facts": {"us-gaap": {"EarningsPerShareBasic": {"units": {"USD/shares": values}}}}}
    assert [r["eps"] for r in rf.five_years(doc, periods)] == [2, 1, 0, -1, -2]
    periods[2]["flags"] = ["subsequent split"]
    assert not rf.five_years(doc, periods)
    periods[2]["flags"] = []
    values.append(dict(values[-1], val=3))
    assert not rf.five_years(doc, periods)
    del values[-2:]
    assert not rf.five_years(doc, periods)


def test_refresh_ledger_classifies_lost_revised_and_removed():
    rec = dict(symbols="X", annual=dict(end=END, flags=[]), quarter=dict(end=END, flags=[]))
    nxt = dict(rec, annual=dict(end=END, flags=["amendment"]), quarter=None)
    x, y = rf.ledger({"1": rec, "2": rec}, {"1": nxt})
    assert (x["annual"], x["quarter"], y["membership"]) == ("revised", "lost", "removed")
    assert rf.change({"end": END}, {"end": "2026-06-30"}) == "regressed"


def test_refresh_zip_rollforward_and_damage(monkeypatch, tmp_path):
    folder = tmp_path / "input" / "runs" / "seed"
    out = tmp_path / "new"
    facts = tmp_path / "bulk.zip"
    stocks = [dict(symbol="X", cik="0000000001")]
    monkeypatch.setattr(rf, "frozen", lambda _: (dict(roster_as_of=CUT), stocks, {}))

    def write(cik):
        with ZipFile(facts, "w") as z:
            if cik:
                z.writestr("CIK0000000001.json", json.dumps(dict(cik=cik, facts={})))
    write(1)
    initial = rf.run(folder, facts, CUT, out)
    path = out / "runs" / initial["snapshot"]
    replay = rf.run(folder, facts, CUT, out, path)
    assert replay["snapshot"] == path.name and replay["reused"] == 1
    write(2)
    with pytest.raises(ValueError, match="CIK"):
        rf.run(folder, facts, CUT, out, path)
    write(None)
    latest = rf.run(folder, facts, CUT, out, path)
    assert latest["snapshot"] != path.name and latest["annual"] == {"missing": 1}
    with pytest.raises(ValueError, match="backwards"):
        rf.run(folder, facts, "2026-11-01", out, path)
    (path / "statements.json").write_bytes(b"{}")
    with pytest.raises(ValueError, match="invalid statement"):
        rf.run(folder, facts, CUT, out, path)
    assert (out / "latest").read_text().strip() == latest["snapshot"]


def test_history_permission_and_withdrawal(monkeypatch, tmp_path):
    grant = ih.grant_for({"snapshot": "a"}, {"permit": True}, CUT)
    assert grant != ih.grant_for({"snapshot": "b"}, {"permit": True}, CUT)
    assert grant != ih.grant_for({"snapshot": "a"}, {}, CUT)

    def prior(*args):
        assert not args[-1]
        return False, []
    monkeypatch.setattr(ih.ex, "compute", prior)
    assert ih.compute(tmp_path, None, [], CUT, *([{"x": 1}] * 14), None, {}, {}) == (False, [])


def test_history_rejects_unreconciled_claim_and_invalid_cover():
    with pytest.raises(ValueError):
        ih.tie(dict(components=dict(common=2, retained=1, oci=0)), dict(values=dict(parent_equity=2)))
    with pytest.raises(ValueError):
        ih.annual_count({}, dict(end=END, filed=CUT),
                        dict(shares=100, stamp=CUT, count="printed cover",
                             classes=[50, 49], equal_eps=True), {})


def test_refresh_age_and_ordinal_are_not_filing_revisions():
    record = dict(end=END, flags=[], evidence={"basic_eps": [dict(index=1, value=1)]})
    assert rf.change(record, dict(record, flags=["stale quarter"])) == "aged"
    assert rf.change(record, dict(record, evidence={"basic_eps": [dict(index=9, value=1)]})) == "unchanged"
    assert rf.change(record, dict(record, evidence={"basic_eps": [dict(index=9, value=2)]})) == "revised"
