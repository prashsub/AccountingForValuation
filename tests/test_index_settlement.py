"""Offline checks with miniature, explicitly fictional settlement exports."""

from zipfile import ZipFile

import pytest

from valuation.index_settlement import archive, basis_hold, candidates, HEADER


def bundle(folder, settlement="20261113", close="23.50", total=1, symbol="TEST"):
    p = folder / "cnsfails202611a.zip"
    with ZipFile(p, "w") as z:
        z.writestr(p.stem + ".txt", "\n".join([
            HEADER, f"{settlement}|123456789|{symbol}|1|TEST CORP COM|{close}",
            "Trailer record count 1", f"Trailer total quantity of shares {total}",
        ]))
    return p


def test_settlement_previous_session_and_missing_marker(tmp_path):
    assert archive(bundle(tmp_path))[0]["session"] == "2026-11-12"
    row = archive(bundle(tmp_path, "20261102", "."))[0]
    assert row["session"] == "2026-10-30" and row["close"] is None
    assert archive(bundle(tmp_path, close="0.01"))[0]["close"] is None
    for edits in [dict(total=2), dict(settlement="20261107"), dict(close="NaN"),
                  dict(close="0.00"), dict(settlement="20261116")]:
        with pytest.raises(ValueError):
            archive(bundle(tmp_path, **edits))


def test_settlement_rejects_changed_identity(tmp_path):
    rows = archive(bundle(tmp_path))
    assert "TEST" in candidates(rows, {"TEST"})
    with pytest.raises(ValueError):
        candidates(rows + rows, {"TEST"})
    for edit in [dict(cusip="999999999"), dict(description="OTHER")]:
        later = dict(rows[0], session="2026-11-13", **edit)
        assert "TEST" not in candidates(rows + [later], {"TEST"})


def test_settlement_share_change_is_not_an_adjustment():
    stock = {"end": "2025-12-31"}
    values = {"closing_shares": 100}
    def hold(n, filed="2026-10-30"):
        points = [["2026-09-30", filed, n]]
        return basis_hold(stock, values, points, "2026-11-12")
    assert not hold(105)
    assert hold(105, "2026-11-13")
    assert hold(2500) and hold(75) and hold(125)

def test_pinned_approval_and_gap(tmp_path):
    from valuation.index_settlement import approve, compare_row, ORIGIN
    from valuation.index_sources import encoded
    from valuation.index_screen import digest
    r = dict(run="abc", version="settlement-gap-1", files={"archive": "hash"},
             origin=ORIGIN, observed="2026-12-30T12:00:00Z", reviewed="2026-12-30T12:00:01Z",
             rights=dict(local=True, derived=True, terms="https://www.sec.gov/terms",
                         automation=False, reputable=True))
    grant = dict(review_sha256=digest(encoded(r)), origin=ORIGIN, rights=r["rights"])
    assert approve(r, grant, "abc", r["files"], "2026-12-30")
    assert not approve(r, {}, "abc", r["files"], "2026-12-30")
    for bad in (dict(run="old"), dict(files={}), dict(reviewed="2027-01-01T12:00:00Z")):
        with pytest.raises(ValueError):
            approve(r | bad, grant, "abc", r["files"], "2026-12-30")
    x = dict(symbol="TEST", eps=2.35, company="Test", cik="0000000001", classes=1,
             accession="test", filed="2026-08-01", end="2026-06-30", benchmarks=[1])
    p = archive(bundle(tmp_path))[0]
    info = dict(cik=x["cik"], company=x["company"], accession="test", description=p["description"],
                cusip=p["cusip"], decision="match", points=[["2026-09-30", "2026-10-10", 100]])
    def result(stock=x, point=p, review=info):
        return compare_row(stock, {"basic_shares": 100}, point, review)
    assert result()["fraction_10"] == result()["premium_10"] == 0
    assert result(point=p | dict(close="47.00"))["fraction_10"] == .5
    assert "growth_10" not in result()
    assert "close" not in result(stock=x | dict(filed=p["session"]))
    assert "close" not in result(review=info | dict(decision="pending"))
    assert "close" not in result(review=info | dict(cusip="other"))
    assert "close" not in result(review=info | dict(block_from="2026-11-12"))
    assert "close" not in result(point=p | dict(close=None))

def test_separate_settlement_run_revoke_and_replay(tmp_path, monkeypatch):
    import json
    from valuation import index_settlement as sec
    folder = tmp_path / "annual" / "runs" / "key"
    out = tmp_path / "private"
    stock = dict(symbol="TEST", cik="1", company="Test", filed="2026-10-15", classes=1,
                 end="2026-06-30", accession="file", eps=3, benchmarks=[1])
    records = {"1": {"years": [{"values": {"basic_shares": 100}}]}}
    monkeypatch.setattr(sec, "frozen", lambda f: (dict(cutoff="2026-12-30"), [stock], records))
    z = bundle(tmp_path)
    item = dict(company="Test", cik="1", accession="file", decision="match",
                cusip="123456789", description="TEST CORP COM",
                points=[["2026-09-30", "2026-10-10", 100]])
    review = dict(entries={"TEST": item}, run="key", files={z.name: sec.sha(z)},
                  version=sec.VERSION, origin=sec.ORIGIN, observed="2026-11-30T10:20:00Z",
                  reviewed="2026-12-15T12:30:00Z", rights=dict(local=True, derived=True,
                  terms="https://www.sec.gov/terms", automation=False, reputable=True))
    grant = dict(review_sha256=sec.digest(sec.encoded(review)), origin=sec.ORIGIN,
                 rights=review["rights"])

    def trial(g=grant, target=out, session="2026-11-12"):
        key = sec.run(folder, [z], review, g, session, target)["id"]
        assert (target / "latest").read_text().strip() == key
        return target / "runs" / key

    first = trial()
    assert json.loads((first / "coverage.json").read_bytes())["priced"] == 1
    assert b"-6.5" in (first / "shortlist.csv").read_bytes()
    withdrawn = trial({})
    for name in ("comparisons", "shortlist", "history"):
        assert b"23.50" not in (withdrawn / (name + ".csv")).read_bytes()
    assert trial() == first
    with pytest.raises(ValueError):
        trial(target=folder.parent.parent)
    with pytest.raises(ValueError):
        trial(session="2026-11-14")
    with pytest.raises(ValueError):
        trial(dict(grant, rights=dict(grant["rights"], local=False)))
    item["decision"] = "pending"
    with pytest.raises(ValueError):
        trial()
