"""Fictional cases for the optional historical growth screen."""

import pytest

from valuation.index_implied import cover


def test_cover_requires_same_annual_and_unique_nearby_shares():
    x = dict(end="2025-12-31", filed="2026-02-19", accession="annual", cik="0000000001")
    p = dict(accn="annual", filed=x["filed"], form="10-K", end="2026-01-30", val=103)
    def get(*facts):
        data = {"units": {"shares": facts}}
        doc = dict(cik=1, facts={"dei": {"EntityCommonStockSharesOutstanding": data}})
        return cover(doc, x, 100)

    assert get(p) == ("2026-01-30", 103)
    for edit in (dict(val=106), dict(val=0), dict(form="10-Q"), dict(accn="other"),
                 dict(filed="2026-02-18"), dict(end="2026-02-22"), dict(end="2025-10-30")):
        assert get(p | edit) is None
    assert get(p, p | dict(val=104)) is None


def test_residual_sensitivity_reprices_and_keeps_intervals_separate():
    from valuation.index_implied import solve

    value = solve(10, 2, 30, 10, "annual")
    assert value["growth"] == pytest.approx(.05)
    assert value["low"] < .05 < value["high"]
    assert solve(10, 2, 18, 10, "annual")["growth"] < 0
    assert solve(10, 2, 20, 10, "annual")["growth"] == pytest.approx(0)
    bounds = solve(10, 2, 30, 10, "parent bound")
    assert "growth" not in bounds and bounds["low"] < .034 and bounds["high"] > .05
    assert "hold" in solve(10, 1, 30, 10, "annual")
    assert "hold" in solve(10, .5, 30, 10, "annual")
    assert "hold" in solve(10, .5, 8, 10, "parent bound")
    assert "hold" in solve(10, 2, 10.03, 10, "annual")
    assert "hold" in solve(10, 2, 10.4, 10, "cover")
    assert "hold" in solve(10, 40, 11, 10, "annual")


def test_no_assumed_zero_claim_or_weighted_share_substitution():
    from valuation.index_implied import basis

    x = dict(benchmarks=[1], end="2025-12-31", reason="closing shares unresolved")
    v = dict(basic_shares=100, parent_equity=1000)
    keys = ("preferred", "preferred_shares", "preferred_issued_shares", "preferred_dividends")

    def result(values, point=None, senior=False):
        y = dict(values=values, missing={k: "absent" for k in keys if k not in values},
                 senior_evidence=senior)
        return basis(x, y, point)

    assert "hold" in result(v)
    point = ("2026-01-30", 100)
    assert result(v, point)["method"] == "cover bound"
    assert "book" not in result(v, point)
    assert result(v | dict(preferred=0), point)["method"] == "cover"
    assert "hold" in result(v | dict(preferred=1), point)
    assert "hold" in result(v, point, True)
    assert "hold" in result(v | dict(parent_equity=-1), point)


def test_growth_permission_is_separate_and_withdrawable(tmp_path, monkeypatch):
    import csv
    from zipfile import ZipFile
    from valuation import index_implied as mod

    path = tmp_path / "cnsfails202611a.zip"
    with ZipFile(path, "w") as z:
        z.writestr(path.stem + ".txt", "\n".join([
            mod.settlement.HEADER, "20261113|123456789|T1|1|TEST CORP COM|30.00",
            "Trailer record count 1", "Trailer total quantity of shares 1",
        ]))
    annual = tmp_path / "screen" / "runs" / "annual"
    facts = tmp_path / "facts.zip"
    with ZipFile(facts, "w"):
        pass
    data = dict(cutoff="2026-12-30", companyfacts_sha256=mod.sha(facts), roster_as_of="2026-12-27")
    stocks = [dict(symbol=f"T{i}", cik=str(i), company="Test", industry="Tools",
                   benchmarks=[], classes=1, reason="no comparable annual filing") for i in range(1, 501)]
    stocks[0].update(accession="annual", filed="2026-02-10", end="2025-12-31", eps=2,
                     reason=None, benchmarks=[1], book_proxy=10, shares=100, preferred_source="preferred")
    records = {s["cik"]: dict(years=[]) for s in stocks}
    records["1"]["years"] = [dict(values=dict(closing_shares=100))]
    monkeypatch.setattr(mod.settlement, "frozen", lambda f: (data, stocks, records))
    entry = dict(company="Test", cik="1", accession="annual", decision="match",
                 cusip="123456789", description="TEST CORP COM",
                 points=[["2026-09-30", "2026-10-10", 100]])
    review = dict(version=mod.settlement.VERSION, run=annual.name, origin=mod.settlement.ORIGIN,
                  rights=dict(local=True, derived=True, terms="https://www.sec.gov/terms",
                              automation=False, reputable=True), entries={"T1": entry},
                  observed="2026-12-01T00:00:00Z", reviewed="2026-12-01T12:00:00Z",
                  files={path.name: mod.sha(path)})
    grant = dict(origin=review["origin"], rights=review["rights"],
                 review_sha256=mod.digest(mod.encoded(review)))
    consent = dict(origin=grant["origin"], month="2026-11", scope=mod.VERSION,
                   grant_sha256=mod.digest(mod.encoded(grant)))
    out = tmp_path / "results"

    def replay(g=grant, ok=consent, target=out):
        result = mod.run(annual, facts, [path], "2026-11-12", review, g, ok, target)
        return target / "runs" / result["id"]

    first = replay()
    with (first / "growth.csv").open(encoding="utf-8-sig") as f:
        row, = csv.DictReader(f)
    assert float(row["growth_10"]) == pytest.approx(.05)
    for revoked in (replay(ok={}), replay(g={})):
        assert b"30.00" not in (revoked / "companies.csv").read_bytes()
        for name in ("growth", "history", "bounds"):
            assert len((revoked / (name + ".csv")).read_bytes().splitlines()) == 1
    assert replay() == first
    with pytest.raises(ValueError):
        replay(ok=dict(consent, month="2026-10"))
    with pytest.raises(ValueError):
        replay(target=annual.parent.parent)
    with pytest.raises(ValueError):
        replay(g=dict(grant, origin="other"))
    (first / "growth.csv").write_bytes(b"changed")
    with pytest.raises(ValueError):
        replay()

def test_prior_candidate_does_not_reuse_later_filing():
    from valuation.index_implied import prior_candidate

    x = dict(symbol="T", company="T", cik="1", classes=1, sector="Tools", industry="Tools")
    year = dict(filed="2026-11-12", end="2026-09-30", accession="test", flags=[], values={},
                missing={"basic_eps": "absent"})
    old = year | dict(filed="2025-11-01", end="2025-09-30")
    assert prior_candidate(x, [year], "2026-11-12") == "missing or stale"
    assert prior_candidate(x, [year, old], "2026-11-12") == "basic EPS absent"
    assert prior_candidate(x, [old], "2027-11-12") == "missing or stale"
