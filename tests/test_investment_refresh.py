"""Investment pipeline boundaries, independent of live data."""
import pytest

from valuation import index_prices as prices


def point(session, price="23.80", symbol="X"):
    return dict(symbol=symbol, cusip="123456789", description="TEST CORP", session=session,
                close=price, settlement="2026-11-30", file="sample.zip", line=2)


def test_latest_observed_close_never_imputes_a_session():
    data = [point("2026-11-25"), point("2026-11-27", None)]
    assert prices.choose(data, "2026-11-27")["session"] == "2026-11-25"
    assert prices.choose(data, "2026-11-27", exact=True) is None
    assert prices.choose(data, "2026-11-24") is None
    assert prices.choose(data, "2026-12-27") is None
    with pytest.raises(ValueError):
        prices.choose(data + [data[0]], "2026-11-27")


def financial():
    return dict(cik="0000000001", symbol="X", company="Test", classes=1, sector="Technology",
                industry="Software", as_of="2026-11-25", annual_filed="2026-02-01",
                earnings_hold="", eps=2, earnings_basis="annual", annual_accession="a",
                share_basis="annual", equity_basis="reported", book_per_share=10, shares=100,
                aliases_used="", ttm_hold="", book_hold="", profile_status="default")


def quote():
    return dict(point("2026-11-25"), cik="0000000001", company="Test", restriction="",
                age_days=0, ceiling=False)


def test_unit_and_event_holds_are_independent_of_flat_earnings():
    x, p = financial(), quote()
    years = [dict(end="2025-12-31", values={"basic_shares": 100})]
    assert not prices.compatibility(x, p, years, [["2026-09-30", p["session"], 200]])
    reason = prices.compatibility(x, p, years, [["2026-09-30", "2026-11-02", 200]])
    held = prices.compare(x, p, reason)
    assert reason and held["close"] is None and held["anchor_10"] == 20
    assert prices.compatibility(x, dict(p, restriction="separation"), years, []) == "separation"
    with pytest.raises(ValueError):
        prices.compatibility(x, dict(p, symbol="Y"), years, [])


def test_reprice_and_separate_capitalization_from_book():
    x, p = financial(), quote()
    result = prices.compare(x, p, "")
    for rate in (8, 10, 12):
        g = result[f"growth_{rate}"]
        assert 10 + (2 - rate / 10) / (rate / 100 - g) == pytest.approx(23.8)
    limited = prices.compare(dict(x, book_per_share=None, book_hold="unresolved"), p, "")
    assert limited["premium_10"] == pytest.approx(3.8)
    assert limited["anchor_10"] is limited["growth_10"] is None
    ceiling = prices.compare(x, dict(p, ceiling=True), "")
    assert ceiling["growth_10"] is None


def test_historical_exception_cannot_hide_losses_or_change_session():
    p = quote()
    original = dict(financial(), close=None, earnings_hold="nonpositive EPS")
    evidence = dict(p, extension="", book=10, accession="a")
    assert prices.supplement(original, evidence, p) is original
    with pytest.raises(ValueError, match="claim mismatch"):
        prices.supplement(dict(original, earnings_hold=""), dict(evidence, line=3), p)


def test_absent_or_withdrawn_permission(tmp_path):
    permit = tmp_path / "grant.json"
    for payload in (None, "{}", '{"enabled":false}'):
        if payload:
            permit.write_text(payload)
        assert prices.window(tmp_path, [], permit, "2026-11-25") == ({}, None)

def test_excess_returns_fade_and_bounded_growth():
    from valuation.index_scenarios import values
    flat = values(10, 2, .1, 5, 0)
    assert flat["flat"] == flat["bounded"] == pytest.approx(20)
    assert flat["fade"] == pytest.approx(10 + sum((1 - i/5)/1.1**(i+1) for i in range(5)))
    assert values(10, 2, .1, 5, .04)["bounded"] > 20
    assert values(10, .6, .1, 5, .04)["bounded"] is None
    assert values(10, 2, .1, 5, None)["bounded"] is None

def test_margin_thresholds_and_history_holds():
    from valuation.index_scenarios import research, support, Policy
    with pytest.raises(ValueError):
        Policy(cap=.08)
    case = dict(fade_margin=.20, flat_margin=.30, earnings_basis="TTM", margin=.2)
    assert research(case)[0] == 1
    assert research(dict(case, fade_margin=.10))[0] == 2
    assert research(dict(case, fade_margin=-.20))[0] == 3
    assert research(dict(case, earnings_basis="annual fallback")) is None
    annual = [dict(parent_equity=10, senior=False, filing_flags="", share_scale_ok=True,
                   basic_shares=100, residual_per_share_10=x) for x in [None, 1, 2, 3, 4]]
    assert support(annual, 10, .05, .04)["bounded_rate"] == .05
    for key, value in (("senior", True), ("residual_per_share_10", -1),
                       ("basic_shares", 200), ("filing_flags", "subsequent split")):
        assert support([*annual[:4], dict(annual[-1], **{key: value})], 10, .05, .04) == {}


def test_conditional_ceiling_never_makes_shortlist():
    from valuation.index_scenarios import scenario, Policy
    x = prices.compare(financial(), dict(quote(), close="8.00", ceiling=True), "")
    case = scenario(x, [], {}, 10, Policy())
    assert case["scenario_hold"] and "fade_margin" not in case

def test_private_diff_requires_two_authorized_markets():
    from valuation.index_investment import changes
    a = dict(financial(), close=10, price_session="2026-11-25", growth_10=.01)
    b = dict(a, close=12, growth_10=.03, price_session="2026-11-27")
    assert changes([a], [b], True)[0]["price_change"] == 2
    assert changes([a], [b], False)[0].get("price_change") is None

def settlement(suffix):
    from valuation.index_settlement import HEADER
    stamp = "20261113" if suffix == "a" else "20261130"
    lines = [HEADER, stamp + "|123456789|X|2|TEST CORP|23.80",
             "Trailer record count 1", "Trailer total quantity of shares 2"]
    return "\n".join(lines)


def test_explicit_download_and_permission_pins(tmp_path):
    import io
    from zipfile import ZipFile
    from valuation.index_acquire import fetch

    class Response(io.BytesIO):
        status = 200
        headers = {}

        def geturl(self):
            return self.url

    sources = {}
    for name in ("companyfacts.zip", "cnsfails202611a.zip", "cnsfails202611b.zip"):
        data = io.BytesIO()
        with ZipFile(data, "w") as z:
            if name == "companyfacts.zip":
                z.writestr("CIK0000000001.json", "{}")
            else:
                z.writestr(name[:-4] + ".txt", settlement(name[-5]))
        sources[name] = data.getvalue()
    calls = []

    def get(request, timeout):
        calls.append(request.full_url)
        reply = Response(sources[request.full_url.split("/")[-1]])
        reply.url = request.full_url
        return reply

    folder, consent = tmp_path / "new", tmp_path / "grant.json"
    agent = "Example research contact@example.org"
    item = dict(cik="0000000001", company="Test", cusip="123456789", description="TEST CORP")
    hashes = {n: prices.digest(b) for n, b in sources.items() if n.startswith("cns")}
    review = prices.encoded(dict(cohort="abc", origin=prices.sec.ORIGIN, entries={"X": item},
                                 archives={"2026-11": hashes}))
    (tmp_path / "review.json").write_bytes(review)
    rights = dict(local=True, derived=True, reputable=True, automation=False, terms="https://www.sec.gov/")
    approval = dict(review="review.json", review_sha256=prices.digest(review), origin=prices.sec.ORIGIN,
                    enabled=True, policy=prices.POLICY, rights=rights, private=True, indicative=True,
                    session="2026-11-12")
    consent.write_bytes(prices.encoded(approval))
    with pytest.raises(ValueError):
        fetch(folder, agent, "abc", "2026-11-12", consent, opener=get)
    assert not calls
    rights["automation"] = True
    consent.write_bytes(prices.encoded(approval))
    facts, files = fetch(folder, agent, "abc", "2026-11-12", consent, opener=get)
    assert facts.is_file() and len(calls) == 3 and "contact@" not in (folder / "receipts.json").read_text()
    quotes, _ = prices.window(tmp_path / "abc", files, consent, "2026-11-12", True)
    assert quotes[item["cik"]]["close"] == "23.80"
    with pytest.raises(ValueError, match="outside authorized"):
        prices.window(tmp_path / "abc", files, consent, "2026-11-27", True)
    files[0].write_bytes(b"modified")
    with pytest.raises(ValueError, match="changed settlement"):
        prices.window(tmp_path / "abc", files, consent, "2026-11-12", True)
    with pytest.raises(ValueError):
        fetch(folder, agent, "abc", opener=get)
    Response.headers["Content-Length"] = "1"
    with pytest.raises(ValueError, match="truncated"):
        fetch(tmp_path / "partial", agent, "abc", opener=get)
    assert not (tmp_path / "partial").exists()


def test_rollforward_expires_at_cutoff_and_age_boundaries():
    from valuation.index_investment import expiry
    doc = dict(facts={"dei": {"tag": {"units": {"USD": [{"filed": "2026-11-05"}]}}}})
    assert expiry("2026-10-31", [], {}, {}, doc) == "2026-11-05"
    assert expiry("2026-10-01", [], {"quarter": {"end": "2026-03-31"}}, {}, doc) == "2026-10-17"


def test_preserve_previous_run_and_refuse_tampering(tmp_path):
    from valuation.index_investment import previous, VERSION
    state = prices.encoded(dict(version=VERSION, cohort="example"))
    key = prices.iv.assessment.commit(tmp_path, {"state.json": state})
    assert previous(tmp_path, key, "example")["cohort"] == "example"
    (tmp_path / "runs" / key / "state.json").write_bytes(b"{}")
    with pytest.raises(ValueError, match="modified"):
        previous(tmp_path, key, "example")

def test_withdrawal_precedes_archive_access(tmp_path):
    permission = tmp_path / "permission.json"
    permission.write_text('{"enabled":false}')
    assert prices.window(tmp_path, [tmp_path / "removed.zip"], permission, "2026-11-12") == ({}, None)


def test_incomplete_comparison_does_not_advance_latest(tmp_path, monkeypatch):
    from valuation import index_investment as inv
    monkeypatch.setattr(inv, "snapshot", lambda *a: ({}, "s", 0))
    monkeypatch.setattr(inv, "frozen", lambda *a: (dict(roster_as_of="2026-11-12"), [], {}))
    first = inv.run(tmp_path / "roster", None, tmp_path / "out", "2026-11-12")

    commit = inv.iv.assessment.commit

    def fail(folder, data):
        if folder.name == "changes":
            raise OSError("simulated failed change write")
        return commit(folder, data)

    monkeypatch.setattr(inv.iv.assessment, "commit", fail)
    with pytest.raises(OSError):
        inv.run(tmp_path / "roster", None, tmp_path / "out", "2026-11-13")
    assert (tmp_path / "out" / "latest").read_text().strip() == first["id"]


def test_no_download_before_valid_session(tmp_path, monkeypatch):
    from valuation import index_acquire, index_investment as inv
    monkeypatch.setattr(inv, "frozen", lambda *a: None)
    monkeypatch.setattr(index_acquire, "fetch", lambda *a: pytest.fail("premature network access"))
    args = ["--roster", "sample", "--out", str(tmp_path), "--cutoff", "2026-11-12",
            "--download", str(tmp_path / "batch")]
    with pytest.raises(ValueError, match="invalid close date"):
        inv.main(args + ["--session", "2026-11-13"])

def test_missing_profile_root_cannot_bypass_holds(tmp_path):
    from valuation.index_investment import run
    with pytest.raises(ValueError, match="missing issuer registry"):
        run(tmp_path / "roster", None, tmp_path / "out", "2026-11-12", profiles=[tmp_path / "gone"])
