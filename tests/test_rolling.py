from valuation.edgar import available
from valuation.rolling import next_session


def test_real_after_close_and_weekend():
    # September quarter confirmations, reported in October.
    assert available("2026-10-28", "2026-10-28T22:23:01Z") == "2026-10-29"
    assert next_session("2026-10-24") == "2026-10-26"
    assert next_session("2026-12-25") == "2026-12-28"
    assert next_session("2025-07-04") == "2025-07-07"


def test_no_pending_filing_may_use_an_earlier_or_future_close():
    import pytest

    from valuation.rolling import clock

    filing = dict(acc="0000097476-26-000169", available="2026-10-24", end="2026-09-30")
    r = dict(cutoff="2026-10-24", knowledge=dict(filing=filing))
    assert clock(r)["status"].startswith("Pending first")
    for session in ("2026-10-23", "2026-10-26"):
        with pytest.raises(ValueError):
            clock(dict(r, raw_quote=dict(session=session)))


def test_interim_receipt_tracks_selected_accession_only():
    from valuation.rolling import clock

    doc = dict(acc="0001193125-25-256321", end="2025-09-30", available="2025-10-30")
    history = dict(interim=doc, interim_observed="matching receipt")
    r = dict(cutoff="2025-12-19", knowledge=dict(filing=doc), history=history)
    assert clock(r)["acquired"] == history["interim_observed"]
    other = dict(doc, acc="0001193125-26-436133", end="2026-09-30", available="2026-10-29")
    assert clock(dict(r, cutoff="2026-12-18", knowledge=dict(filing=other)))["acquired"] is None


def test_session_failure_stays_with_issuer(monkeypatch):
    from valuation import rolling

    def review(cfg, issuer, at, rev):
        src = cfg["issuers"][issuer]
        doc = dict(acc=src["acc"], end="2025-09-30", available=src["available"])
        r = rolling.blank(src["symbol"], issuer, at)
        r.update(knowledge=dict(filing=doc))
        if src.get("stale"):
            r.update(raw_quote=dict(session="2025-10-29"))
        return r, False

    monkeypatch.setattr(rolling, "evaluate", review)
    issuers = {
        "0000789019": dict(
            symbol="MSFT", acc="0001193125-25-256321", available="2025-10-30", stale=True
        ),
        "0000097476": dict(symbol="TXN", acc="0000097476-25-000060", available="2025-10-24"),
    }
    report, _ = rolling.collect_live(dict(rolling=dict(start="2025-12-19"), issuers=issuers), None)
    rows = {x["symbol"]: x["dates"][0] for x in report["rows"]}
    assert rows["MSFT"]["error"] == "Timeline"
    assert "raw_quote" not in rows["MSFT"]
    assert "knowledge" in rows["TXN"] and report["total"]["errors"] == 1


def test_weekend_progression_on_receipt_only(monkeypatch, tmp_path):
    """Exercise scheduling at the verified-reader boundary. No invented prices."""
    from valuation import rolling
    from valuation.assessment import store

    issuer = "0000097476"
    ticker = "TXN"
    first = "2026-10-24"
    monday = "2026-10-26"
    security = issuer + ":Nasdaq:common"
    doc = dict(acc="0000097476-26-000169", end="2026-09-30", available=first)
    marker = tmp_path / "current"
    src = dict(symbol=ticker, metrics_allowed=True, price_allowed=True, session_inbox=str(tmp_path))
    cfg = dict(
        rolling=dict(start=first, through=monday),
        issuers={issuer: src},
        bulk_close=dict(root=str(tmp_path), policy="tiers-1"),
    )

    def review(cfg, issuer, at, rev):
        v = rolling.blank(ticker, issuer, at)
        v.update(knowledge=dict(filing=doc, company=dict(security=security)))
        if at == monday and cfg["bulk_close"].get("index") == valid:
            v["raw_quote"] = dict(session=at, tier="B")
        return v, False

    monkeypatch.setattr(rolling, "evaluate", review)
    valid = store(tmp_path, "imports", {security: {monday: "receipt"}})
    before, _ = rolling.collect_live(cfg, None)

    def timeline(r):
        return r["rows"][0]["clock"]

    assert timeline(before)["decision"] == first
    for other in ["2026-10-23", "2026-10-25", "2026-10-27"]:
        marker.write_text(store(tmp_path, "imports", {security: {other: "receipt"}}))
        pending, _ = rolling.collect_live(cfg, before)
        assert timeline(pending)["decision"] == first
    marker.write_text(valid)
    ready, _ = rolling.collect_live(cfg, before)
    assert timeline(ready)["session"] == timeline(ready)["decision"] == monday
    assert rolling.collect_live(cfg, ready)[0] == ready
    marker.unlink()
    lost, _ = rolling.collect_live(cfg, ready)
    assert timeline(lost)["decision"] == monday and timeline(lost)["session"] is None
    marker.write_text(valid)
    assert rolling.collect_live(cfg, lost)[0] == ready
