from copy import deepcopy

import pytest

from valuation import assessment, batch, watch_demo


def run(tmp_path, feed, symbols="ORCH", cutoff="2026-02-03"):
    return batch.refresh(symbols, cutoff, feed, tmp_path)


def test_stage_reuse_retry_and_immutable_history(tmp_path):
    feed = watch_demo.panel(["ORCH"])
    a = run(tmp_path, feed)[0]
    assert a["view"]["status"] == "priced"
    assert a["trace"] == ["select", "normalize", "forecast", "comparison"]
    old = deepcopy(a["view"])
    assert run(tmp_path, feed)[0]["trace"] == ["select"]
    feed["quotes"][0]["close"] += 5
    q = run(tmp_path, feed)[0]
    assert q["trace"] == ["select", "comparison"]
    assert q["view"]["change"]["price"] == "5" and q["view"]["change"]["value"] == "0"
    doc = deepcopy(feed["filings"][0])
    doc.update(
        form="10-K/A",
        accession="0000000123-26-000005",
        filed="2026-02-03",
        accepted="2026-02-03T18:00:00Z",
    )
    next(f for f in doc["facts"] if f["tag"] == "OperatingIncomeLoss")["value"] += 1
    feed["filings"].append(doc)
    assert run(tmp_path, feed)[0]["view"] == q["view"]
    feed["quotes"][0]["date"] = "2026-02-04"
    amended = run(tmp_path, feed, cutoff="2026-02-04")[0]
    assert amended["trace"] == a["trace"] and amended["view"]["filing"] == doc["accession"]
    assert float(amended["view"]["value"]) > float(old["value"])
    for doc in feed["filings"]:
        doc["error"] = True
    failure = run(tmp_path, feed, cutoff="2026-02-04")[0]
    assert failure["view"]["reason"] == "provider"
    assert failure["previous"]["id"] == amended["view"]["id"]
    for doc in feed["filings"]:
        doc.pop("error")
    assert run(tmp_path, feed, cutoff="2026-02-04")[0]["view"] == amended["view"]
    for x in (a, q, amended, failure):
        assert assessment.read(tmp_path, x["view"]["id"]) == x["view"]


def test_permutation_rename_and_unseen(tmp_path):
    symbols = [f"TEST{i}" for i in range(10)]
    feed = watch_demo.panel(symbols)
    original = run(tmp_path, feed, ",".join(symbols))
    feed["filings"].reverse()
    feed["quotes"].reverse()
    for d in feed["filings"]:
        d["facts"].reverse()
    after = run(tmp_path, feed, ",".join(reversed(symbols)))
    assert [x["view"] for x in original] == [x["view"] for x in after]
    doc = feed["filings"][0]
    doc.update(symbol="NEW", issuer="another", accession="0000098765-26-000011")
    feed["quotes"][0].update(security="NEW", issuer="another")
    unseen = run(tmp_path, feed, "NEW")[0]["view"]
    for k in ("value", "grid", "reason", "assumptions", "price", "status"):
        assert unseen[k] == original[-1]["view"][k]
    assert unseen["status"] == "priced"


@pytest.mark.parametrize(
    "error,reason",
    [
        ("debt", "missing"),
        ("cash", "context"),
        ("issued_shares", "claim"),
        ("tax", "equity"),
        ("lease", "lease"),
        ("conflict", "conflict"),
        ("failure", "provider"),
    ],
)
def test_batch_missing_conflict_and_failure(tmp_path, error, reason):
    feed = watch_demo.panel(["ORCH", "NEXT"])
    doc = feed["filings"][0]

    def get(tag):
        return next(f for f in doc["facts"] if f["tag"] == tag)

    if error == "debt":
        doc["facts"].remove(get("LongTermDebtCurrent"))
    if error == "cash":
        get("CashAndCashEquivalentsAtCarryingValue")["dimensions"] = {"segment": "east"}
    if error == "issued_shares":
        get("issued_shares")["value"] = -2
    if error == "tax":
        get("IncomeTaxExpenseBenefit")["value"] += 1
    if error == "lease":
        get("FinanceLeaseInterestExpense")["value"] = 5
    if error == "conflict":
        doc["facts"].append(dict(get("OperatingIncomeLoss"), value=31))
    if error == "failure":
        doc["error"] = True
    healthy, bad = run(tmp_path, feed, "ORCH,NEXT")
    assert healthy["view"]["status"] == "priced"
    assert bad["view"]["reason"] == reason and bad["view"]["value"] is None


def test_calendar_split_alias_and_ordinary_distribution(tmp_path):
    feed = watch_demo.panel(["ORCH"])
    doc = feed["filings"][0]
    doc.update(start="2024-12-29", end="2025-12-27")
    for f in doc["facts"]:
        if f["start"]:
            f["start"] = doc["start"]
        f["end"] = doc["end"] if f["end"] == "2025-12-31" else "2024-12-28"
        if f["tag"] == "split":
            f["value"] = 2
        if f["tag"] == "CommonStockSharesOutstanding" and f["context"] == "opening":
            f["value"] = 4.5
        if f["tag"] == "dividends":
            f["tag"] = "CommonStockDividendsDeclared"
    assert run(tmp_path, feed)[0]["view"]["status"] == "priced"
    next(f for f in doc["facts"] if f["tag"] == "OperatingIncomeLoss")["value"] = 36
    assert run(tmp_path, feed)[0]["view"]["reason"] == "conflict"


def test_decision_undo_and_later_input(tmp_path):
    from valuation.annual_feed import canonical
    from valuation.history import digest

    feed = watch_demo.panel(["ORCH"])
    original = run(tmp_path, feed)[0]["view"]
    doc = feed["filings"][0]
    change = dict(
        id="remove",
        sequence=1,
        issuer=doc["issuer"],
        accession=doc["accession"],
        target=digest(canonical(doc)),
        recorded="2026-02-03",
        effective="2026-02-03",
        supersedes=None,
        pretax_millions=-2,
        rationale="stress",
        evidence="note",
    )
    feed["decisions"] = [dict(change, recorded="2026-02-04")]
    assert run(tmp_path, feed)[0]["view"] == original
    feed["decisions"] = [change]
    adjusted = run(tmp_path, feed)[0]["view"]
    assert adjusted["judgment_count"] == 1 and float(adjusted["value"]) < float(original["value"])
    doc["observed"] = "2026-02-06T20:00:00Z"
    received = run(tmp_path, feed)[0]
    assert received["view"]["status"] == "priced"
    assert received["view"]["value"] == adjusted["value"]
    assert received["view"]["change"]["driver"] == "technical"
    assert "forecast" not in received["trace"]
    assert run(tmp_path / "missing-prior", feed)[0]["view"]["reason"] == "decision"
    assert assessment.read(tmp_path, adjusted["id"]) == adjusted
    feed["decisions"].append(
        dict(change, id="restore", sequence=2, supersedes="remove", pretax_millions=2)
    )
    restored = run(tmp_path, feed)[0]
    assert restored["view"]["value"] == original["value"]
    assert restored["view"]["change"]["driver"] == "judgment"
    events = restored["view"]["judgments"]
    assert [x["effect"] for x in events] == ["-2", "2"]
    assert events[1]["replaces"] == 1
    from valuation.watch_report import detail

    page = detail(restored)
    assert "Judgment history" in page and "restore" not in page and "stress" not in page
    assert assessment.read(tmp_path, original["id"]) == original


def test_unavailable_or_malformed_record_is_local(tmp_path):
    feed = watch_demo.panel(["ORCH", "NEXT"])
    doc = feed["filings"][0]
    doc["end"] = "2027-02-03"
    rows = run(tmp_path, feed, "ORCH,NEXT")
    assert rows[0]["view"]["status"] == "priced" and rows[1]["view"]["reason"] == "context"
    feed["quotes"] = []
    assert run(tmp_path, feed, "NEXT")[0]["view"]["status"] == "forward"
    doc["end"] = "2025-12-31"
    doc["claim"] = None
    assert run(tmp_path, feed)[0]["view"]["reason"] == "claim"


def test_export_without_context_and_csv(tmp_path):
    import json
    from pathlib import Path
    from runpy import run_path

    raw, sub, cfg = run_path(str(Path(__file__).with_name("test_case.py")))["sample"]()
    for name, data in [("facts", raw), ("submissions", sub)]:
        (tmp_path / f"sample-{name}.json").write_text(json.dumps(data))
    csv = tmp_path / "symbols.csv"
    csv.write_text("ticker\nDEMO\n")
    result = run(tmp_path, batch.read_feed(tmp_path), batch.csv_symbols(csv))[0]
    assert (
        result["view"]["filing"] == cfg["statement"]["acc"] and result["view"]["reason"] == "claim"
    )
    assert result["view"]["value"] is None


def test_delayed_release_and_inapplicable(tmp_path):
    feed = watch_demo.panel(["ORCH"])
    doc = feed["filings"][0]
    doc.update(available="2026-02-05", inapplicable=["lease"])
    assert run(tmp_path, feed)[0]["view"]["reason"] == "unavailable"
    assert run(tmp_path, feed, cutoff="2026-02-05")[0]["view"]["reason"] == "inapplicable"


def test_evidence_supported_lease_and_conflicting_alias(tmp_path):
    feed = watch_demo.panel(["ORCH"])
    doc = feed["filings"][0]
    fact = next(f for f in doc["facts"] if f["tag"] == "FinanceLeaseInterestExpense")
    fact["value"] = 6
    doc["facts"].extend(
        [dict(fact, tag="lease_inside", value=4), dict(fact, tag="lease_outside", value=2)]
    )
    assert run(tmp_path, feed)[0]["view"]["assumptions"]["profit"] == "30"
    doc["facts"].append(dict(fact, tag="CommonStockDividendsDeclared", value=3))
    assert run(tmp_path / "separate", feed)[0]["view"]["reason"] == "conflict"
