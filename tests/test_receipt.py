import json
from dataclasses import replace
from decimal import Decimal
from shutil import copytree

from valuation import assessment as api
from valuation import batch, watch_demo, watch_report
from valuation.history import digest


def test_receipt_only_and_price(tmp_path):
    feed = watch_demo.panel(["ORCH"])
    doc = feed["filings"][0]

    def run():
        return batch.refresh("ORCH", "2026-02-03", feed, tmp_path)[0]

    a = run()["view"]
    doc["observed"] = "2026-02-06T20:00:00Z"
    b = run()
    assert b["view"]["forward_id"] == a["forward_id"]
    assert b["view"]["id"] != a["id"] and b["view"]["change"]["driver"] == "technical"
    assert "forecast" not in b["trace"]
    doc["observed"] = "2026-02-07T20:00:00Z"
    feed["quotes"][0]["close"] += 3
    c = run()
    assert c["view"]["change"] == dict(value="0", price="3", driver="quote")
    assert c["view"]["attribution"]["drivers"] == ["quote", "technical"]
    assert "forecast" not in c["trace"]
    assert api.read(tmp_path, a["id"]) == a
    stamps = {
        json.loads(p.read_bytes())["observed"] for p in (tmp_path / "attempts").glob("*.json")
    }
    assert len(stamps) == 3
    doc["observed"] = "2026-01-01T00:00:00Z"
    assert run()["view"]["reason"] == "context"


def test_mixed_change_bridge(tmp_path):
    feed = watch_demo.panel(["ORCH"])
    req = batch.prepare("ORCH", "2026-02-03", feed, tmp_path, [])
    a = api.evaluate(req, tmp_path)

    def compare(**fields):
        return api.evaluate(replace(req, **fields), tmp_path, previous=a["id"])

    assert compare(economics=dict(req.economics, rate=0.11))["change"]["driver"] == "assumptions"
    result = compare(
        cutoff="2026-02-04",
        quote=dict(req.quote, date="2026-02-04", close=22),
        economics=dict(req.economics, rate=0.11, days=35, profit=34, adjustment=-1),
    )
    bridge = result["attribution"]
    assert bridge["drivers"] == ["filing", "judgment", "assumptions", "timing", "quote"]
    assert sum(Decimal(x) for x in bridge["effects"].values()) + Decimal(
        bridge["remainder"]
    ) == Decimal(result["change"]["value"])
    assert result["change"]["price"] == "1"
    watch_report.publish(tmp_path, [dict(view=result, previous=a, trace=[])])
    page = (tmp_path / "annual.html").read_text(encoding="utf8")
    assert all(x in page for x in bridge["drivers"])
    assert json.loads((tmp_path / "annual.json").read_bytes())["rows"][0]["view"] == result


def test_legacy_view_copy_and_code_only(tmp_path, monkeypatch):
    root = tmp_path / "prior"
    req = batch.prepare("ORCH", "2026-02-03", watch_demo.panel(["ORCH"]), root, [])
    v = api.evaluate(req, root)
    old = {k: x for k, x in v.items() if k not in ("id", "attribution", "judgments")}
    old["schema"] = "assessment-1"
    old["id"] = api.store(root, "views", old)
    other = tmp_path / "copy"
    copytree(root, other)
    monkeypatch.setattr(api, "revision", lambda: "technical-change")
    current = api.evaluate(req, other, previous=old["id"])
    assert current["change"]["driver"] == "technical" and current["change"]["value"] == "0"
    assert api.read(root, old["id"]) == api.read(other, old["id"]) == old
    assert digest({k: x for k, x in old.items() if k != "id"}) == old["id"]


def test_known_at_and_duplicate_receipts(tmp_path):
    feed = watch_demo.panel(["ORCH"])
    doc = feed["filings"][0]
    feed["filings"].append(dict(doc, observed="2026-02-06T20:00:00Z"))

    def run():
        return batch.refresh("ORCH", "2026-02-03", feed, tmp_path)[0]["view"]

    newest = run()
    assert newest["status"] == "priced"
    feed["known_at"] = "2026-02-05T20:30:00Z"
    early = run()
    assert early["status"] == "forward" and early["price"] is None and early["prior"] is None
    assert early["forward_id"] == newest["forward_id"]
    feed["known_at"] = "2026-02-04T20:30:00Z"
    assert run()["reason"] == "unavailable"
    feed.pop("known_at")
    feed["filings"][1]["facts"] = [dict(x) for x in doc["facts"]]
    feed["filings"][1]["facts"][0]["value"] += 1
    assert run()["reason"] == "conflict"
