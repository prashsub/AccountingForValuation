from dataclasses import replace

import pytest

from valuation import assessment as api
from valuation import batch, watch_demo


def make(root):
    feed = watch_demo.panel(["ORCH"])
    a = batch.prepare("ORCH", "2026-02-03", feed, root, [])
    return feed, a


def test_cross_issuer_direct(tmp_path):
    _, req = make(tmp_path)
    old = api.evaluate(req, tmp_path)
    other = replace(
        req,
        issuer="other",
        accession="0000000002-26-000002",
        snapshot="different",
        economics=dict(req.economics, profit=40),
        quote=dict(req.quote, issuer="other", close=25),
    )
    assert api.evaluate(other, tmp_path)["status"] == "priced"
    with pytest.raises(ValueError, match="comparison"):
        api.evaluate(other, tmp_path, previous=old["id"])


def test_relabel_same_filing(tmp_path):
    feed, _ = make(tmp_path)
    day = "2026-02-03"
    old = batch.refresh("ORCH", day, feed, tmp_path)[0]["view"]
    feed["filings"][0].update(symbol="PEAR", valid_from=day)
    feed["quotes"][0].update(security="PEAR", close=25)
    new = batch.refresh("PEAR", day, feed, tmp_path)[0]
    assert new["view"]["status"] == "priced"
    assert new["previous"] == old and new["view"]["change"]["price"] == "4"
    assert new["view"]["symbol"] == "PEAR"
    assert api.read(tmp_path, old["id"]) == old
    assert (
        batch.refresh("PEAR", day, feed, tmp_path / "empty")[0]["view"]["value"]
        == new["view"]["value"]
    )
    feed["filings"][0]["facts"][0]["value"] += 1
    assert batch.refresh("PEAR", day, feed, tmp_path)[0]["view"]["reason"] == "conflict"


@pytest.mark.parametrize(
    "changes",
    [
        {"claim": "preferred"},
        {"share_basis": "post-split"},
        {"split": "2"},
        {"cutoff": "2026-02-02", "available": "2026-02-02"},
        {"synthetic": False},
        {"metrics_allowed": False},
        {"price_allowed": False},
        {"symbol": "PEAR", "accession": "different", "snapshot": "different"},
    ],
)
def test_predecessor_scope(tmp_path, changes):
    _, req = make(tmp_path)
    previous = api.evaluate(req, tmp_path)
    with pytest.raises(ValueError, match="comparison"):
        api.evaluate(replace(req, **changes), tmp_path, previous=previous["id"])


def test_alias_proof_and_reuse(tmp_path):
    feed = watch_demo.panel(["ORCH"])
    d = feed["filings"][0]
    q = feed["quotes"][0]
    d["security_id"] = "stable"
    day = "2026-02-03"
    old = batch.refresh("ORCH", day, feed, tmp_path)[0]["view"]
    d.update(symbol="PEAR", accession="0000000001-26-000003")
    q.update(security="PEAR")
    assert batch.refresh("PEAR", day, feed, tmp_path)[0]["previous"] == old
    d.update(symbol="ORCH", issuer="other", security_id="new")
    q.update(security="ORCH", issuer="other")
    other = batch.refresh("ORCH", day, feed, tmp_path)[0]
    assert other["previous"] is None and other["view"]["status"] == "priced"
    feed["filings"].append(dict(d, issuer="ambiguous"))
    bad = batch.refresh("ORCH", day, feed, tmp_path)[0]
    assert bad["previous"] is None and bad["view"]["reason"] == "claim"
    feed["filings"].pop()
    d["claim"] = "preferred"
    assert batch.refresh("ORCH", day, feed, tmp_path)[0]["previous"] is None
    d.update(claim="common", accession="0000000001-26-000005", share_basis="post-split")
    q["share_basis"] = "post-split"
    result = batch.refresh("ORCH", day, feed, tmp_path)[0]
    assert result["previous"] is None and result["view"]["status"] == "priced"
