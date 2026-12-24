import json
import sys
from dataclasses import replace

import pytest

from valuation import assessment as api
from valuation.cli import main


def request():
    return api.Request(
        "DOME",
        "issuer-private",
        "common",
        "2026-02-03",
        "2025-12-28",
        "2026-02-03",
        "0000000123-26-000001",
        "2026-02-04T10:30:00Z",
        snapshot="frozen",
        synthetic=True,
        economics=dict(
            operating_assets=200,
            operating_liabilities=80,
            capital=120,
            cash=30,
            debt=50,
            shares=10,
            basic=10,
            diluted=10,
            profit=30,
            adjustment=0,
            days=37,
            rate=0.1,
            tax=0.25,
        ),
        quote=dict(
            security="DOME",
            date="2026-02-03",
            provider="private",
            currency="USD",
            basis="raw",
            close=30,
        ),
        audit={"notes": "do not share <script>"},
    )


@pytest.mark.parametrize(
    "change,status,code",
    [
        ({}, "priced", None),
        ({"quote": None}, "forward", "missing_close"),
        ({"claim": None}, "withheld", "claim"),
        ({"reason": "provider", "economics": None}, "failed", "provider"),
    ],
)
def test_view_contract(change, status, code, tmp_path, monkeypatch, capsys):
    req = replace(request(), **change)
    result = api.evaluate(req, tmp_path)
    uid = result["id"]
    assert result["status"] == status and result["reason"] == code
    assert api.decode(json.dumps(result)) == api.read(tmp_path, uid) == result
    assert api.evaluate(req, tmp_path) == result
    assert result["currency"] == "USD" and result["scale"] == "1"
    assert (
        result["value"] is None
        if code in ("claim", "provider")
        else isinstance(result["value"], str)
    )
    assert result["price"] == ("30" if status == "priced" else None)
    assert result["as_of"] == "2026-02-03T23:59:59-05:00"
    monkeypatch.setattr(sys, "argv", ["valuation", "show", uid, "--out", str(tmp_path)])
    assert not main()
    assert json.loads(capsys.readouterr().out) == result
    page = api.render(result)
    assert uid in page and status in page and "USD" in page
    assert (code or result["value"]) in page
    for sensitive in ["do not share", "private", "<script>"]:
        assert sensitive not in json.dumps(result) + page
    with pytest.raises(ValueError, match="version"):
        api.decode(json.dumps(dict(result, schema="later")))
    with pytest.raises(ValueError):
        api.decode(json.dumps(dict(result, secret="raw")))


def test_price_permissions_and_pinned_history(tmp_path):
    req = request()
    first = api.evaluate(req, tmp_path)
    restricted = api.evaluate(replace(req, price_allowed=False), tmp_path)
    assert restricted["price"] is restricted["implied_nopat"] is restricted["premium"] is None
    assert restricted["reason"] == "restricted_price" and restricted["value"] == first["value"]
    hidden = api.evaluate(replace(req, metrics_allowed=False), tmp_path)
    assert (
        hidden["reason"] == "restricted_metrics" and hidden["value"] is None and not hidden["grid"]
    )
    new = api.evaluate(replace(req, quote=dict(req.quote, close=40)), tmp_path)
    assert new["forward_id"] == first["forward_id"] and new["id"] != first["id"]
    assert api.read(tmp_path, first["id"]) == first
    with pytest.raises(ValueError):
        api.read(tmp_path, "../other")
    with pytest.raises(ValueError):
        api.decode(json.dumps(dict(first, value="0")))


def test_all_annual_recovery_steps_render_without_private_details(tmp_path):
    trace = dict(
        version="annual-inventory-1",
        missing=["total_equity", "lease_inside", "lease_outside", "private-reference"],
        issues={"payable": "private-text"},
    )
    req = replace(
        request(),
        audit={"source": {"normalization": trace}},
        reason="missing",
        economics=None,
        quote=None,
    )
    view = api.evaluate(req, tmp_path)
    for text in (api.render(view), json.dumps(view)):
        for phrase in ("total equity", "Inside lease", "Outside lease", "policy excludes"):
            assert phrase in text
        assert "private-" not in text
