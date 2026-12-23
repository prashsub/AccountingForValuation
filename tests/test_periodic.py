import json
import sys
from html import unescape
from pathlib import Path

import pytest

from valuation.cli import main
from valuation.periodic import compare_dates, render
from valuation.report import money


def test_periodic_outputs(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "valuation",
            "compare",
            "--offline",
            "--config",
            "examples/periodic.json",
            "--out",
            str(tmp_path),
        ],
    )
    assert not main()
    console = capsys.readouterr().out
    report = json.loads((tmp_path / "comparison.json").read_text(encoding="utf8"))
    page = unescape((tmp_path / "comparison.html").read_text(encoding="utf8"))
    assert report["id"] in page and report["id"] in console
    assert report == compare_dates(json.loads(Path("examples/periodic.json").read_text()))
    assert report["order"][:3] == ["AMEND", "HOLD", "NEW"]
    assert report["order"][3:] == sorted(["BANK", "FAILED", "MISS", "STALE", "UNKNOWN"])
    a, b = report["batches"]
    assert b["rows"]["AMEND"]["methods"]["status"] == "terminal mismatch"
    assert a["rows"]["HOLD"]["forward_id"] == b["rows"]["HOLD"]["forward_id"]
    assert b["rows"]["NEW"]["policy"]["review"] == pytest.approx(
        0.9 * b["rows"]["NEW"]["values"]["low"]
    )
    for issuer in report["order"]:
        r = b["rows"][issuer]
        assert issuer in page and issuer in console and r["id"] in page and r["id"] in console
        if r["reason"]:
            assert r["reason"] in page and r["reason"] in console
        else:
            assert r["methods"]["forecast_id"] in page and r["source_id"] in page
            assert money(r["policy"]["review"]) in page and money(r["policy"]["review"]) in console
            assert all(money(x["flat"]) in page for x in r["values"]["grid"])
            assert money(r["methods"]["fcff"]["diluted_per_share"]) in page
    assert report["changes"]["HOLD"]["quote"] == 30
    assert report["changes"]["FAILED"]["value"] is None
    assert report["changes"]["NEW"]["value"] > 0
    assert report["changes"]["AMEND"]["value"] < 0
    assert "terminal mismatch" in page
    report["batches"][1]["rows"]["NEW"]["status"] = "different"
    with pytest.raises(ValueError):
        render(report)


def test_escape_and_cutoff():
    doc = json.loads(Path("examples/periodic.json").read_text())
    doc["periods"][1]["cases"]["<script>"] = {"kind": "bank"}
    page = render(compare_dates(doc))
    assert "<script>" not in page and "&lt;script&gt;" in page
    doc["periods"].reverse()
    with pytest.raises(ValueError):
        compare_dates(doc)
