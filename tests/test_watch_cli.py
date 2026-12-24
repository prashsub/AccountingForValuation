import json
import sys
from pathlib import Path

import pytest

from valuation import assessment, cli, watch_demo


def invoke(monkeypatch, *args):
    monkeypatch.setattr(sys, "argv", ["valuation", *args])
    assert not cli.main()


def test_watch_command_and_parity(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    feed = watch_demo.panel(["ORCH", "EAST"])
    feed["filings"][1]["claim"] = None
    feed["quotes"][0]["provider"] = "<script>alert(0)</script>"
    Path("feed.json").write_text(json.dumps(feed))
    args = ["--inputs", ".", "--as-of", "2026-02-03", "--out", "results"]
    invoke(monkeypatch, "watch", "--tickers", "ORCH,EAST", *args)
    out = Path("results")
    data = json.loads((out / "annual.json").read_text())
    page = (out / "annual.html").read_text(encoding="utf8")
    assert "annual.html" in capsys.readouterr().out
    assert "alert(0)" not in page and "http://" not in page
    for row in data["rows"]:
        v = row["view"]
        assert assessment.read(out, v["id"]) == v
        assert v["id"] in page and v["status"] in page and (v["reason"] or v["value"]) in page
    Path("list.csv").write_text("ticker\nEAST\nORCH\n")
    invoke(monkeypatch, "watch", "--watchlist", "list.csv", *args)
    again = json.loads((out / "annual.json").read_text())
    assert all(r["trace"] == ["select"] for r in again["rows"] if r["view"]["status"] == "priced")
    assert [x["view"] for x in again["rows"]] == [x["view"] for x in data["rows"]]


def test_annual_demo_accessibility_and_replay(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    invoke(monkeypatch, "demo")
    p = Path("private/demo/annual.html")
    html = p.read_text(encoding="utf8")
    for mark in (
        "<summary",
        "<details",
        "<label",
        "focus-visible",
        "<h1",
        "viewport",
        "Synthetic",
        "failed",
        "withheld",
        "Last successful",
    ):
        assert mark in html
    assert "src=" not in html
    views = json.loads(p.with_suffix(".json").read_text())["rows"]
    assert any(x["view"]["change"]["driver"] == "filing" for x in views)
    assert any(x["view"]["change"]["driver"] == "timing" for x in views)
    assert all(x["view"]["id"] in html for x in views)
    invoke(monkeypatch, "demo")
    assert p.read_text(encoding="utf8") == html


def test_missing_input_recovery(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    with pytest.raises(SystemExit):
        invoke(
            monkeypatch,
            "watch",
            "--as-of",
            "2025-12-31",
            "--tickers",
            "ORCH",
            "--inputs",
            "missing",
        )
    assert "feed.json" in capsys.readouterr().err
