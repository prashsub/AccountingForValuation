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


@pytest.mark.parametrize(
    ("option", "hint"),
    [
        ("--prices", "quotes.csv"),
        ("--decisions", "feed.json"),
        ("--config", "annual-flat-1"),
        ("", "--tickers"),
    ],
)
def test_unused_watch_input_cannot_replace_report(tmp_path, monkeypatch, capsys, option, hint):
    monkeypatch.chdir(tmp_path)
    Path("feed.json").write_text(json.dumps(watch_demo.panel(["ORCH"])))
    out = Path("private/watch")
    out.mkdir(parents=True)
    saved = out / "annual.html"
    saved.write_text("prior")
    args = [option, "confidential"] if option else ["confidential"]
    with pytest.raises(SystemExit) as err:
        invoke(
            monkeypatch,
            "watch",
            *args,
            "--inputs",
            ".",
            "--as-of",
            "2026-02-03",
            "--tickers",
            "ORCH",
        )
    assert err.value.code == 2
    message = capsys.readouterr().err
    assert hint in message and option in message and "confidential" not in message
    assert list(out.iterdir()) == [saved] and saved.read_text() == "prior"


@pytest.mark.parametrize(
    ("args", "hint"),
    [
        (["--tickers", "ORCH,orch"], "duplicate"),
        (["--tickers", "ORCH", "--as-of", "2026-02-31"], "calendar date"),
        (["--watchlist", "missing.csv"], "ticker column"),
        (["--tickers", "ORCH", "--out", "feed.json"], "writable directory"),
    ],
)
def test_watch_explains_specific_error(tmp_path, monkeypatch, capsys, args, hint):
    monkeypatch.chdir(tmp_path)
    Path("feed.json").write_text(json.dumps(watch_demo.panel(["ORCH"])))
    with pytest.raises(SystemExit):
        invoke(monkeypatch, "watch", "--inputs", ".", "--as-of", "2026-02-03", *args)
    assert hint in capsys.readouterr().err
    assert not Path("private").exists()


def test_unavailable_comparisons_visible_before_expansion(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    feed = watch_demo.panel(["ORCH"])
    feed["quotes"] = []
    Path("feed.json").write_text(json.dumps(feed))
    invoke(monkeypatch, "watch", "--inputs", ".", "--as-of", "2026-02-03", "--tickers", "ORCH,MISS")
    page = Path("private/watch/annual.html").read_text(encoding="utf8")
    data = json.loads(Path("private/watch/annual.json").read_text())
    assert "0 of 2 priced" in page
    for item in data["rows"]:
        v = item["view"]
        summary = page.split('data-symbol="' + v["symbol"] + '"', 1)[1].split("</summary>", 1)[0]
        assert v["recovery"] in summary and v["price"] is None
