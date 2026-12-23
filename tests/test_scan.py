import json
import sys
from datetime import date
from pathlib import Path

import pytest

from valuation.cli import main, read
from valuation.history import connect
from valuation.report import render
from valuation.screen import DEFAULT, classify, screen

D = date(2025, 12, 31)
item = read("examples/watchlist.csv")[0]
q = read("examples/prices.csv")[0]


def test_policy():
    assert [classify(x, 100, 130, 80) for x in [80, 90, 100, 131]] == [
        "Review cushion met",
        "Below range · cushion unmet",
        "Inside range",
        "Above range",
    ]
    assert "growth" not in screen(dict(item, e2=8), [q], D, DEFAULT)
    assert "projection" not in screen(dict(item, industry="reit"), [q], D, DEFAULT)


@pytest.mark.parametrize(
    "quotes",
    [
        [],
        [q, q],
        [dict(q, date="2025-12-30")],
        [dict(q, currency="EUR")],
        [dict(q, date="2026-01-02")],
        [dict(q, basis="total return")],
        [dict(q, close="nan")],
    ],
)
def test_bad_quote(quotes):
    r = screen(item, quotes, D, DEFAULT)
    assert "growth" not in r and r["status"] == "Insufficient evidence"
    assert r["projection"]["value"] == pytest.approx(150)


def test_escape():
    r = screen(dict(item, security='"><script>alert(1)</script>'), [], D, DEFAULT)
    r["changes"] = []
    html = render([r], "test")
    assert "<script>alert" not in html and "&lt;script&gt;" in html
    assert "<script src=" not in html and "viewport" in html


def test_price_refresh(tmp_path, monkeypatch):
    out = tmp_path / "test space"
    prices = tmp_path / "quotes.csv"
    raw = Path("examples/prices.csv").read_text()
    prices.write_text(raw)

    def run(*extra):
        monkeypatch.setattr(
            sys,
            "argv",
            ["valuation", "scan", "--offline", "--prices", str(prices), "--out", str(out), *extra],
        )
        assert not main()
        return json.loads(
            (out / ("replay.json" if extra else "watchlist.json")).read_text(encoding="utf8")
        )

    initial = run()
    assert run()[0]["id"] == initial[0]["id"]
    assert run()[0]["changes"] == ["No change"]
    assert len(initial[0]["grid"]) == 9
    prices.write_text(raw.replace(",125,", ",155,"))
    after = run()
    assert after[0]["changes"] == ["Price"]
    assert after[0]["projection"] == initial[0]["projection"]
    assert after[0]["growth"] != initial[0]["growth"]
    assert "quote" not in run("--as-of", "2025-12-30")[0]
    assert run()[0]["id"] == after[0]["id"]
    with connect(out) as db:
        assert db.execute("select count(*) from forecasts").fetchone()[0] == 2
        assert db.execute("select count(*) from runs").fetchone()[0] == 4
