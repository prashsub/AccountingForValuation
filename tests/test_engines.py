import json
import sys
from datetime import date
from unittest.mock import patch

import pytest

from valuation import engines
from valuation.cli import main, read
from valuation.history import connect
from valuation.screen import DEFAULT, screen


def test_quote_and_policy_are_separate():
    row = read("examples/watchlist.csv")[0]
    f = engines.Forecast.from_row(row)
    values = engines.forward(f, DEFAULT["rates"], DEFAULT["shocks"])
    assert "review" not in values
    assert values["projection"]["value"] == 150
    assert f.id == engines.Forecast.from_row(dict(row, price=1, cushion=0)).id
    assert f.id != engines.Forecast.from_row(dict(row, e2=17)).id
    a, b = [engines.inverse(values, p) for p in (125, 155)]
    assert a["growth"] != b["growth"] and a["flat_return"] != b["flat_return"]
    with patch("valuation.engines.project", side_effect=AssertionError):
        assert engines.policy(values, 90, 0.2)["status"] == "Below range · cushion unmet"
        assert engines.policy(values, 90, 0.1)["status"] == "Review cushion met"
    with pytest.raises(ValueError):
        engines.inverse(values, 1)
    assert values["projection"]["value"] == 150
    assert screen(row, [], date(2025, 12, 31), DEFAULT)["projection"] == values["projection"]


def test_cli_reuses_grid_when_cushion_changes(tmp_path, monkeypatch):
    def run(cushion):
        cfg = tmp_path / "config.toml"
        cfg.write_text(f"[policy]\ncushion={cushion}\n")
        monkeypatch.setattr(
            sys,
            "argv",
            ["valuation", "scan", "--offline", "--config", str(cfg), "--out", str(tmp_path)],
        )
        assert not main()
        return json.loads((tmp_path / "watchlist.json").read_text(encoding="utf8"))[0]

    before = run(0.2)
    with patch("valuation.engines.forward", side_effect=AssertionError):
        after = run(0.1)
    assert before["projection"] == after["projection"] and before["growth"] == after["growth"]
    assert after["review"] == after["low"] * 0.9 != before["review"]
    with connect(tmp_path) as db:
        assert db.execute("select count(*) from forecasts").fetchone()[0] == 2
