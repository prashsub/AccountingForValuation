import json
from dataclasses import asdict
from datetime import date

import pytest

from valuation.cli import read
from valuation.model import chapter3, implied, project
from valuation.report import render
from valuation.screen import DEFAULT, screen


@pytest.mark.parametrize("scale", [0.001, 1, 1e6])
def test_spread_policy(scale):
    p = project(40 * scale, [(10 * scale, 10 * scale)], 0.10)
    for spread in [1e-6 * 0.9999, 1e-6, 6 / (1e7 - 40)]:
        with pytest.raises(ValueError, match="spread policy"):
            implied(p, (40 + 6 / spread) * scale)
    spread = 1e-6 * 1.0001
    assert implied(p, (40 + 6 / spread) * scale) == pytest.approx(0.10 - spread, abs=1e-13)


def test_book_offset():
    p = project(100, [(5, 5), (10.5, 10.5)], 0.10)
    assert chapter3(100, 5, 5, 10.5, 0.10) == pytest.approx(100, abs=1e-12)
    assert implied(p, 100) == pytest.approx(0, abs=1e-12)
    with pytest.raises(ValueError, match="multiple"):
        implied(project(100, [(10, 10)], 0.10), 100)


def test_expiry_inference():
    p = project(40, [(10, 10)], 0.1, expire=True)
    with pytest.raises(ValueError, match="expiry"):
        implied(p, 150)
    assert asdict(p)["terminal_policy"] == "expiry" and p.growth is None


def test_demo_reprice():
    row = read("examples/watchlist.csv")[0]
    r = screen(row, read("examples/prices.csv"), date(2025, 12, 31), DEFAULT)
    p = r["projection"]
    for field in ("projection", "expiry_projection"):
        assert json.loads(json.dumps(r[field])) == r[field]
    assert [y["residual"] for y in p["years"]] == [5, 5]
    assert sum(y["pv"] for y in p["years"]) == pytest.approx(8.67768595, abs=1e-8)
    assert p["pv_tail"] == pytest.approx(41.32231405, abs=1e-8)
    assert p["value"] == pytest.approx(150, abs=1e-12)
    assert r["growth"] == pytest.approx(-0.122222222222, abs=1e-10)
    assert r["flat_return"] == pytest.approx(0.118665181884, abs=1e-10)
    for rate, g in [(p["rate"], r["growth"]), (r["flat_return"], 0)]:
        assert chapter3(100, 15, 5, 16, rate, g) == pytest.approx(125, abs=1e-9)
        assert project(100, [(15, 5), (16, 6)], rate, g).value == pytest.approx(125, abs=1e-9)
    assert r["low"] == pytest.approx(102.39158163265306, abs=1e-10)
    assert r["comparison"]["margin"] == pytest.approx(1 - 125 / 150, abs=1e-12)
    assert r["comparison"]["low_margin"] == pytest.approx(1 - 125 / r["low"], abs=1e-12)
    assert p["terminal_policy"] == "perpetuity"
    assert r["expiry_projection"]["terminal_policy"] == "expiry"
    page = render([dict(r, changes=[])], "demo")
    assert "Expiry has no growth parameter" in page
    assert "Low scenario" in page and "−22.08%" in page and "16.67%" in page
