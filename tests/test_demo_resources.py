import json
import sys
from importlib.resources import files
from pathlib import Path

from valuation.cli import main


def test_demo_from_empty_directory(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert not list(tmp_path.iterdir())
    monkeypatch.setattr(sys, "argv", ["valuation", "demo"])
    assert not main()
    rows = json.loads(Path("private/demo/watchlist.json").read_text(encoding="utf8"))
    assert [r["security"] for r in rows] == ["DEMO", "PAR", "BANK"]
    assert rows[0]["quote"]["close"] == 125 and rows[0]["projection"]["value"] == 150
    assert not Path("examples").exists()


def test_demo_overrides(tmp_path, monkeypatch):
    for name in ("watchlist.csv", "prices.csv"):
        assert files("valuation").joinpath("examples", name).read_text(encoding="utf8") == Path(
            "examples", name
        ).read_text(encoding="utf8")
    source = Path("examples/watchlist.csv").read_text().splitlines()
    monkeypatch.chdir(tmp_path)
    Path("one.csv").write_text("\n".join(source[:2]))
    Path("override.csv").write_text(
        "security,date,close,currency,provider,basis\nDEMO,2025-12-31,155,USD,Synthetic,raw\n"
    )
    for options, count, price in [
        (["--watchlist", "one.csv"], 1, 125),
        (["--prices", "override.csv"], 3, 155),
        (["--watchlist", "one.csv", "--prices", "override.csv"], 1, 155),
    ]:
        monkeypatch.setattr(sys, "argv", ["valuation", "demo", *options])
        assert not main()
        rows = json.loads(Path("private/demo/watchlist.json").read_text(encoding="utf8"))
        assert len(rows) == count and rows[0]["quote"]["close"] == price
