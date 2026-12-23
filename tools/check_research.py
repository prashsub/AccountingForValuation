"""Offline integration checks on the private pilot. Never modify the research DB."""

import csv
import json
import tomllib
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from valuation.cli import read
from valuation.history import connect, revision
from valuation.screen import DEFAULT
from valuation.sec import refresh


def check(tmp, db):
    cfg = tomllib.loads(Path("private/research.toml").read_text(encoding="utf8"))
    rev = revision()
    policy = DEFAULT | cfg.get("policy", {})

    def run(day=None, **overrides):
        rows = refresh(db, cfg | overrides, SimpleNamespace(offline=True, as_of=day), policy, rev)
        return {r["security"]: r for r in rows}

    def counts():
        return [
            db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            for table in ("filings", "forecasts", "runs")
        ]

    base = run()
    assert base["JPM"]["status"] == "Separate method required" and "projection" not in base["JPM"]
    for name in ("COST", "MSFT"):
        r = base[name]
        assert r["status"].startswith("Conditional") and not r.get("failed")
        diffs = [d for c in r["checks"] for d in c["differences"]]
        assert len(diffs) == 24 and all(d["passed"] and d["delta"] == 0 for d in diffs)
        f = r["research"]["forecast"]
        r0 = r["flat_return"]
        assert abs((f["e2"] / r0 + f["d1"]) / (1 + r0) - r["quote"]["close"]) < 1e-8
    initial = counts()
    assert initial[1:] == [2, 3]
    assert all(r["changes"] == ["No change"] for r in run().values())
    assert counts() == initial
    print("Repeat import counts (filings, forecasts, runs)", initial)
    cfg["imports"] = str(tmp / "cache-only")
    for sym, key, early, first in [
        ("COST", "annual", "2026-10-07", "2026-10-08"),
        ("MSFT", "quarter", "2026-10-28", "2026-10-29"),
        ("COST", "quarter", "2026-12-16", "2026-12-17"),
    ]:

        def accession(r):
            return (r["annual"][-1] if key == "annual" else r["quarter"])["acc"]

        target = accession(base[sym])
        before = run(early)[sym]
        assert target not in json.dumps(before) and "research" not in before
        assert all(m["available"] <= early for m in before["inputs"]["accessions"])
        after = run(first)[sym]
        assert accession(after) == target and not after.get("failed")
        if key == "quarter":
            assert after["growth"] == base[sym]["growth"]
        assert before == run(early)[sym]
        print(sym, target, early, "excluded", first, "admitted, earlier replay stable")
    assert counts() == initial

    # Controlled perturbations only in the temporary test directory.
    quotes = read(cfg["prices"])
    changed = tmp / "quotes.csv"
    for q in quotes:
        q.update(close=float(q["close"]) * 1.01, provider="test perturbation", url="")
    with changed.open("w", newline="", encoding="utf8") as out:
        writer = csv.DictWriter(out, fieldnames=list(quotes[0]))
        writer.writeheader()
        writer.writerows(quotes)
    moved = run(prices=changed)
    missing = run(prices=tmp / "missing.csv")
    for sym in ("COST", "MSFT"):
        assert base[sym]["research"]["projection_id"] == moved[sym]["research"]["projection_id"]
        assert moved[sym]["growth"] != base[sym]["growth"] and moved[sym]["changes"] == ["Price"]
        assert (
            "growth" not in missing[sym] and missing[sym]["projection"] == base[sym]["projection"]
        )
    assert counts()[1] == 2
    refs = json.loads(Path(cfg["statements"]).read_text(encoding="utf8"))
    refs[0]["assets"] += 1
    bad = tmp / "mismatch.json"
    bad.write_text(json.dumps(refs), encoding="utf8")
    for _ in range(2):
        failed = run(statements=bad)[refs[0]["security"]]
        assert failed["changes"] == ["Check failed"] and "projection" not in failed
    print("Price-only, missing quote, statement mismatch and repeated failure checks passed")


if __name__ == "__main__":
    with TemporaryDirectory() as folder, connect(Path(folder)) as db:
        check(Path(folder), db)
