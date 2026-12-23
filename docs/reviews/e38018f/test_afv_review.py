"""Independent acceptance tests for prashsub/AccountingForValuation e38018f.

Run from the repository root with the installed package and pytest.
Uses the repository's public fixtures. All writes go to pytest temp folders.
Four tests are intentionally red on e38018f. One is a passing control. No network or private inputs.
"""

import copy
import json
import runpy
from decimal import Decimal
from pathlib import Path
from random import Random
from types import SimpleNamespace

import pytest

from valuation import edgar
from valuation.cli import run
from valuation.history import connect, previous
from valuation.model import project
from valuation.review import review

FIXTURES = runpy.run_path("tests/test_edgar.py")
CIK = FIXTURES["CIK"]
ACC = FIXTURES["ACC"]
feed = FIXTURES["feed"]


def test_metadata_reversion_survives_reopen(tmp_path):
    submissions, _ = feed(tmp_path)
    with connect(tmp_path) as db:
        for sic in ("3000", "6000", "3000"):
            submissions["sic"] = sic
            (tmp_path / f"{CIK}-submissions.json").write_text(
                json.dumps(submissions), encoding="utf8"
            )
            docs, _ = edgar.ingest(db, CIK, tmp_path, True, "")
            assert docs[ACC]["sic"] == sic
    with connect(tmp_path) as db:
        cached, _ = edgar.ingest(db, CIK, tmp_path / "absent", True, "")
        assert cached[ACC]["sic"] == docs[ACC]["sic"]


def test_late_amended_facts_recovered_on_next_refresh(tmp_path, monkeypatch):
    sub, full = feed(tmp_path, amend=True)
    delayed = copy.deepcopy(full)
    for tag in delayed["facts"]["us-gaap"].values():
        for series in tag["units"].values():
            series[:] = [f for f in series if not f["form"].endswith("/A")]

    def download(url, agent):
        return sub if "submissions" in url else delayed

    monkeypatch.setattr(edgar, "download", download)
    with connect(tmp_path) as db:
        docs, _ = edgar.ingest(db, CIK, tmp_path, False, "")
        amendment = next(a for a, d in docs.items() if d["metadata"]["form"].endswith("/A"))
        assert not docs[amendment]["facts"]
        delayed.update(full)
        normal, _ = edgar.ingest(db, CIK, tmp_path, False, "")
        forced, _ = edgar.ingest(db, CIK, tmp_path, False, "", force=True)
        assert len(forced[amendment]["facts"]) == 5
        assert normal[amendment]["facts"] == forced[amendment]["facts"]


def test_reject_source_id_reuse_with_changed_share_basis(tmp_path):
    def assess(watch):
        args = SimpleNamespace(
            command="scan",
            config=None,
            as_of=None,
            watchlist=str(watch),
            decisions="examples/exclude.json",
            prices="examples/moved.csv",
        )
        review(args, tmp_path / "reviewed")

    original = Path("examples/review.csv")
    assess(original)
    changed = tmp_path / "changed.csv"
    text = original.read_text(encoding="utf8")
    assert ",1000,1040," in text
    changed.write_text(text.replace(",1000,1040,", ",2000,2080,"), encoding="utf8")
    # Proposed policy: reusing an existing ID for different evidence is an error.
    with pytest.raises(ValueError, match="(?i)source|basis|evidence|snapshot"):
        assess(changed)


def test_earlier_config_cutoff_preserves_latest(tmp_path):
    config = tmp_path / "config.toml"
    out = tmp_path / "history"

    def scan(day):
        config.write_text(f'cutoff = "{day}"\n', encoding="utf8")
        return run(
            SimpleNamespace(
                command="scan",
                config=str(config),
                watchlist="examples/watchlist.csv",
                prices="examples/prices.csv",
                out=str(out),
                as_of=None,
                offline=True,
                decisions=None,
            )
        )

    scan("2025-12-31")
    with connect(out) as db:
        before = previous(db, "DEMO")
        assert before["cutoff"] == "2025-12-31"
    try:
        scan("2025-12-30")
    except ValueError as exc:
        assert "cutoff" in str(exc).lower() or "as-of" in str(exc).lower()
    with connect(out) as db:
        assert previous(db, "DEMO")["id"] == before["id"]


def test_two_year_flat_residual_closed_form():
    """Independent arithmetic control for the flat continuation case only."""
    rng = Random(734)
    bounds = [(5000, 15000), (800, 1800), (100, 600), (1000, 2400), (100, 600), (5, 17)]
    for _ in range(1000):
        b, e1, d1, e2, d2, r = (Decimal(rng.randint(lo, hi)) / 100 for lo, hi in bounds)
        expected = (e2 / r + d1) / (1 + r)
        p = project(float(b), [(float(e1), float(d1)), (float(e2), float(d2))], float(r))
        assert abs(p.value - float(expected)) < 1e-9
