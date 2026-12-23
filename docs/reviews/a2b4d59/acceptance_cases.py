"""Independent checks at a2b4d59. Run explicitly from the repository root.

The first five expose open findings. The last two protect existing behaviour.
Uses public fixtures and no network. See README.md in this directory.
"""

import json
import runpy
from dataclasses import replace
from decimal import Decimal, localcontext
from fractions import Fraction
from pathlib import Path

import pytest

from valuation.comparison import assess_date, compare
from valuation.reconciliation import reconcile
from valuation.selection import select
from valuation.snapshot import snapshot


def test_exact_roll_rejects_one_dollar_under_low_caller_precision():
    fixtures = runpy.run_path("tests/test_snapshot.py")
    rows = [replace(r, scale=6) if r.unit == "USD" else r for r in fixtures["sample"]()]
    bad = [replace(r, raw=Decimal(500000001), scale=0) if r.field == "assets" else r for r in rows]
    for precision in (28, 8):
        with localcontext() as ctx:
            ctx.prec = precision
            assert fixtures["build"](rows).trailing == 110000000
            result = fixtures["build"](bad)
            assert result.trailing is None and result.reasons
            assert ctx.prec == precision


def test_same_effective_date_rule_for_filter_and_priority():
    fixtures = runpy.run_path("tests/test_selection.py")
    original = fixtures["fact"]("A", 2, 3, 100)
    correction = fixtures["fact"]("B", 3, 4, 90)
    # Provider says available on filing day. Repo policy waits one more day.
    correction = replace(correction, source=replace(correction.source, available="2025-02-03"))
    for rows in ([original, correction], [correction, original]):
        assert select(rows, fixtures["REQ"], "2025-02-03").fact == original
        assert select(rows, fixtures["REQ"], "2025-02-04").fact == correction


def test_year_one_exclusion_never_changes_year_two_in_flat_case():
    data = json.loads(Path("examples/two_dates.json").read_text(encoding="utf8"))
    date = "2025-02-28"
    cfg = data["dates"][date]
    cfg.update(increment=0, events=0)
    baseline = assess_date(data, date)
    assert baseline.income / baseline.shares == 15
    data["decisions"][0].update(field="e1", before=15, after=14)
    cfg["events"] = 1
    try:
        changed = assess_date(data, date)
    except ValueError as exc:
        # Explicitly limiting this fixture to e2 is an acceptable repair.
        assert any(word in str(exc).lower() for word in ("field", "e1", "e2", "year"))
    else:
        assert changed.value == pytest.approx(baseline.value, abs=1e-9, rel=0)


def test_invalid_quote_metadata_cannot_abort_other_issuer():
    f = runpy.run_path("tests/test_watchlist.py")
    good = f["sample"]()
    bad = dict(good, issuer="BAD", quote=dict(good["quote"], security="BAD", provider=42))
    result = f["run"]([bad, good])["rows"]
    assert result["BAD"]["status"] == "withheld" and result["BAD"]["reason"]
    assert result["DEMO"]["reason"] is None


def test_rejected_share_count_does_not_bind_first_valid_filing():
    f = runpy.run_path("tests/test_watchlist.py")
    valid = f["sample"]()
    first = f["run"]([dict(valid, shares=0)])
    assert first["rows"]["DEMO"]["status"] == "withheld"
    retry = f["run"]([valid], first)
    assert retry["rows"]["DEMO"]["reason"] is None
    conflict = f["run"]([dict(valid, shares=12)], retry)
    assert "conflict" in conflict["rows"]["DEMO"]["reason"]


def test_reconstruct_vintages_and_roll():
    fixture = runpy.run_path("tests/test_snapshot.py")
    cal = fixture["CAL"]
    rows = fixture["sample"]()
    for r in tuple(rows):
        if r.field == "income" and r.end in (cal.prior_end, cal.end):
            src = replace(
                r.source,
                accession="A2",
                payload_id="amend",
                filed="2024-11-02",
                available="2024-11-03",
                observed="2024-11-07T00:00:00Z",
            )
            rows.append(
                replace(r, source=src, raw=Decimal(45) if r.end == cal.prior_end else r.raw)
            )

    def at(day, **kwargs):
        return snapshot(rows, "I", cal, day, kind="operating", **kwargs)

    first = at("2024-11-02")
    second = at("2024-11-03")
    assert not first.reasons and not second.reasons
    assert (first.trailing, second.trailing) == (110, 105)
    assert first.quarter == second.quarter == 26
    assert first.claim.common == second.claim.common == 190
    assert second.claim.ending == 95 and second.claim.book_per_share == 2
    assert at("2024-11-03", frozen=first.references).trailing == 110
    assert at("2024-11-03", known="2024-11-06T23:59:59Z").trailing == 110
    assert at("2024-11-03", known="2024-11-07T00:00:00Z").trailing == 105


def test_independent_endpoint_and_enterprise_controls():
    data = json.loads(Path("examples/two_dates.json").read_text(encoding="utf8"))
    early, late = (assess_date(data, date) for date in data["dates"])
    a = 150 * 1.10 ** (10 / 365)
    b = (5 + 15 / 0.11) * 1.11 ** (59 / 365 - 1)
    assert compare(early, late)["total"] == pytest.approx(30 + a - b, abs=1e-9, rel=0)
    fixture = runpy.run_path("tests/test_reconciliation.py")
    path, claims = fixture["path"], fixture["claims"]
    matched = reconcile(path, claims)
    common = Fraction(1750, 11) - 31
    for method in ("residual", "fcff"):
        assert matched[method]["common"] == pytest.approx(float(common), abs=1e-9, rel=0)
    changed = reconcile(replace(path, terminal_return=0.15), claims)
    expected = Fraction(1224, 10) * Fraction(1, 8) / Fraction(11, 10) ** 2 / 12
    assert changed["difference"] == pytest.approx(float(expected), abs=1e-9, rel=0)
