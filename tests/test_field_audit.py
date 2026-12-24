"""Measurement controls. No invented issuers or estimates."""

import pytest

from valuation.field_audit import totals


def test_field_totals_keep_missing_states_and_reject_duplicate_use():
    states = "absent nil zero inapplicable conflict restricted unsupported".split()
    records = [dict(use="statement", field=s, status=s, verified=False) for s in states]
    out = totals([records])
    assert out["statement"]["required"] == 6
    assert out["statement"]["verified"] == 0
    assert set(out["statement"]["states"]) == set(states)
    with pytest.raises(ValueError):
        totals([records + records])
    assert totals([records, records])["statement"]["required"] == 12


def test_development_roster_never_admits_reserved_rows():
    from pathlib import Path

    from valuation.development import roster

    panel = Path(__file__).resolve().parents[1] / "examples" / "panel.csv"
    args = (panel, "PG", "2025-12-19", "2026-12-18")
    expected, reserved = roster(*args)
    assert len(expected) == 18 and len(reserved) == 2
    assert not set(expected).intersection(reserved)
    with pytest.raises(ValueError):
        roster(panel, "PG", args[2], args[2])
    with pytest.raises(ValueError):
        roster(panel, "", *args[2:])


def test_earnings_help_has_demo_policy_and_development_flags(monkeypatch, capsys):
    from valuation.earnings import main

    monkeypatch.setattr("sys.argv", ["earnings", "--help"])
    with pytest.raises(SystemExit) as ex:
        main()
    assert ex.value.code == 0
    result = capsys.readouterr().out
    assert "20%" in result and "--development" in result


def test_repair_sets_preserve_alternatives_without_double_counting_pairs():
    from valuation.blockers import CANDIDATES, minimal, rank
    from valuation.statement_comparison import FIELDS

    assert len(CANDIDATES) == 32 and len(set(FIELDS) - CANDIDATES) == 15
    assert not CANDIDATES.intersection({"book", "cash", "opening", "lease"})
    paths = minimal([{"exchange"}, {"exchange_continuing"}, {"exchange", "cf_operating"}])
    assert paths == [["exchange"], ["exchange_continuing"]]
    assert minimal([set(), {"exchange"}]) == [[]]
    group = {("TXN", d): paths for d in ("2025-12-19", "2026-12-18")}
    assert all(r["pairs"] == 1 and r["dates"] == 2 for r in rank(group))
    group["TXN", "2025-12-19"] = [[]]
    assert all(r["pairs"] == 1 and r["dates"] == 1 for r in rank(group))
    with pytest.raises(ValueError):
        rank({("TXN", "2025-12-19"): paths})
