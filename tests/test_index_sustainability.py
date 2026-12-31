"""Guardrails for the optional dated residual earnings comparison."""

import pytest

from valuation import index_sustainability as study


def test_growth_pace_distinguishes_compounding_from_repeatability():
    assert study.pace([1, 1.2, 1.44, 1.728], .09, .11)["finding"] == "repeated"
    uneven = study.pace([1, 2, 1.1, 1.5], .09, .11)
    assert uneven["finding"] == "uneven"
    assert uneven["compound"] == pytest.approx(1.5 ** (1 / 3) - 1)
    assert uneven["cleared"] == 2
    assert study.pace([1, 1, 1, 1], .09, .11)["finding"] == "shortfall"
    assert study.pace([1, 1, 1, 1.331], .09, .11)["finding"] == "overlap"


def test_growth_never_compounds_across_loss_or_missing_period():
    for x in (0, -1, None):
        result = study.pace([1, x, 1, 2], .04, .05)
        assert result["compound"] is None and result["finding"] == "unavailable"
    assert study.pace([1, 1, 2], .04, .05)["compound"] is None


def test_growth_cash_sum_preserves_missing_and_reported_zero():
    assert study.total([{"a": 10}, {}], "a") is None
    assert study.total([{"a": 10}, {"a": 0}], "a") == 10


def test_growth_exact_accession_and_period_only():
    year = dict(accession="first", filed="2025-02-01", start="2024-01-01", end="2024-12-31")
    point = dict(accn="first", form="10-K", fp="FY", filed=year["filed"], val=10,
                 start=year["start"], end=year["end"])
    observations = [point, dict(point, accn="next", filed="2026-01-01", val=99)]
    gaap = {"X": {"units": {"USD": observations}}}
    assert study.amount(gaap, year, "X") == 10
    observations.append(dict(point, val=5))
    assert study.amount(gaap, year, "X") is None
    observations.pop()
    gaap["X"]["units"]["shares"] = [point]
    assert study.amount(gaap, year, "X") is None


def test_growth_share_scale_conflict_suppresses_per_share_claim():
    assert not study.share_units(dict(basic_shares=200000, closing_shares=200000000))
    assert study.share_units(dict(basic_shares=200000000, closing_shares=201000000))
    assert not study.share_units(dict(basic_shares=0))


def test_growth_financial_cash_and_missing_buybacks_are_not_operating_evidence():
    rows = [dict(end="2024-12-31", net_income=12, parent_equity=80, roe=.15,
                 operating_margin=None, asset_turnover=None, assets_to_equity=10,
                 cash_flow=30, dividends=4)] * 5
    metrics = study.fundamentals(rows, True)
    assert metrics["cash_conversion"] is None and metrics["cash_status"] == "sector excluded"
    assert metrics["retention_after_buybacks"] is None
    assert metrics["observed_retention"] == pytest.approx(2/3)


def test_growth_rejects_incomplete_rates_medians_and_paused_industries():
    row = dict(usable_five_years="True", normalized_eps="", category="A", industry="Industrial",
               growth_8="0", growth_10="0.01", growth_12="0.02")
    assert study.eligible(row)
    for fields in (dict(normalized_eps="1"), dict(growth_12=""), dict(industry="Retail REITs"),
                   dict(category="B"), dict(usable_five_years="False")):
        assert not study.eligible(dict(row, **fields))


def test_growth_withdrawal_does_not_reveal_membership(monkeypatch, tmp_path):
    import json
    monkeypatch.setattr(study, "read_snapshot", lambda _: {"as_of": "2026-11-12"})
    root = tmp_path / "input" / "runs" / "key"
    out = tmp_path / "study"
    result = study.run(root, root, None, root, None, out)
    folder = out / "runs" / result["id"]
    assert not result["coverage"]["authorized"]
    assert [p.name for p in folder.iterdir()] == ["coverage.json"]
    assert "companies" not in json.loads((folder / "coverage.json").read_bytes())


def test_growth_opening_book_and_earnings_charge():
    year = dict(start="2024-01-01", end="2024-12-31", filed="2025-02-01", accession="a",
                flags=[], senior_evidence=False, values=dict(assets=300, net_income=15,
                    parent_equity=180, basic_eps=1.5, basic_shares=10))
    prev = dict(values=dict(parent_equity=100), senior_evidence=False)
    row = study.annual_row(year, prev, {}, False)
    assert row["roe"] == .15 and row["parent_residual_10"] == 5
    assert row["residual_per_share_10"] == .5
    assert study.annual_row(year, None, {}, False)["residual_per_share_10"] is None
