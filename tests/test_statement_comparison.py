"""Failure modes on the existing dated filing observations."""

from decimal import Decimal as D

import pytest

from valuation.statement_comparison import match_cell


def test_annual_income_rejects_dimension_loss_units_and_duplicates():
    # Existing September case, annual net from 0000950170-25-100235.
    fact = dict(
        start="2024-07-01",
        end="2025-06-30",
        field="net",
        unit="USD",
        scope="entity",
        value="101832000000",
        scale=0,
        refs=["0000950170-25-100235"],
        basis="raw",
    )

    def select(*rows):
        return match_cell(rows, "net", fact["start"], fact["end"], "USD")

    assert select(fact)["value"] == fact["value"]
    for change in (
        dict(amount=None, scope="segment"),
        dict(scope=None),
        dict(unit="shares"),
        dict(value="NaN"),
        dict(refs=[]),
        dict(basis="adjusted"),
        dict(start="2025-04-01"),
        dict(end="2024-06-30"),
    ):
        assert "value" not in select(dict(fact, **change))
    changed = dict(fact, value=str(D(fact["value"]).next_plus()))
    assert select(fact, changed)["status"] == "conflict"
    assert select(fact, fact)["value"] == fact["value"]
    with pytest.raises(ValueError):
        match_cell([], "net", "2025-04-01", fact["end"], "USD")


def test_provider_first_never_uses_a_changed_presentation_sign():
    from valuation.statement_comparison import standard_rows
    from valuation.statement_first import FIELDS

    # Same annual parent observation as above. Sign must be established before
    # reading its amount or using a targeted exception.
    cell = {"period": "duration_2024-07-01_2025-06-30", "decimals": -6}
    line = dict(
        dimension=False,
        native="us-gaap_NetIncomeLoss",
        standard="NetIncome",
        statement="IncomeStatement",
        cells=[cell],
    )
    for sign in (-1, None, True):
        cell["sign"] = sign
        with pytest.raises(ValueError, match="presentation sign"):
            standard_rows({"lines": [line]}, strict=FIELDS)


def test_provider_first_revocation_precedes_financial_reads():
    from pathlib import Path

    from valuation.statement_first import run

    panel = Path(__file__).resolve().parents[1] / "examples" / "panel.csv"
    with pytest.raises(ValueError, match="permission"):
        run({"metrics_allowed": False}, None, None, None, (panel, "PG", "2025-12-19", "2026-12-18"))
