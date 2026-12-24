"""Filed FY25 Microsoft amounts in millions. Arithmetic only (0000950170-25-100235)."""

import pytest

from valuation.evaluate import scenario, select


def test_annual_screen_reconciles_residuals():
    result = scenario(343479, 101832, 7434, 0.1, 0.4, 0.18)
    years = result["years"]
    assert years[0]["charge"] == pytest.approx(34347.9)
    assert years[0]["earnings"] == 101832
    assert years[1]["earnings"] == pytest.approx(101832 + 0.18 * 0.4 * 101832)
    assert result["value"] == pytest.approx(
        (343479 + sum(y["pv"] for y in years) + result["pv_tail"]) / 7434
    )
    assert result["distribution_check"] == pytest.approx(result["value"], abs=0.01)
    with pytest.raises(ValueError):
        scenario(343479, 101832, None, 0.1, 0.4, 0.18)


def test_unknown_or_duplicate_vintage_refused():
    row = dict(symbol="MSFT", since="2025-07-31", through="2025-12-19")
    for rows in ([], [row, row]):
        with pytest.raises(ValueError):
            select(rows, "MSFT", "2025-12-19")
