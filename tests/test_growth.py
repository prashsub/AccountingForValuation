"""Original annual and September 10-Q comparative cells in USD millions."""

import pytest

from valuation.interim import seasonal


@pytest.mark.parametrize(
    "annual,current,prior,answer,decline",
    [
        (281724, 77673, 65585, 293812, -5.59),
        (331839, 92279, 77673, 346445, -5.75),
    ],
)
def test_first_year_seasonality(annual, current, prior, answer, decline):
    result = seasonal(annual, current, prior, annual)
    assert result["fiscal"] == answer
    assert result["remaining"] + prior == annual
    assert round(100 * result["old_required_growth"], 2) == decline
    with pytest.raises(ValueError):
        seasonal(annual, current, annual, annual)


def test_september_direct_movements_are_not_dividends():
    from valuation.earnings_power import roll

    v = dict(
        issues=689,
        buybacks=1801 + 3841,
        dividends=6764,
        paid=6169,
        purchases=5650,
        income=27747,
        oci=586,
        direct=2983 - 2,
    )
    result = roll(343479, 363076, v)
    assert result["net_distributions"] == 11717
    assert result["cash_distributions"] == 11130
    with pytest.raises(ValueError):
        roll(343479, 363076, dict(v, dividends=v["dividends"] + v["paid"]))
