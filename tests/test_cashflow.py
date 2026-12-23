from dataclasses import replace
from fractions import Fraction as F
from unittest.mock import patch

import pytest

from valuation.cashflow import Operations, Period, fcff, residual

PATH = Operations(
    "DEMO", "2025-12-31", "USD", 100, (Period(20, 5, 20), Period(21, 4.2, 2.4)), 0.1, 0.02, 0.14
)


def test_separate_terminals():
    # Exact reference using independently specified cash receipts and ending capital.
    next_cash = F(612, 5) * F(12, 100)
    tail = next_cash / F(8, 100)
    expected = -5 / F(11, 10) + (F(72, 5) + tail) / F(11, 10) ** 2
    assert expected == F(1750, 11)
    with patch("valuation.cashflow.operating_value", side_effect=AssertionError):
        cash = fcff(PATH)
    re = residual(PATH)
    assert cash.flows == pytest.approx((-5, 14.4))
    assert cash.next_flow == pytest.approx(14.688)
    assert cash.terminal == pytest.approx(183.6)
    assert re.flows == pytest.approx((5, 4.8))
    assert re.terminal == pytest.approx(61.2)
    assert re.forecast_id == cash.forecast_id == PATH.id
    for result in (cash, re):
        assert result.value == pytest.approx(float(expected), abs=1e-10)
    assert abs(re.value - cash.value) < 0.01


def test_flat_cash_and_residual():
    path = replace(PATH, periods=(Period(20, 5, 0),), growth=0, terminal_return=0.15)
    assert fcff(path).value == pytest.approx(150)
    assert residual(path).value == pytest.approx(150)


@pytest.mark.parametrize(
    "fields",
    [
        dict(growth=0.1),
        dict(growth=0.0999999),
        dict(periods=()),
        dict(periods=(Period(1, 0, -100),)),
        dict(rate=float("nan")),
        dict(terminal_return=None),
    ],
)
def test_unsupported_economic_path(fields):
    with pytest.raises(ValueError):
        fcff(replace(PATH, **fields))
