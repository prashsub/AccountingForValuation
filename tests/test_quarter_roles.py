"""September 2026 filed columns, USD millions."""

import pytest

from valuation.quarter_roles import bridge, number


def test_current_comparative_sign_and_reversal():
    assert number("(207", ")") == -207000000
    for value, end in (("(207", ""), ("207", ")"), ("", ""), ("2,07", "")):
        with pytest.raises(ValueError):
            number(value, end)
    current = (36629000000, -207000000, 36422000000)
    prior = (27747000000, 3086000000, 30833000000)
    year = (133749000000, -4963000000, 128786000000)
    result = bridge(year, current, prior)
    assert result == (142631000000, -8256000000, 134375000000)
    with pytest.raises(ValueError):
        bridge(year, (*current[:2], prior[2]), prior)
