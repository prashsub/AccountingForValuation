from decimal import Decimal as D

import pytest

from valuation.earnings import rates, repeat


@pytest.mark.parametrize("bad", ["0", "-0.10", "NaN", "Infinity"])
def test_invalid_research_rate(bad):
    with pytest.raises(ValueError):
        rates([bad])


def test_reported_annual_denominators():
    for earnings, ending, weighted in [(101832, 7434, 7433), (133749, 7427, 7429)]:
        nums = repeat(D(earnings), D(ending), [".08", ".10", ".12"])
        for r, v in nums.items():
            assert D(v) == D(earnings) / (D(ending) * D(r))
            assert D(v) != D(earnings) / (D(weighted) * D(r))
    with pytest.raises(ValueError):
        rates(["0.1", "0.10"])
