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


def test_market_requires_both_permissions(tmp_path):
    from valuation.earnings import permitted_market

    for flag in ("price_allowed", "metrics_allowed"):
        feed = dict(price_allowed=True, metrics_allowed=True)
        feed[flag] = False
        assert permitted_market(feed, tmp_path) == {}


@pytest.mark.parametrize("bad", ["0", "-1", "NaN", "Infinity"])
def test_no_reverse_for_invalid_close(bad):
    from valuation.earnings import reverse

    with pytest.raises(ValueError):
        reverse(bad, ["0.08"])
