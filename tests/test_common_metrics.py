"""Annual arithmetic only. The filing adapter independently validates roles."""

import pytest

from valuation.common_metrics import check_basic


@pytest.mark.parametrize(
    "gross,outside,common,basic,diluted,eps",
    [
        # Original 10-K 0000018230-25-000008, amounts and counts in millions.
        ("10788", "-4", "10792", "486.7", "489.4", "22.17"),
        # Original 10-K 0000093410-25-000009 on the same basis.
        ("17749", "88", "17661", "1810", "1817", "9.76"),
    ],
)
def test_parent_and_basic_numerator_are_separate_controls(
    gross, outside, common, basic, diluted, eps
):
    assert check_basic(gross, outside, common, basic, diluted, eps, 2) == eps
    with pytest.raises(ValueError):
        check_basic(gross, outside, gross, basic, diluted, eps, 2)
    with pytest.raises(ValueError):
        check_basic(gross, outside, common, diluted, diluted, eps, 2)
