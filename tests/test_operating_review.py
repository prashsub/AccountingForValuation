"""FY2026 restricted balance-sheet controls, USD millions."""

import pytest

from valuation.operating_review import included


def test_restricted_is_subset_not_addition():
    assert included(11300, 3800, 7500, 55908, 36348) == (52108, 28848)
    for values in [
        (11300, 3800, 3800, 55908, 36348),
        (11300, 3800, 7500, 3800, 3800),
        (11300, 3800, None, 55908, 36348),
    ]:
        with pytest.raises(ValueError):
            included(*values)
