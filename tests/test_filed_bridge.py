"""Controls on supported real presentations and incomplete reviews."""

import pytest

from valuation.filed_bridge import partition, rights


def test_no_book_inference_from_income():
    with pytest.raises(ValueError, match="instrument"):
        rights({}, {})
    with pytest.raises(ValueError, match="instrument"):
        rights({"class": "preferred"}, {})


def test_quarter_partition_excludes_cumulative_overlap():
    periods = [
        ("2026-01-01", "2026-03-31"),
        ("2026-04-01", "2026-06-30"),
        ("2026-07-01", "2026-09-30"),
    ]
    partition(periods, "2026-01-01", "2026-09-30")
    for invalid in [periods[1:], periods + [("2026-01-01", "2026-09-30")], periods[:2]]:
        with pytest.raises(ValueError):
            partition(invalid, "2026-01-01", "2026-09-30")
