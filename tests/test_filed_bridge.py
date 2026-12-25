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


def test_treasury_precision_and_near_miss():
    from valuation.share_review import agrees

    # WM issued less treasury at the later balance, compared with rounded EPS note.
    assert agrees(630282461 - 232564661, 397700000, "-5")
    assert not agrees(630282461, 397700000, "-5")
    assert not agrees(630282461 - 232564661, 397700000, "INF")


def test_reject_inferred_parent_scope():
    from valuation.activity import confirm_parent

    with pytest.raises(ValueError):
        confirm_parent({"income": None})
    with pytest.raises(ValueError):
        confirm_parent({"profit": None, "income": None})
