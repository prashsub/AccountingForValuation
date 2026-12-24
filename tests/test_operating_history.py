"""Microsoft 2025 annual ledger and the original historical December experiment."""

import pytest

from valuation.operating_history import rundown, select_cell


def test_later_comparative_cannot_rewrite_original():
    from valuation.edgar import available

    doc = dict(acc="0000950170-25-100235", form="10-K", filed="2025-07-30", end="2025-06-30")
    row = dict(
        accn=doc["acc"],
        form="10-K",
        filed=doc["filed"],
        start="2024-07-01",
        end=doc["end"],
        val=101832000000,
    )
    assert available(doc["filed"], "2025-07-30T20:11:40.000Z") == "2025-07-31"
    assert select_cell([row], doc, row["start"]) == row["val"]
    with pytest.raises(ValueError):
        select_cell([dict(row, accn="0001193125-26-323660")], doc, row["start"])


def test_fixed_book_fade_control():
    seq = rundown(900494748873.5949, 99888982663.76388, 0.1, 7432377655, 5, {})
    assert round(seq[-1], 2) == 12.12
    assert seq[-1] == pytest.approx(0.1 * 900494748873.5949 / 7432377655)
    assert all(x > y for x, y in zip(seq, seq[1:]))
