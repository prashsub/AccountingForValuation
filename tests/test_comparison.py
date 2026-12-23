import json
from dataclasses import replace
from pathlib import Path

import pytest

from valuation.comparison import assess_date, compare


def fixture():
    return json.loads(Path("examples/two_dates.json").read_text())


def test_reconstruct_both_dates():
    data = fixture()
    a, b = [assess_date(data, d) for d in data["dates"]]
    assert a.sources == ("A",) and b.sources == ("B", "B/A")
    assert a.price == 125 and b.price == 155
    assert a.value == pytest.approx(150 * 1.1 ** (10 / 365), abs=1e-10)
    assert b.value == pytest.approx((5 + 15 / 0.11) * 1.11 ** (59 / 365 - 1), abs=1e-10)
    assert b.decision == -1
    data["filings"].pop()
    assert assess_date(data, a.date) == a
    with pytest.raises(ValueError, match="source"):
        assess_date(data, b.date)
    changed = fixture()
    changed["filings"][1]["book"] += 1
    with pytest.raises(ValueError, match="source"):
        assess_date(changed, b.date)
    original = fixture()
    restored = assess_date(original, b.date, undo=True)
    assert restored.decision == 0
    assert restored.value - b.value == pytest.approx(1 / 0.11 * 1.11 ** (59 / 365 - 1))
    assert assess_date(original, b.date) == b


def test_signed_ordered_changes():
    data = fixture()
    a, b = [assess_date(data, d) for d in data["dates"]]
    delta = compare(a, b)
    assert list(delta["ordered"]) == [
        "quote",
        "evidence",
        "shares",
        "assumptions",
        "decision",
        "time",
    ]
    steps = delta["ordered"]
    assert steps["quote"] == 30 and steps["evidence"] < 0 and steps["shares"] > 0
    assert steps["decision"] > 0 and steps["time"] < 0 and steps["assumptions"] != 0
    assert abs(delta["unexplained"]) < 1e-10
    assert sum(steps.values()) == pytest.approx(b.premium - a.premium)
    assert sum(delta["standalone"].values()) + delta["interaction"] == pytest.approx(
        sum(steps.values())
    )
    assert delta["interaction"] != 0
    for bad in [
        replace(b, claim="other"),
        replace(b, anchor="2024-12-30"),
        replace(b, date="2024-12-01"),
    ]:
        r = compare(a, bad)
        assert r["reason"] and not r["ordered"]
        assert r["unexplained"] == bad.premium - a.premium
    assert compare(a, replace(b, value=b.value + 1))["unexplained"] == pytest.approx(-1)


def test_future_amendment_and_recorded_event():
    data = fixture()
    day = list(data["dates"])[1]
    data["filings"][-1]["filed"] = day
    with pytest.raises(ValueError, match="source"):
        assess_date(data, day)
    data = fixture()
    data["decisions"][0]["recorded"] = "2025-03-01"
    with pytest.raises(ValueError, match="future"):
        assess_date(data, day)


@pytest.mark.parametrize("increment", [0, 11])
def test_two_date_year_boundary(increment):
    data = fixture()
    date = "2025-02-28"
    data["dates"][date].update(increment=increment, events=0)
    baseline = assess_date(data, date)
    data["dates"][date]["events"] = 1
    data["decisions"][0].update(field="e1", before=15, after=14)
    with pytest.raises(ValueError, match="e2"):
        assess_date(data, date)
    data["decisions"][1].update(field="e1", before=14, after=15)
    with pytest.raises(ValueError, match="e2"):
        assess_date(data, date, undo=True)
    expected = (5 + (15 + increment / 11) / 0.11) * 1.11 ** (59 / 365 - 1)
    assert baseline.value == pytest.approx(expected, rel=0, abs=1e-9)


def test_mixed_year_undo_and_supersession():
    data = fixture()
    day = "2025-02-28"
    changed = assess_date(data, day)
    restored = assess_date(data, day, undo=True)
    delta = compare(changed, restored)
    assert delta["ordered"]["decision"] == pytest.approx(
        -1 / 0.11 * 1.11 ** (59 / 365 - 1), abs=1e-9, rel=0
    )
    assert abs(delta["unexplained"]) < 1e-9
    undo = data["decisions"][1]
    undo.update(field="e1", before=15, after=16, supersedes=None)
    with pytest.raises(ValueError, match="e2"):
        assess_date(data, day, undo=True)
    undo.update(field="e2", before=15, after=16)
    with pytest.raises(ValueError, match="supersession"):
        assess_date(data, day, undo=True)
    undo.update(supersedes="D1", after=17, amount=2)
    with pytest.raises(ValueError, match="restore"):
        assess_date(data, day, undo=True)
