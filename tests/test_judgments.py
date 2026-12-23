import json
import runpy
from dataclasses import replace
from decimal import Decimal as D
from pathlib import Path

import pytest

from valuation.judgments import apply, historical, synthetic
from valuation.review import read_csv


def decisions():
    item = read_csv(Path("examples/review.csv").read_text())[0]
    ledger = json.loads(Path("examples/reverse.json").read_text())
    return synthetic(item, ledger, "2025-12-31")


def evaluate(events):
    return apply(
        events, opening=D(16), shares=D(1000), target=decisions()[0].target, cutoff="2025-12-31"
    )


def test_synthetic_event_reversal():
    first, second = decisions()
    assert first.source == "S2" and second.supersedes == first.id
    assert evaluate([first]) == 14 and evaluate([first, second]) == 16
    assert first.field == "e2" and first.tax == "after-tax"
    for bad in [
        replace(second, supersedes=None),
        replace(second, id=first.id),
        replace(second, target="elsewhere"),
        replace(second, recorded="2026-01-01"),
        replace(second, after=D(100)),
    ]:
        with pytest.raises(ValueError):
            evaluate([first, bad])


def test_mixed_tax_and_effect_identity():
    first, _ = decisions()
    pretax = replace(first, unit="USD", amount=D(-2500), tax="pre-tax", rate=D(".2"))
    other = replace(first, id="increment", effect="different", before=D(14), after=D(12))
    assert evaluate([pretax, other]) == 12
    with pytest.raises(ValueError, match="effect"):
        evaluate([pretax, replace(other, effect=first.effect)])
    for bad in [
        replace(pretax, rate=None),
        replace(first, rate=D(".2")),
        replace(first, unit="shares"),
    ]:
        with pytest.raises(ValueError):
            evaluate([bad])


def test_historical_event_path():
    row = runpy.run_path("tests/test_bridge.py")["example"]()
    events = historical(row, shares=D("10000000"), target="snapshot")

    def replay(seq):
        return apply(
            seq, opening=D(16), shares=D("10000000"), target="snapshot", cutoff=row["cutoff"]
        )

    assert replay(events[:3]) == D("15.1") and replay(events) == 16
    assert events[0].tax == "after-tax" and events[0].unit == "USD millions"
    assert events[0].recorded is None and events[0].evidence
    assert events[0].links == ("e1", "e2", "retained equity")
    with pytest.raises(ValueError):
        historical(row, shares=D(10), target="snapshot")
    with pytest.raises(ValueError):
        replay([*events[:3], events[4]])
