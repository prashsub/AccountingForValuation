"""Public stage counts from the actual recorded baseline, without amounts or quotes."""

from pathlib import Path

import pytest

from valuation.bundles import panel
from valuation.coverage import STAGES, summarize


def test_baseline_unavailable_and_unresolved_claim():
    issuers = panel(Path("examples/panel.csv"))
    rows = []
    recorded = [
        ("claim", ["MSFT"]),
        ("unavailable", ["TXN", "PG", "UNP", "CVX", "CAT", "CMG", "JNJ", "DHI", "WM"]),
    ]
    assert set(issuers) == {s for _, group in recorded for s in group}
    for reason, group in recorded:
        for day in ("2025-12-19", "2026-12-18"):
            stages = dict.fromkeys(STAGES, "unattempted")
            stages.update(
                acquisition="withheld", priced="withheld", quote="withheld", selection="withheld"
            )
            if reason == "claim":
                stages.update(selection="passed", claim="withheld")
            rows.extend(dict(symbol=s, cutoff=day, stages=stages) for s in group)
    result = summarize(rows)
    assert result["dates"] == 20 and result["pairs"] == 10
    assert (
        result["totals"]["selection"]["dated"] == 2 and result["totals"]["selection"]["pairs"] == 1
    )
    assert result["totals"]["claim"]["counts"] == {"unattempted": 18, "withheld": 2}
    assert result["totals"]["priced"]["dated"] == 0
    with pytest.raises(ValueError, match="duplicate"):
        summarize(rows + rows[:1])
    with pytest.raises(ValueError, match="paired"):
        summarize(rows[1:])
