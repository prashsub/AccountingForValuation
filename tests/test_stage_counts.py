import pytest

from valuation.stage_counts import count, stages


def test_denominator_includes_skipped_and_separate_claims():
    row = dict(
        issuer="issuer",
        security="first",
        cutoff="2025-12-19",
        stages=dict.fromkeys(stages, "skipped"),
    )
    other = dict(row, security="second", stages={**row["stages"], "identity": "assisted"})
    stats = count([row, other])
    assert stats["attempts"] == stats["securities"] == 2
    assert stats["issuers"] == 1
    assert stats["stages"]["identity"]["passed"] == 1
    assert stats["stages"]["growth"]["skipped"] == 2
    with pytest.raises(ValueError):
        count([row, row])
    with pytest.raises(ValueError):
        count([dict(row, stages={})])
