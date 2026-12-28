import pytest

from valuation.transfer_measure import instance, measure


def test_comparative_observation_does_not_duplicate_same_filing():
    ctx = dict(issuer="issuer", security="class", start="open", end="end", accession="filing")
    assert instance(ctx, "line") == instance(dict(ctx, observation="other extraction"), "line")
    assert instance(ctx, "positive-mezzanine-1") == instance(
        dict(ctx, security="new listing"), "positive-mezzanine-1"
    )
    assert instance(ctx, "line") != instance(dict(ctx, accession="amendment"), "line")


def test_empty_is_unmeasured_and_missing_attempts_fail():
    assert measure([], {}, {})["rate"] is None
    with pytest.raises(ValueError):
        measure(["missing"], {}, {})


def test_refusal_counts_and_unreviewed_application_requires_suspension():
    attempts = {"one": dict(status="abstain", before=None, after=None)}
    outcome = {"one": dict(recoverable=True, correct=False, independent=False, conflict=True)}
    assert measure(["one"], attempts, outcome)["known_misses"] == 1
    attempts["one"].update(status="applied", decision=None, after="unverified")
    score = measure(["one"], attempts, outcome)
    assert score["suspension_required"] and score["missed_conflicts"] == 1 and score["rate"] == 0
