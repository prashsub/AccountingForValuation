import pytest

from valuation.assistance import review_end
from valuation.statement_election import election, exact, tied


def test_changed_evidence_requires_new_confirmation():
    policy = dict(kind="mezzanine", slots=["annual"], precision=False)
    assert election(policy, ["old"], ["old"]) == ("mezzanine", ["annual"])
    for change in (
        dict(slots=[]),
        dict(slots=["annual", "annual"]),
        dict(kind="industry"),
        dict(precision="yes"),
    ):
        with pytest.raises(ValueError):
            election(dict(policy, **change), ["old"], ["old"])
    with pytest.raises(ValueError):
        election(policy, ["old"], ["replacement"])
    assert review_end("statement-lines-1", "2025-12-19", {"through": "2026-12-18"}) == "2026-12-18"


def test_never_construct_a_balancing_amount_or_missing_units():
    for kind in ("mezzanine", "gross", "operating", "outstanding"):
        with pytest.raises(ValueError):
            tied(kind, {}, {})
    with pytest.raises(ValueError):
        exact([], "unknown")
