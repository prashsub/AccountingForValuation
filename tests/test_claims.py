from dataclasses import replace
from decimal import Decimal

import pytest

from valuation.claims import reconcile_claim
from valuation.observations import Observation, Provenance

START, END, CUTOFF = "2024-01-01", "2024-06-30", "2024-08-02"


def observation(field, value, unit="USD", start=None, end=END):
    src = Provenance(
        "fixture",
        "Q2",
        "2024-07-31",
        None,
        "2024-08-01",
        "2024-08-02T00:00:00Z",
        "v1",
        "fixture-q2",
        1,
        "original",
    )
    return Observation(
        src,
        "I",
        "common",
        "demo",
        field,
        field,
        unit,
        "USD" if unit == "USD" else None,
        "consolidated",
        end,
        start,
        dimensions=(),
        raw=Decimal(value),
    )


def evidence():
    return [
        observation(k, v)
        for k, v in dict(
            assets=500, liabilities=260, total_equity=240, minority=20, book=220, preferred=30
        ).items()
    ] + [
        observation("shares", 50, "shares", end="2023-12-31"),
        observation("shares", 95, "shares"),
        observation("split", 2, "ratio", START),
        *[
            observation(k, v, "shares", START)
            for k, v in dict(issued_shares=2, repurchased_shares=7, basic=97, diluted=101).items()
        ],
    ]


def claim(rows):
    return reconcile_claim(rows, "I", START, END, CUTOFF)


def test_consolidated_claim_and_split():
    result = claim(evidence())
    assert not result.reasons
    assert result.common == 190 and result.ending == 95 and result.book_per_share == 2
    assert result.basic == 97 and result.diluted == 101
    assert len(result.selections) == 13
    assert result == claim(reversed(evidence()))


def test_prior_zero_is_not_current_proof():
    rows = [r for r in evidence() if r.field != "preferred"]
    rows.append(observation("preferred", 0, end="2023-12-31"))
    result = claim(rows)
    assert result.common is None and result.book_per_share is None
    assert "preferred: missing" in result.reasons
    result = claim(rows + [observation("preferred", 0)])
    assert result.common == 220 and not result.reasons


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("minority", 0, "parent equity"),
        ("liabilities", 261, "balance sheet"),
        ("split", 1, "share roll"),
        ("repurchased_shares", 6, "share roll"),
        ("diluted", 95, "weighted shares"),
        ("preferred", 230, "common equity"),
    ],
)
def test_claim_mismatch(field, value, reason):
    result = claim([replace(r, raw=Decimal(value)) if r.field == field else r for r in evidence()])
    assert result.book_per_share is None
    assert any(reason in message for message in result.reasons)


def test_missing_minority_and_unproven_class():
    assert "minority: missing" in claim([r for r in evidence() if r.field != "minority"]).reasons
    assert (
        "shares: unsupported"
        in claim([replace(r, claim=None) if r.field == "shares" else r for r in evidence()]).reasons
    )
