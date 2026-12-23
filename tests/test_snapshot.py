import runpy
from dataclasses import replace
from decimal import Decimal

import pytest

from valuation.snapshot import Calendar, snapshot

fixture = runpy.run_path("tests/test_claims.py")
obs = fixture["observation"]
CAL = Calendar("2023-01-01", "2023-12-31", "2023-06-30", "2024-06-30", "2024-03-31")


def sample(calendar=CAL):
    end = calendar.end
    rows = []
    for r in fixture["evidence"]():
        rows.append(
            replace(
                r,
                end=end if r.end == fixture["END"] else calendar.annual_end,
                start=calendar.start if r.start else None,
            )
        )

    def flow(k, v, start=None, finish=None):
        return obs(k, v, start=start, end=finish or end)

    rows += [
        flow("income", 100, calendar.annual_start, calendar.annual_end),
        flow("income", 40, calendar.annual_start, calendar.prior_end),
        flow("income", 50, calendar.start),
        flow("book", 160, None, calendar.annual_end),
        flow("preferred", 10, None, calendar.annual_end),
    ]
    if calendar.previous:
        rows.append(flow("income", 24, calendar.start, calendar.previous))
    for k, v in dict(oci=1, issues=2, dividends=5, buybacks=7, direct=-1).items():
        rows.append(flow(k, v, calendar.start))
    return [
        replace(
            r,
            source=replace(
                r.source,
                filed="2024-11-01",
                available="2024-11-02",
                observed="2024-11-04T00:00:00Z",
            ),
        )
        for r in rows
    ]


def build(rows, cal=CAL, kind="operating", **kwargs):
    return snapshot(rows, "I", cal, "2024-11-03", kind=kind, **kwargs)


@pytest.mark.parametrize(
    ("calendar", "quarter"),
    [
        (Calendar("2023-01-01", "2023-12-31", "2023-03-31", "2024-03-31"), 50),
        (CAL, 26),
        (Calendar("2023-01-01", "2023-12-31", "2023-09-30", "2024-09-30", "2024-06-30"), 26),
        (Calendar("2023-01-01", "2023-12-30", "2023-07-01", "2024-06-29", "2024-03-30"), 26),
        (Calendar("2022-12-25", "2023-12-30", "2023-06-24", "2024-06-29", "2024-03-30"), 26),
    ],
)
def test_normalized_flows(calendar, quarter):
    rows = sample(calendar)
    result = build(rows, calendar)
    assert not result.reasons
    assert result.trailing == 110 and result.quarter == quarter
    assert result.claim.common == 190
    assert result.reported["current"] == 50 and result.reported["prior"] == 40
    assert build(rows, calendar, frozen=result.references).id == result.id
    assert build(rows, calendar, known="2024-11-03T00:00:00Z").trailing is None


@pytest.mark.parametrize(
    "problem", ["period", "dimensions", "claim", "roll", "bank", "quarter", "different filing"]
)
def test_withheld_snapshot(problem):
    cal = CAL
    rows = sample()
    if problem == "period":
        cal = replace(cal, prior_end="2023-03-31")
        rows = sample(cal)
    if problem == "quarter":
        cal = replace(cal, previous=None)
    for i, r in enumerate(rows):
        if problem == "claim" and r.field == "preferred":
            rows[i] = replace(r, claim=None)
        if problem == "roll" and r.field == "direct":
            rows[i] = replace(r, raw=Decimal(0))
        if r.field == "income" and r.end == cal.prior_end:
            if problem == "dimensions":
                rows[i] = replace(r, dimensions=(("division", "A"),))
            if problem == "different filing":
                rows[i] = replace(r, source=replace(r.source, accession="other"))
    result = build(rows, cal, "bank" if problem == "bank" else "operating")
    assert result.reasons and result.trailing is None and result.quarter is None


def test_correction_frozen_snapshot():
    rows = sample()
    original = build(rows)
    updates = []
    for r in rows:
        if r.field == "income" and r.end in (CAL.prior_end, CAL.end):
            updates.append(
                replace(
                    r,
                    source=replace(
                        r.source,
                        accession="A2",
                        payload_id="amend",
                        filed="2024-11-02",
                        available="2024-11-03",
                        observed="2024-11-07T00:00:00Z",
                    ),
                    raw=Decimal(45) if r.end == CAL.prior_end else r.raw,
                )
            )
    assert build(rows + updates).trailing == 105
    assert build(rows + updates, known="2024-11-05T00:00:00Z").id == original.id
    assert build(rows + updates, frozen=original.references).id == original.id
    assert build(rows + updates, frozen={}).reasons


@pytest.mark.parametrize("precision", [3, 8, 28, 64])
def test_exact_scaled_reconciliation(precision):
    from decimal import ROUND_DOWN, Inexact, localcontext

    rows = [replace(r, scale=6) if r.unit in ("USD", "shares") else r for r in sample()]

    def alter(field, value):
        return [replace(r, raw=Decimal(value), scale=0) if r.field == field else r for r in rows]

    valid = [
        replace(r, raw=Decimal("100000001"), scale=0)
        if r.field == "income" and r.end == CAL.annual_end
        else r
        for r in rows
    ]
    for i, r in enumerate(valid):
        if r.field == "income" and r.end == CAL.previous:
            valid[i] = replace(r, raw=Decimal("24000000.001"), scale=0)
    with localcontext() as caller:
        caller.prec = precision
        caller.rounding = ROUND_DOWN
        caller.clear_flags()
        caller.traps[Inexact] = False
        before = repr(caller)
        for field, wrong in [
            ("assets", "500000001"),
            ("direct", "-999999"),
            ("split", "2.00000001"),
            ("shares", "95000001"),
        ]:
            broken = (
                alter(field, wrong)
                if field != "shares"
                else [
                    replace(r, raw=Decimal(wrong), scale=0)
                    if r.field == "shares" and r.end == CAL.end
                    else r
                    for r in rows
                ]
            )
            assert build(broken).trailing is None
        caller.traps[Inexact] = True
        result = build(valid)
        assert result.trailing == 110000001
        assert result.quarter == Decimal("25999999.999")
        assert result.claim.book_per_share == 2
        assert replace(result.claim, ending=Decimal(3)).book_per_share == Decimal(
            "63333333.33333333333333333333"
        )
        caller.traps[Inexact] = False
        assert repr(caller) == before


def test_unsupported_magnitudes_fail_before_formatting():
    r = sample()[0]
    for raw, scale in [(Decimal("1e5000"), 0), (Decimal(1), -10000), (Decimal("9" * 501), 0)]:
        with pytest.raises(ValueError, match="magnitude"):
            replace(r, raw=raw, scale=scale)
