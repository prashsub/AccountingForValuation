from dataclasses import replace
from decimal import Decimal

import pytest

from valuation.observations import Observation, Provenance
from valuation.selection import Request, select


def fact(acc="A", day=2, seen=3, value=10):
    filed = f"2025-02-{day:02}"
    src = Provenance(
        "fixture",
        acc,
        filed,
        None,
        f"2025-02-{day + 1:02}",
        f"2025-02-{seen:02}T00:00:00Z",
        "v1",
        acc,
        1,
        "original",
    )
    return Observation(
        src,
        "I",
        "common",
        "demo",
        "Equity",
        "book",
        "USD",
        "USD",
        "consolidated",
        "2024-12-31",
        dimensions=(),
        raw=Decimal(value),
    )


REQ = Request("I", "common", "book", "2024-12-31")


def test_journal_reversion(tmp_path):
    import json
    import runpy

    from valuation import edgar
    from valuation.history import connect

    fixture = runpy.run_path("tests/test_edgar.py")
    cik = fixture["CIK"]
    sub, _ = fixture["feed"](tmp_path)
    with connect(tmp_path) as db:
        for code in ("3000", "6000", "3000"):
            sub["sic"] = code
            (tmp_path / f"{cik}-submissions.json").write_text(json.dumps(sub))
            edgar.ingest(db, cik, tmp_path, True, "")
    with connect(tmp_path) as db:
        rows = edgar.observation_history(db, cik, claim="common")
    a, b, c = [r for r in rows if r.source.accession == fixture["ACC"] and r.field == "assets"]
    req = Request(cik, "common", "assets", a.end, scope="issuer-wide", dimensions=None)
    assert a.source.payload_id == c.source.payload_id != b.source.payload_id
    assert select(rows, req, "2025-02-12").fact == c
    assert select(rows, req, "2025-02-12", frozen=a.id).fact == a


def test_three_vintages():
    a, b, c = fact(), fact("B", 5, 6, 11), fact("C", 7, 15, 12)
    rows = [c, a, b, c]
    cutoff = "2025-02-10"
    assert select(rows, REQ, "2025-02-05").fact == a
    assert select(rows, REQ, cutoff).fact == c
    assert select(rows, REQ, cutoff, known="2025-02-10T12:00:00+01:00").fact == b
    assert select(rows, REQ, cutoff, frozen=a.id).fact == a
    assert select([b, c], REQ, cutoff, frozen=a.id).status == "unavailable"
    assert select(rows, REQ, "2025-02-07", frozen=c.id).fact is None
    with pytest.raises(ValueError):
        select(rows, REQ, cutoff, known=c.source.observed, frozen=a.id)


def test_selection_audit():
    a = fact(value=0)
    b = replace(fact("B", 6, 8), dimensions=(("segment", "east"),))
    c = replace(b, dimensions=(), unit="shares")
    day = "2025-02-10"
    result = select([a, b, c], REQ, day)
    assert result.status == "zero" and result.fact == a
    assert dict(result.audit) == {b.id: "dimensions", c.id: "unit", a.id: "zero"}
    assert select([b, c], REQ, day).status == "unsupported"
    assert select([], REQ, day).status == "missing"
    assert select([replace(a, raw=None)], REQ, day).status == "missing"
    assert select([a, replace(a, raw=Decimal(3))], REQ, day).status == "ambiguous"
    assert (
        select(
            [replace(a, source=replace(a.source, observed=None))], REQ, day, known=a.source.observed
        ).status
        == "unavailable"
    )
    late = replace(
        a, source=replace(a.source, sequence=2, payload_id="new", observed="2025-02-12T00:00:00Z")
    )
    assert select([late, a], REQ, day, known=a.source.observed).fact == a
    assert select([late, a], REQ, day).fact == late
    assert (
        select(
            [a, replace(a, source=replace(a.source, sequence=2), raw=Decimal(4))], REQ, day
        ).status
        == "ambiguous"
    )


@pytest.mark.parametrize(
    ("accepted", "release", "before", "effective"),
    [
        (None, "2025-02-03", "2025-02-03", "2025-02-04"),
        ("2025-02-03T23:15:00-05:00", "2025-02-03", "2025-02-04", "2025-02-05"),
        ("2025-02-03T23:15:00-05:00", "2025-02-07", "2025-02-06", "2025-02-07"),
    ],
)
def test_public_priority_uses_effective_day(accepted, release, before, effective):
    a = fact(value=100)
    b = fact("B", 3, 8, 90)
    b = replace(b, source=replace(b.source, available=release, accepted=accepted))
    for rows in ([a, b], [b, a]):
        assert select(rows, REQ, before).fact == a
        assert select(rows, REQ, effective).fact == b
        assert select(rows, REQ, effective, frozen=a.id).fact == a
        assert select(rows, REQ, before, frozen=b.id).status == "unavailable"
        assert select(rows, REQ, effective, known="2025-02-07T23:59:59Z").fact == a
        assert select(rows, REQ, effective, known=b.source.observed).fact == b
        tied = replace(a, source=replace(a.source, available=effective))
        result = select([tied, b], REQ, effective)
        assert result.status == "ambiguous" and result.fact is None
        assert set(dict(result.audit).values()) == {"conflicting filings"}
