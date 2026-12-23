"""Opt-in, single-field selection over supplied evidence, with a reason per candidate."""

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime

from .edgar import available
from .observations import Observation, instant


@dataclass(frozen=True)
class Request:
    issuer: str
    claim: str | None
    field: str
    end: str
    start: str | None = None
    unit: str = "USD"
    currency: str | None = "USD"
    scope: str = "consolidated"
    dimensions: tuple[tuple[str, str], ...] | None = ()


@dataclass(frozen=True)
class Selection:
    status: str
    fact: Observation | None
    audit: tuple[tuple[str, str], ...]


def select(rows, request: Request, cutoff: str, *, known=None, frozen=None) -> Selection:
    """Use eligible public versions, an inclusive local time, or one saved observation ID."""
    cutoff = date.fromisoformat(cutoff).isoformat()
    if known is not None and frozen is not None:
        raise ValueError("choose one vintage")
    when = datetime.fromisoformat(instant(known)) if known is not None else None
    audit = {}
    effective = {}
    groups = defaultdict(dict)
    unknown = False
    unsupported = False

    def result(status, fact=None):
        return Selection(status, fact, tuple(sorted(audit.items())))

    for row in rows:
        if (row.issuer, row.field, row.start, row.end) != (
            request.issuer,
            request.field,
            request.start,
            request.end,
        ):
            continue
        src = row.source
        key = row.id
        effective[key] = max(src.available, available(src.filed, src.accepted))
        if effective[key] > cutoff:
            audit[key] = "after cutoff"
        elif frozen is not None and frozen != key:
            audit[key] = "outside manifest"
        elif when and src.observed and datetime.fromisoformat(src.observed) > when:
            audit[key] = "observed later"
        elif mismatch := next(
            (
                k
                for k in ("claim", "unit", "currency", "scope", "dimensions")
                if getattr(row, k) != getattr(request, k)
            ),
            None,
        ):
            unsupported = True
            audit[key] = mismatch
        elif when and (src.observed is None or src.sequence is None):
            unknown = True
            audit[key] = "unknown observation history"
        else:
            audit[key] = "candidate"
            groups[src.provider, src.accession][key] = row

    if unknown:
        return result("unavailable")
    if not groups:
        return result(
            "unavailable" if frozen is not None else "unsupported" if unsupported else "missing"
        )
    eligible = []
    for candidates in groups.values():
        facts = list(candidates.values())
        # Sequence orders metadata changes only. Never resolve conflicting amounts by arrival.
        if len({f.economic_id for f in facts}) != 1 or (
            len(facts) > 1 and any(f.source.sequence is None for f in facts)
        ):
            for f in facts:
                audit[f.id] = "conflicting accession"
            return result("ambiguous")
        last = max(f.source.sequence or 0 for f in facts)
        for f in facts:
            if (f.source.sequence or 0) == last:
                eligible.append(f)
            else:
                audit[f.id] = "earlier selection"
    latest = max(effective[f.id] for f in eligible)
    winners = []
    for f in eligible:
        if effective[f.id] == latest:
            winners.append(f)
        else:
            audit[f.id] = "earlier filing"
    if len({f.economic_id for f in winners}) != 1:
        for f in winners:
            audit[f.id] = "conflicting filings"
        return result("ambiguous")
    winner = min(winners, key=lambda f: f.id)
    for f in winners:
        audit[f.id] = "equivalent"
    status = "missing" if winner.value is None else "zero" if winner.value == 0 else "selected"
    audit[winner.id] = status
    return result(status, winner if winner.value is not None else None)
