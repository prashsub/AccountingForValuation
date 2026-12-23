"""Opt-in reported and normalized views for a reviewed, single common class."""

from dataclasses import asdict, dataclass
from datetime import date, timedelta
from decimal import Decimal

from .claims import Claim, gather, reconcile_claim
from .edgar import duration
from .history import digest
from .observations import exact_amounts
from .selection import Request, Selection


def days(begin, end):
    return (date.fromisoformat(end) - date.fromisoformat(begin)).days


@dataclass(frozen=True)
class Calendar:
    annual_start: str
    annual_end: str
    prior_end: str
    end: str
    previous: str | None = None

    @property
    def start(self):
        return (date.fromisoformat(self.annual_end) + timedelta(days=1)).isoformat()

    def comparable(self):
        annual = days(self.annual_start, self.annual_end) + 1
        current = days(self.annual_end, self.end)
        prior = days(self.annual_start, self.prior_end) + 1
        if duration(self.annual_start, self.annual_end) != "annual":
            return False
        if days(self.prior_end, self.end) not in (364, 365, 366, 371):
            return False
        weekly = annual in (364, 371)
        if weekly:
            if current % 7 or prior % 7:
                return False
        elif abs(current - prior) > 1 or self.end[5:] != self.prior_end[5:]:
            return False
        for q in (1, 2, 3):
            low, high = (91 * q, 91 * q + 7) if weekly else (90 * q, 92 * q)
            if low <= current <= high and low <= prior <= high:
                if q == 1:
                    return self.previous is None
                if not self.previous:
                    return False
                elapsed = days(self.annual_end, self.previous)
                last = current - elapsed
                if weekly:
                    return last in (91, 98) and elapsed in (91 * (q - 1), 91 * (q - 1) + 7)
                return 89 <= last <= 92 and 90 * (q - 1) <= elapsed <= 92 * (q - 1)
        return False


@dataclass(frozen=True)
class Snapshot:
    issuer: str
    calendar: Calendar
    cutoff: str
    kind: str
    claim: Claim
    flows: tuple[tuple[str, Selection], ...]
    reasons: tuple[str, ...]
    trailing: Decimal | None = None
    quarter: Decimal | None = None

    @property
    def reported(self):
        return {k: s.fact.value for k, s in self.claim.selections + self.flows if s.fact}

    @property
    def references(self):
        return {k: s.fact.id for k, s in self.claim.selections + self.flows if s.fact}

    @property
    def id(self):
        return digest(
            [
                "snapshot-v1",
                self.issuer,
                asdict(self.calendar),
                self.cutoff,
                self.kind,
                self.references,
                self.reasons,
            ]
        )


def snapshot(rows, issuer, calendar: Calendar, cutoff, *, kind, known=None, frozen=None):
    rows = tuple(rows)
    c = calendar
    claim = reconcile_claim(rows, issuer, c.start, c.end, cutoff, known=known, frozen=frozen)

    def req(field, end, start=None):
        return Request(issuer, "common", field, end, start)

    requests = dict(
        annual=req("income", c.annual_end, c.annual_start),
        prior=req("income", c.prior_end, c.annual_start),
        current=req("income", c.end, c.start),
        opening_book=req("book", c.annual_end),
        opening_preferred=req("preferred", c.annual_end),
    )
    if c.previous:
        requests["previous"] = req("income", c.previous, c.start)
    for k in ("oci", "issues", "buybacks", "dividends", "direct"):
        requests[k] = req(k, c.end, c.start)
    selected, reasons, v = gather(rows, requests, cutoff, known=known, frozen=frozen)
    reasons.extend(claim.reasons)
    if kind != "operating":
        reasons.append("unsupported issuer classification")
    if not c.comparable():
        reasons.append("incompatible fiscal windows")
    with exact_amounts():
        if not reasons:
            facts = dict(selected)
            if facts["current"].fact.source != facts["prior"].fact.source:
                reasons.append("require comparatives from the same filing version")
            opening = v["opening_book"] - v["opening_preferred"]
            if min(v["opening_preferred"], v["issues"], v["dividends"], v["buybacks"]) < 0:
                reasons.append("invalid claim or transaction sign")
            closing = (
                opening
                + v["current"]
                + v["oci"]
                + v["issues"]
                - v["dividends"]
                - v["buybacks"]
                + v["direct"]
            )
            if closing != claim.common:
                reasons.append("common book roll does not reconcile")
        if reasons:
            return Snapshot(issuer, c, cutoff, kind, claim, selected, tuple(reasons))
        quarter = v["current"] - v["previous"] if c.previous else v["current"]
        return Snapshot(
            issuer,
            c,
            cutoff,
            kind,
            claim,
            selected,
            (),
            v["annual"] + v["current"] - v["prior"],
            quarter,
        )
