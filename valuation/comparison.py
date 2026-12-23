"""Worked synthetic roll between two observations before the first distribution."""

from dataclasses import asdict, dataclass, replace
from decimal import Decimal
from math import fsum

from .claims import gather
from .decisions import day
from .edgar import available
from .history import digest
from .judgments import apply, synthetic
from .model import numbers, project
from .observations import Observation, Provenance
from .selection import Request


@dataclass(frozen=True)
class Assessment:
    security: str
    claim: str
    anchor: str
    date: str
    sources: tuple[str, ...]
    references: tuple[str, ...]
    decisions: tuple[str, ...]
    book: float
    income: float
    shares: float
    increment: float
    rate: float
    price: float
    decision: float
    value: float

    @property
    def premium(self):
        return self.price - self.value

    @property
    def id(self):
        return digest(["comparison-v1", asdict(self)])


def value(case):
    elapsed = (day(case.date) - day(case.anchor)).days
    if not 0 <= elapsed < 365 or case.shares <= 0:
        raise ValueError("requires a common anchor before the first cash distribution")
    e1 = case.income / case.shares
    e2 = (case.income + case.increment) / case.shares + case.decision
    base = project(case.book / case.shares, [(e1, 5), (e2, 6)], case.rate)
    return base.value * (1 + case.rate) ** (elapsed / 365)


def assess_date(data, cutoff, *, undo=False):
    """Reconstruct one original single-class fixture. Economics are USD and actual shares."""
    cfg = data["dates"][cutoff]
    issuer = data["security"]
    anchor = data["anchor"]
    requests = {
        k: Request(
            issuer,
            "common",
            k,
            anchor,
            data["start"] if k == "income" else None,
            "shares" if k == "shares" else "USD",
            None if k == "shares" else "USD",
        )
        for k in ("book", "income", "shares")
    }
    rows = []
    for doc in data["filings"]:
        filed = doc["filed"]
        src = Provenance(
            "fixture",
            doc["id"],
            filed,
            None,
            available(filed, None),
            None,
            "v1",
            digest(doc),
            None,
            "two_dates",
        )
        for k, r in requests.items():
            if k in doc:
                rows.append(
                    Observation(
                        src,
                        issuer,
                        "common",
                        "fixture",
                        k,
                        k,
                        r.unit,
                        r.currency,
                        r.scope,
                        anchor,
                        r.start,
                        dimensions=(),
                        raw=Decimal(str(doc[k])),
                    )
                )
    selections, reasons, v = gather(rows, requests, cutoff)
    if reasons:
        raise ValueError(str(reasons))
    facts = [s.fact for _, s in selections]
    sources = tuple(sorted({x.source.accession for x in facts}))
    refs = tuple(x.id for x in facts)
    numbers(cfg["price"], cfg["increment"], cfg["rate"])
    if cfg["price"] <= 0 or v["shares"] <= 0:
        raise ValueError("positive price and share count required")
    e2 = (v["income"] + Decimal(str(cfg["increment"]))) / v["shares"]
    item = dict(
        security=issuer,
        anchor=anchor,
        claim="common",
        review="synthetic",
        source_id="+".join(sources),
        available=max(x.source.available for x in facts),
        book=str(v["book"] / v["shares"]),
        e1=str(v["income"] / v["shares"]),
        e2=str(e2),
        d1=5,
        d2=6,
        ending_shares=str(v["shares"]),
        evidence=digest(refs),
    )
    n = cfg["events"] + int(undo)
    if n > len(data["decisions"]) or n < 0 or (undo and n < 2):
        raise ValueError("missing decision")
    if n and digest(refs) != cfg["decision_evidence"]:
        raise ValueError("decision source version changed")
    selected = data["decisions"][:n]
    # This worked example has one decision channel, a year-two EPS adjustment.
    if any(not isinstance(d, dict) or d.get("field") != "e2" for d in selected):
        raise ValueError("two-date decision field must be e2")
    events = synthetic(item, dict(version=1, decisions=selected), cutoff)
    if undo and events[-1].after != events[-2].before:
        raise ValueError("undo must restore the superseded earnings amount")
    adjusted = (
        apply(events, opening=e2, shares=v["shares"], target=events[0].target, cutoff=cutoff)
        if events
        else e2
    )
    case = Assessment(
        issuer,
        "common",
        anchor,
        cutoff,
        sources,
        refs,
        tuple(e.id for e in events),
        float(v["book"]),
        float(v["income"]),
        float(v["shares"]),
        cfg["increment"],
        cfg["rate"],
        cfg["price"],
        float(adjusted - e2),
        0,
    )
    return replace(case, value=value(case))


def compare(old, new):
    """Sequential premium effects include interaction. Standalone effects are an alternative."""
    total = new.premium - old.premium
    if old.date > new.date or (old.security, old.claim, old.anchor) != (
        new.security,
        new.claim,
        new.anchor,
    ):
        return dict(
            ordered={}, unexplained=total, reason="incompatible date, issuer or claim basis"
        )
    groups = dict(
        quote=("price",),
        evidence=("book", "income"),
        shares=("shares",),
        assumptions=("rate", "increment"),
        decision=("decision",),
        time=("date",),
    )

    def premium(x):
        return x.price - value(x)

    point = old
    ordered = {}
    standalone = {}
    for label, keys in groups.items():
        changes = {k: getattr(new, k) for k in keys}
        nxt = replace(point, **changes)
        ordered[label] = premium(nxt) - premium(point)
        standalone[label] = premium(replace(old, **changes)) - premium(old)
        point = nxt
    allocated = fsum(ordered.values())
    return dict(
        ordered=ordered,
        standalone=standalone,
        interaction=allocated - fsum(standalone.values()),
        unexplained=total - allocated,
        total=total,
    )
