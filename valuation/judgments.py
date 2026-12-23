"""Version-one judgment adapters. Existing ledgers remain authoritative and unchanged."""

from dataclasses import dataclass
from decimal import Decimal

from .decisions import day, source_fingerprint, validate_ledger, validate_sources


@dataclass(frozen=True)
class Event:
    id: str
    target: str
    security: str
    claim: str
    source: str
    field: str
    period: str
    effective: str
    recorded: str | None
    effect: str
    supersedes: str | None
    unit: str
    amount: Decimal
    before: Decimal
    after: Decimal
    tax: str
    rate: Decimal | None
    rationale: str
    evidence: str
    links: tuple[str, ...]
    retrospective: bool = False

    def delta(self, shares):
        amount = self.amount
        if self.tax == "pre-tax" and self.rate is not None and 0 <= self.rate < 1:
            amount *= 1 - self.rate
        elif self.tax != "after-tax" or self.rate is not None:
            raise ValueError("ambiguous tax basis")
        if self.unit == "USD/share":
            return amount
        if self.unit not in ("USD", "USD millions") or not shares.is_finite() or shares <= 0:
            raise ValueError("verify units and actual shares")
        return amount * (1000000 if self.unit == "USD millions" else 1) / shares


def apply(events, *, opening, shares, target, cutoff):
    """Replay one target and field in order. Links describe consequences, never extra deltas."""
    current = opening
    seen = set()
    active = {}
    scope = None
    last = None
    for e in events:
        key = (e.security, e.claim, e.field, e.retrospective)
        if (
            not all([target, e.id, e.effect, e.source, e.rationale, e.evidence, *key[:3]])
            or e.target != target
            or (scope and scope != key)
        ):
            raise ValueError("incompatible judgment target")
        scope = key
        if (e.recorded is None) != e.retrospective:
            raise ValueError("missing recording date")
        stamp = day(e.recorded or e.effective)
        if not day(e.effective) <= stamp <= day(cutoff) or (last and stamp < last):
            raise ValueError("judgment chronology")
        last = stamp
        if e.id in seen or e.supersedes != active.get(e.effect):
            raise ValueError("duplicate effect or invalid supersession")
        if (
            not all(x.is_finite() for x in (e.before, e.after, e.amount))
            or e.before != current
            or e.before + e.delta(shares) != e.after
        ):
            raise ValueError("judgment does not reconcile")
        active[e.effect] = e.id
        seen.add(e.id)
        current = e.after
    return current


def synthetic(item, ledger, cutoff):
    """Map a single-security ledger after the existing v1 validation."""
    date = day(cutoff)
    validate_ledger(ledger, validate_sources([item], date), date)
    target = source_fingerprint(item)
    return tuple(
        Event(
            d["id"],
            target,
            d["security"],
            d["claim"],
            d["source_id"],
            d["field"],
            item["anchor"],
            d["effective"],
            d["recorded"],
            d["field"],
            d["supersedes"],
            d["unit"],
            Decimal(str(d["amount"])),
            Decimal(str(d["before"])),
            Decimal(str(d["after"])),
            d["tax_basis"],
            None,
            d["rationale"],
            d["source_id"],
            (d["field"], "retained equity"),
        )
        for d in ledger["decisions"]
    )


def historical(row, *, shares, target):
    """Bridge deltas already include tax and TTM signs. Retain the original tax description."""
    if not shares.is_finite() or shares <= 0:
        raise ValueError("provide actual shares")
    current = Decimal(str(row["bridge"]["reported"]["net"])) * 1000000 / shares
    events = []
    for d in row["bridge"]["steps"]:
        if d["unit"] != "USD millions" or d["rule_version"] != 1:
            raise ValueError("unknown historical step")
        delta = Decimal(str(d["amount"]))
        after = current + delta * 1000000 / shares
        for value, point in [(current, d["before"]), (after, d["after"])]:
            # The historical bridge stores floating outputs. Bound conversion noise in both units.
            if abs(value - Decimal(str(point["eps"]))) > Decimal("1e-10") or abs(
                value * shares / 1000000 - Decimal(str(point["net"]))
            ) > Decimal("1e-8"):
                raise ValueError("historical share basis or step mismatch")
        events.append(
            Event(
                d["id"],
                target,
                d["security"],
                d["claim"],
                d["source_id"],
                "run rate",
                d["period"],
                d["effective"],
                None,
                d["supersedes"] or d["id"],
                d["supersedes"],
                d["unit"],
                delta,
                current,
                after,
                "after-tax",
                None,
                d["rationale"],
                d["tax_basis"] + " · " + d["evidence"],
                ("e1", "e2", "retained equity"),
                True,
            )
        )
        current = after
    return tuple(events)
