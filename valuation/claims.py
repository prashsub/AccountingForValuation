"""Experimental exact reconciliation for one consolidated USD common class."""

from dataclasses import dataclass
from datetime import date, timedelta
from decimal import ROUND_HALF_EVEN, Context, Decimal, localcontext

from .observations import exact_amounts
from .selection import Request, Selection, select


@dataclass(frozen=True)
class Claim:
    selections: tuple[tuple[str, Selection], ...]
    reasons: tuple[str, ...]
    common: Decimal | None = None
    ending: Decimal | None = None
    basic: Decimal | None = None
    diluted: Decimal | None = None

    @property
    def book_per_share(self):
        with localcontext(
            Context(prec=28, rounding=ROUND_HALF_EVEN, Emin=-9999, Emax=9999, traps=[])
        ):
            return self.common / self.ending if self.common is not None else None


def gather(rows, requests, cutoff, *, known=None, frozen=None):
    """Require all named fields, including explicit zeroes and every frozen reference."""
    rows = tuple(rows)
    if known is not None and frozen is not None:
        raise ValueError("choose one vintage")
    selected = []
    reasons = []
    values = {}
    for label, request in requests.items():
        saved = None if frozen is None else frozen.get(label) or ""
        result = select(rows, request, cutoff, known=known, frozen=saved)
        selected.append((label, result))
        if result.fact is None:
            reasons.append(f"{label}: {result.status}")
        elif result.fact.end > min(cutoff, result.fact.source.filed):
            reasons.append(f"{label}: future period")
        else:
            values[label] = result.fact.value
    return tuple(selected), reasons, values


def reconcile_claim(rows, issuer, start, end, cutoff, *, known=None, frozen=None):
    """Explicit parent book includes preferred. Flows and weighted counts use closing split units."""
    opening = (date.fromisoformat(start) - timedelta(days=1)).isoformat()
    if end <= opening:
        raise ValueError("invalid claim interval")
    requests = {
        k: Request(issuer, "common", k, end)
        for k in ("assets", "liabilities", "total_equity", "minority", "book", "preferred")
    }

    def shares(field, day, begin=None, unit="shares"):
        return Request(issuer, "common", field, day, begin, unit, None)

    requests.update(
        opening_shares=shares("shares", opening),
        shares=shares("shares", end),
        split=shares("split", end, start, "ratio"),
    )
    for k in ("issued_shares", "repurchased_shares", "basic", "diluted"):
        requests[k] = shares(k, end, start)
    selected, reasons, v = gather(rows, requests, cutoff, known=known, frozen=frozen)
    if reasons:
        return Claim(selected, tuple(reasons))
    with exact_amounts():
        if min(v["assets"], v["liabilities"], v["minority"], v["preferred"]) < 0:
            reasons.append("unsupported negative asset, liability or competing claim")
        if v["assets"] - v["liabilities"] != v["total_equity"]:
            reasons.append("balance sheet does not reconcile")
        if v["total_equity"] - v["minority"] != v["book"]:
            reasons.append("parent equity does not reconcile")
        common = v["book"] - v["preferred"]
        if common <= 0:
            reasons.append("nonpositive common equity")
        if (
            min(v["opening_shares"], v["split"], v["shares"]) <= 0
            or min(v["issued_shares"], v["repurchased_shares"]) < 0
        ):
            reasons.append("invalid share or split magnitude")
        if (
            v["opening_shares"] * v["split"] + v["issued_shares"] - v["repurchased_shares"]
            != v["shares"]
        ):
            reasons.append("share roll does not reconcile")
        if not 0 < v["basic"] <= v["diluted"]:
            reasons.append("weighted shares inconsistent")
        if reasons:
            return Claim(selected, tuple(reasons))
        return Claim(selected, (), common, v["shares"], v["basic"], v["diluted"])
