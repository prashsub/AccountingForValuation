"""Validation and application for synthetic, after-tax per-share decisions."""

from datetime import date
from decimal import Decimal, InvalidOperation

from .history import digest
from .model import numbers
from .screen import screen

FIELDS = ("e1", "e2")
TEXT = (
    "id",
    "security",
    "claim",
    "source_id",
    "effective",
    "recorded",
    "author_role",
    "field",
    "unit",
    "tax_basis",
    "rationale",
)
REQUIRED = {*TEXT, "amount", "before", "after", "supersedes"}


def day(value):
    result = date.fromisoformat(value)
    if result.isoformat() != value:
        raise ValueError("use YYYY-MM-DD dates")
    return result


def validate_sources(watch, cutoff):
    index = {}
    for w in watch:
        sym = w["security"]
        if not sym.strip() or sym in index:
            raise ValueError("missing or duplicate security")
        if not w["source_id"].strip() or w["claim"] != "common" or w["review"] != "synthetic":
            raise ValueError("identify a unique synthetic source and common claim")
        if not day(w["anchor"]) <= day(w["available"]) <= cutoff:
            raise ValueError("source unavailable at cutoff")
        for k in ("book", "e1", "d1", "e2", "d2"):
            numbers(float(w[k]))
        index[sym] = w
    if not index:
        raise ValueError("empty watchlist")
    return index


def source_fingerprint(item):
    """Canonical decimal values, with no float conversion or precision rounding."""
    fields = dict(item)
    for k in ("book", "e1", "d1", "e2", "d2", "ending_shares", "diluted_shares", "other_claim"):
        if fields.get(k) in ("", None):
            fields[k] = None
            continue
        try:
            value = Decimal(str(fields[k]))
        except InvalidOperation as exc:
            raise ValueError(f"invalid source amount for {k}") from exc
        if not value.is_finite():
            raise ValueError("nonfinite source evidence")
        sign, digits, exponent = value.as_tuple()
        coefficient = "".join(map(str, digits)).rstrip("0")
        fields[k] = [sign, coefficient, exponent + len(digits) - len(coefficient)] if value else 0
    return digest(["common-source-v1", "USD/share", "shares", fields])


def validate_ledger(document, index, cutoff, *, verified_prefix=0):
    if (
        set(document) != {"version", "decisions"}
        or type(document["version"]) is not int
        or document["version"] != 1
        or not isinstance(document["decisions"], list)
    ):
        raise ValueError("expected version 1 decision list")
    seen = set()
    latest = {}
    for position, d in enumerate(document["decisions"]):
        if (
            not isinstance(d, dict)
            or set(d) != REQUIRED
            or any(
                not isinstance(d[k], str) or not d[k].strip() or d[k] != d[k].strip() for k in TEXT
            )
        ):
            raise ValueError("incomplete decision record")
        if d["id"] in seen:
            raise ValueError("duplicate decision ID")
        seen.add(d["id"])
        sym, field = d["security"], d["field"]
        item = index.get(sym)
        if not item and position < verified_prefix:
            # A previously validated decision stays dormant while its issuer is absent.
            continue
        if not item or d["claim"] != item["claim"] or d["source_id"] != item["source_id"]:
            raise ValueError("decision source, security or claim mismatch")
        if field not in FIELDS or d["unit"] != "USD/share" or d["tax_basis"] != "after-tax":
            raise ValueError("only after-tax USD/share earnings decisions are supported")
        if not day(item["available"]) <= day(d["effective"]) <= day(d["recorded"]) <= cutoff:
            raise ValueError("future or unavailable decision")
        prior = latest.get((sym, field))
        if d["supersedes"] != (prior["id"] if prior else None) or (
            prior and d["recorded"] < prior["recorded"]
        ):
            raise ValueError("overlapping decisions or invalid supersession")
        numbers(d["before"], d["amount"], d["after"])
        old = Decimal(str(prior["after"] if prior else item[field]))
        if (
            Decimal(str(d["before"])) != old
            or not d["amount"]
            or old + Decimal(str(d["amount"])) != Decimal(str(d["after"]))
        ):
            raise ValueError("before, signed amount and after must reconcile")
        latest[sym, field] = d
    return latest


def claim_state(item):
    if item.get("other_claim") in (None, "") or not item.get("claim_date"):
        return "missing"
    when = day(item["claim_date"])
    if when != day(item["anchor"]):
        return "stale" if when < day(item["anchor"]) else "future"
    value = float(item["other_claim"])
    numbers(value)
    return "observed zero" if value == 0 else "other claims require reconciliation"


def assess(item, quotes, policy, cutoff, active):
    """Preserve source strings. Supersession replaces the target, never adds twice."""
    adjusted = dict(item)
    for field in FIELDS:
        adjusted[field] = float(active[field]["after"] if field in active else item[field])
    state = claim_state(item)
    issues = []
    if item["industry"] != "operating":
        issues.append(
            "Separate method required. Bank funding and regulatory capital need specialist review."
            if item["industry"] == "bank"
            else "Separate industry method required."
        )
    if state != "observed zero":
        issues.append("Other claim evidence · " + state)
    for field in ("ending_shares", "diluted_shares"):
        count = float(item[field])
        numbers(count)
        if count <= 0:
            issues.append("Positive " + field.replace("_", " ") + " required.")
    if issues:
        row = dict(
            security=item["security"],
            inputs=adjusted,
            policy=policy,
            cutoff=cutoff.isoformat(),
            status="Insufficient evidence",
            warnings=issues,
        )
    else:
        row = screen(adjusted, quotes, cutoff, policy)
    row.update(
        reported=dict(item),
        active=active,
        claim_state=state,
        source_fingerprint=source_fingerprint(item),
    )
    # Identity concerns effective economics. Ledger and observation timestamps belong to run ID.
    row["input_id"] = digest(
        [source_fingerprint(adjusted), row.get("quote"), policy, row["cutoff"], state]
    )
    return row
