"""Offline measurement only. No new mappings, claims, judgments or estimates."""

from collections import Counter
from decimal import Decimal

from .annual_notes import EPS, SHARES, USD, X, measure
from .edgar import duration
from .financial_platform import COMPONENTS, CORE, unit
from .financial_store import require
from .history import digest, encode
from .ledger_facts import extract
from .statement_views import same_units

VERSION = "core-field-1"
PERIODS = ("oldest", "previous", "annual", "prior", "current")


def counts(periods, slots, fields):
    result = {}
    for section, names in fields.items():
        tally = Counter(
            periods.get(slot, {}).get(section, {}).get(name, "period unavailable")
            for slot in slots
            for name in names
        )
        total = len(names) * len(slots)
        verified = tally.pop("verified", 0)
        result[section] = dict(
            required=total,
            verified=verified,
            complete=verified == total and total > 0,
            reasons=dict(tally),
        )
    return result


def scope_matches(ctx, issuer, start, end):
    return (
        ctx["entity"] == issuer
        and ctx["scope"] == "undimensioned"
        and ctx["start"] == start
        and (ctx["instant"], ctx["end"]) == ((end, None) if start is None else (None, end))
    )


def common_column(view, name, fact, ctx, end):
    """Allow only the directly checked common column on the reviewed historical bridge."""
    from .statement_views import gaap

    return (
        name == "shares"
        and view.get("status") == "reconciled"
        and any(d.get("treatment") == "separate-retirement-1" for d in view.get("decisions", []))
        and gaap(fact["concept"]) == "CommonStockSharesOutstanding"
        and ctx["scope"] == "dimensional"
        and ctx["entity"] == view["identity"]["issuer"]
        and (ctx["instant"], ctx["start"], ctx["end"]) == (end, None, None)
        and len(ctx["axes"]) == 1
        and [gaap(x) for x in ctx["axes"][0][1:]]
        == ["StatementEquityComponentsAxis", "CommonStockMember"]
    )


def supported(line, values):
    amount = Decimal(str(line["standardized"]))
    parts = line["components"]
    name = line["measure"]
    if not parts:
        return amount in values.values()
    if name not in ("shares", "liabilities") or set(parts) != set(COMPONENTS[name]):
        return False
    sums = {}
    for part, keys in parts.items():
        unique = {values[k] for k in keys}
        if len(unique) != 1:
            return False
        sums[part] = unique.pop()
    calculated = (
        sums["issued"] - sums["treasury_shares"] if name == "shares" else sum(sums.values())
    )
    return calculated == amount


def same_context(original, stored):
    """Extraction uses axis tuples. The immutable ledger serializes them as arrays."""
    return encode(original) == encode(stored)


def field_status(line, period, view, original):
    if not line:
        return "absent"
    if line["gap"]:
        return line["gap"]
    if not line["facts"] or line["standardized"] is None:
        return "unsupported"
    name = line["measure"]
    start = None if name in CORE["balance"] else period["start"]
    units = unit(name)
    expected = (
        measure(EPS)
        if units == "USD/share"
        else [[X + "unit", SHARES if units == "shares" else USD]]
    )
    values = {}
    for fid in line["facts"]:
        obs = view["facts"][fid]
        fact = obs["row"]
        source = view["sources"][obs["receipt"]]
        meta = source["identity"]
        issuer = view["identity"]["issuer"]
        if not (
            meta["issuer"] == issuer
            and meta["role"] == "primary"
            and meta["accession"] == fact["accession"]
            and meta["end"] == period["end"]
            and source["available"] == period["available"] <= view["cutoff"]
            and obs["mapping"] == period["mapping"]
            and fid == digest([obs["observation"], fact["key"]])
            and fact["sha256"] == source["sha256"]
        ):
            return "source scope"
        inv = original(obs["receipt"], source)
        if (
            inv["rows"][fact["ordinal"]] != fact
            or not same_context(inv["contexts"][fact["context"]], obs["context"])
            or not same_units(inv["units"][fact["unit"]], obs["unit"])
            or fact["nil"]
            or fact["reason"]
        ):
            return "changed original"
        if not scope_matches(obs["context"], issuer, start, period["end"]) and not common_column(
            view, name, fact, obs["context"], period["end"]
        ):
            return "context"
        if line["unit"] != units or not same_units(obs["unit"], expected):
            return "unit"
        values[fid] = Decimal(fact["value"])
    return "verified" if supported(line, values) else "unverified calculation"


def verify(db, report):
    """Re-extract approved originals, once per content key per run. Never use a later vintage."""
    cache = {}

    def original(key, source):
        if key not in cache:
            cache[key] = extract(db.raw(key, source["available"]), source, standard=True)
        return cache[key]

    items = []
    totals = Counter()
    for n, row in enumerate(report["rows"], 1):
        if row["request"]["excluded"]:
            continue
        view = row.get("statements")
        statuses = {}
        refs = {}
        if view:
            for slot, p in view["periods"].items():
                require(
                    slot in PERIODS
                    and duration(p["start"], p["end"]) == p["span"]
                    and p["span"] in (("annual",) if slot in PERIODS[:3] else ("quarter", "ytd")),
                    "slot",
                )
                refs[slot] = {k: p[k] for k in ("start", "end", "available", "mapping")}
                statuses[slot] = {}
                for section, fields in CORE.items():
                    lines = {x["measure"]: x for x in p["statements"][section]}
                    statuses[slot][section] = {
                        f: field_status(lines.get(f), p, view, original) for f in fields
                    }
        summary = counts(statuses, PERIODS, CORE)
        totals.update(k for k, r in summary.items() if r["complete"])
        items.append(
            dict(
                position=n,
                financial=row.get("financial"),
                periods=refs,
                fields=statuses,
                summary=summary,
            )
        )
    return dict(
        schema=VERSION,
        denominator=len(items),
        complete={k: totals[k] for k in CORE},
        rows=items,
        scope="Original US GAAP primary facts across three annual and two matched interim slots. All core fields required. Unknown periods receive no credit. No claim approval.",
    )
