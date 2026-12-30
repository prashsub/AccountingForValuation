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
                support=supporting_checks(db, view, statuses),
            )
        )
    return dict(
        schema=VERSION,
        denominator=len(items),
        complete={k: totals[k] for k in CORE},
        rows=items,
        scope="Original US GAAP primary facts across three annual and two matched interim slots. All core fields required. Unknown periods receive no credit. No claim approval.",
    )


def obstacles(status, mapping):
    """Explain every unsupported core line with pointers into its original observation."""
    result = {}
    for fields in status.values():
        for name, reason in fields.items():
            if reason == "verified":
                continue
            rejected = {}
            for cause, entries in mapping["rejected"].items():
                keys = [key for field, key in entries if field == name]
                if keys:
                    rejected[cause] = keys
            result[name] = dict(
                reason=reason,
                candidates=[r["key"] for r in mapping["alternatives"].get(name, [])],
                rejected=rejected,
                need="Verify the exact fiscal period, consolidated scope, unit and economic role in the original.",
            )
    return result


def claim_checks(periods):
    """Signed tests of stated components. A difference is never an inferred missing input."""
    result = {}
    for previous, slot in (("previous", "annual"), ("previous", "prior"), ("annual", "current")):
        inputs = {
            f"{s}.{name}": value
            for s in (previous, slot)
            for name, value in periods.get(s, {}).get("values", {}).items()
        }

        def compare(*terms):
            factors = {}
            for term in terms:
                field = term.lstrip("-")
                name = (
                    field.replace("@", previous + ".")
                    if field.startswith("@")
                    else slot + "." + field
                )
                factors[name] = -1 if term.startswith("-") else 1
            missing = [key for key in factors if inputs.get(key) is None]
            difference = (
                None if missing else sum(sign * inputs[key] for key, sign in factors.items())
            )
            return dict(coefficients=factors, missing=missing, difference=difference)

        result[slot] = dict(
            book_change=compare("book", "-@book"),
            ownership=compare("total", "-book", "-minority"),
            parent_income=compare("profit", "-outside", "-income"),
            allocation=compare("income", "-allocated"),
            share_change=compare("shares", "-@shares"),
            outstanding=compare("shares", "-issued", "treasury_shares"),
            basic_to_diluted=compare("diluted", "-basic"),
            issuance_less_retirement=compare("issued_new", "-retired_shares"),
            award_settlement=compare("credit", "-compensation", "-issuance_cash", "withheld_cash"),
            cash_settlement=compare("purchases", "-retired"),
            dividend_payable=compare("payable", "-@payable", "-declared", "paid"),
            direct_equity=compare(
                "book", "-@book", "-comprehensive", "-credit", "retired", "declared"
            ),
            financing_after_identified_flows=compare(
                "financing", "paid", "purchases", "withheld_cash", "-issuance_cash"
            ),
        )
    return result


def supporting_checks(db, view, statuses):
    import json

    if not view:
        return None
    # statements() has already reopened this graph at the cutoff and checked every parent.
    periods = {}
    for slot, p in view["periods"].items():
        mapping = json.loads(db._read("record", p["mapping"]))["data"]["value"]
        lines = {x["measure"]: x for section in p["statements"].values() for x in section}
        periods[slot] = dict(
            mapping=p["mapping"],
            obstacles=obstacles(statuses[slot], mapping),
            values={k: x["standardized"] for k, x in lines.items() if not x["gap"]},
            facts={k: x["facts"] for k, x in lines.items()},
        )
    return dict(
        periods=periods,
        comparisons=claim_checks(periods),
        basis="Closing shares differ from weighted EPS denominators. Compare opening and closing only after checking class, splits and vintage. Cash and accrual differences, other financing and awards need their own explanation. Missing inputs stay unknown. No claim or score is granted by these tests.",
    )


def precision_bounds(rows):
    """Intersect rounding ranges for like observations. No selection or tie policy."""
    from .claim_roll import radius
    from .observations import exact_amounts

    require(len(rows) >= 2, "need multiple observations")
    with exact_amounts():
        points = [(Decimal(str(r["value"])), radius([r])) for r in rows]
        require(all(v.is_finite() for v, _ in points), "nonfinite amount")
        lower = max(v - half for v, half in points)
        upper = min(v + half for v, half in points)
        if len({v for v, _ in points}) == 1:
            relation = "identical"
        elif lower > upper:
            relation = "disjoint"
        elif lower < upper:
            relation = "overlap"
        elif any(not half for _, half in points) and all(
            not half or abs(v - lower) < half for v, half in points
        ):
            relation = "exact point"
        else:
            relation = "boundary"
    return dict(relation=relation, lower=str(lower), upper=str(upper))


def conflict_ranges(inv, mapped):
    """Compare only duplicates with the same full concept, context and unit."""
    result = {}
    for field in mapped["conflicts"]:
        rows = [inv["rows"][r["ordinal"]] for r in mapped["alternatives"][field]]
        keys = [r["key"] for r in rows]
        require(len(set(keys)) == len(rows) >= 2, "duplicate or missing evidence")
        bases = {
            encode([r["concept"], inv["contexts"][r["context"]], inv["units"][r["unit"]]])
            for r in rows
        }
        bounds = dict(relation="different basis")
        if len(bases) == 1:
            try:
                bounds = precision_bounds(rows)
            except (ValueError, ArithmeticError):
                bounds = dict(relation="unknown precision")
        result[field] = dict(keys=keys, **bounds)
    return result


def presentation_checks(inv, issuer, mapped):
    """Keep alternative cash and income captions separate. Never fill a missing line."""
    from .operating_history import FLOW, PRETAX
    from .statement_election import SHARE_TAGS, collect, exact

    tags = (
        "PaymentsToAcquireProductiveAssets",
        FLOW["cash_capex"],
        "Revenues",
        "RevenueFromContractWithCustomerIncludingAssessedTax",
        FLOW["sales"],
        *PRETAX,
        *SHARE_TAGS,
    )
    captions = {}
    for tag in tags:
        try:
            matches = collect(inv, issuer, mapped, [tag], tag in SHARE_TAGS).get(tag)
            if matches:
                captions[tag] = dict(keys=[r["key"] for r in matches], amount=exact(matches, tag))
        except (ValueError, ArithmeticError):
            captions[tag] = dict(reason="check scope, unit, precision or competing amounts")
    difference = None
    if all("amount" in captions.get(tag, {}) for tag in SHARE_TAGS):
        issued, treasury, outstanding = (captions[tag]["amount"] for tag in SHARE_TAGS)
        difference = issued - treasury - outstanding
    return dict(captions=captions, outstanding_difference=difference)


def review_period(db, key, issuer, cutoff, *, face=False):
    """Rebuild a primary period for review only. No writes, approvals or claim changes."""
    from .ledger_facts import mapping

    record = db.get(key, cutoff)
    require(record["kind"] == "mapping" and record["version"] == "gaap-primary-4", "mapping")
    mapped = record["data"]["value"]
    doc = mapped["source"]
    (oid,) = record["parents"]
    observation = db.get(oid, cutoff)
    require(
        observation["kind"] == "observation" and observation["version"] == "primary-2",
        "observation",
    )
    sources = [(uid, db.get(uid, cutoff)["data"]) for uid in observation["parents"]]
    ((uid, source),) = [(k, s) for k, s in sources if s["identity"]["role"] == "primary"]
    meta = source["identity"]
    signature = ["mapping", record["available"], [oid], record["version"], [doc, mapped["start"]]]
    require(
        meta["issuer"] == issuer
        and meta["accession"] == doc["acc"]
        and meta["name"] == doc["primary"]
        and all(meta[k] == doc[k] for k in ("form", "end", "filed", "accepted", "available"))
        and source["available"] == record["available"] == observation["available"]
        and source["available"] == doc["available"] <= cutoff
        and record["data"]["signature"] == digest(signature),
        "primary filing scope",
    )
    raw = db.raw(uid, cutoff)
    inv = extract(raw, source, standard=True)
    require(digest(inv) == digest(observation["data"]["value"]), "changed observation")
    rebuilt = mapping(inv, doc, mapped["start"], standard=True)
    require(digest(rebuilt) == digest(mapped), "changed mapping")
    result = dict(
        mapping=key,
        observation=oid,
        primary=uid,
        cutoff=cutoff,
        conflicts=conflict_ranges(inv, rebuilt),
        presentation=presentation_checks(inv, issuer, rebuilt),
    )

    if face:
        from .statement_face import trace

        result["face"] = trace(raw, inv, rebuilt, result)
    return result
