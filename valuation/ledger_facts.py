"""Original inline observations, preserving rejected alternatives and their source keys."""

import re
from decimal import Decimal

from .annual_notes import primary_xml
from .financial_store import fact, require
from .inline_inventory import IX, NIL, contexts, expanded, units

TRANSFORMS = {
    "http://www.xbrl.org/inlineXBRL/transformation/2015-02-26": {"numdotdecimal", "zerodash"},
    "http://www.xbrl.org/inlineXBRL/transformation/2020-02-12": {"num-dot-decimal", "fixed-zero"},
}


def numeric(text, fmt, sign, scale):
    require(sign in (None, "-") and re.fullmatch("-?[0-9]{1,2}", scale), "modifier")
    if fmt in ("fixed-zero", "zerodash"):
        require(text in ("-", "–", "—", "−"), "unrecognized dash")
        text = "0"
    elif fmt in ("numdotdecimal", "num-dot-decimal"):
        require(
            re.fullmatch(r"(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?", text), "separator"
        )
        text = text.replace(",", "")
    else:
        require(fmt is None and re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", text), "numeric")
    require(len(text) < 28 and abs(int(scale)) <= 18, "precision")
    return str(Decimal((sign or "") + text).scaleb(int(scale)))


def supported(namespace, fmt, standard):
    if standard and namespace == "http://www.xbrl.org/inlineXBRL/transformation/2022-02-16":
        return fmt in ("num-dot-decimal", "fixed-zero")
    return fmt in TRANSFORMS.get(namespace, ())


def extract(raw, source, *, standard=False):
    import hashlib

    require(
        b"<!ENTITY" not in raw and hashlib.sha256(raw).hexdigest() == source["sha256"],
        "source bytes",
    )
    root = primary_xml(raw)
    return _inventory(root, root, source, standard)


def _inventory(root, resources, source, standard):
    """Numeric facts belong to root. A validated document set can share resources."""
    doc = source["identity"]
    inv = dict(
        schema="inventory-1",
        accession=doc["accession"],
        contexts=contexts(resources),
        units=units(resources),
        rows=[],
    )
    for n in root.iter(IX + "nonFraction"):
        fields = {name: n.get(name) for name in ("sign", "decimals", "precision", "format")}
        row = dict(
            **fields,
            accession=doc["accession"],
            sha256=source["sha256"],
            ordinal=len(inv["rows"]),
            locator=n.get("id"),
            concept=expanded(n, n.get("name")),
            context=n.get("contextRef"),
            unit=n.get("unitRef"),
            scale=n.get("scale", "0"),
            nil=n.get(NIL) in ("true", "1"),
            raw="".join(n.itertext()).strip(),
            value=None,
            reason=None,
        )
        inv["rows"].append(row)
        try:
            context = inv["contexts"][row["context"]]
            require(
                int(context["entity"]) == int(doc["issuer"]) and context["scope"] != "unknown",
                "scope",
            )
            require(inv["units"].get(row["unit"]), "unit")
            require(not row["nil"], "nil")
            fmt = row["format"]
            if fmt:
                prefix, fmt = fmt.split(":")
                require(supported(n.nsmap.get(prefix), fmt, standard), "unsupported transform")
            row["value"] = numeric(row["raw"], fmt, row["sign"], row["scale"])
        except (KeyError, TypeError, ValueError, ArithmeticError):
            row["reason"] = "nil" if row["nil"] else "unsupported scope, unit or transform"
        row["key"] = fact(inv, row, source)["key"]
    require(inv["rows"], "no numeric contexts")
    return inv


def mapping(inv, doc, start, *, standard=False):
    from . import statement_views as views
    from .annual_notes import SHARES, X, measure
    from .edgar import duration
    from .refresh_facts import BALANCES, COUNTS, FLOWS

    span = duration(start, doc["end"])
    require(span in (("annual",) if doc["form"] == "10-K" else ("quarter", "ytd")), "period")
    candidates = {}
    balances, flows, counts = BALANCES, FLOWS, COUNTS
    if standard:
        balances = balances | views.BALANCE
        flows = flows | views.CASH | views.MOVEMENTS
        counts = counts | views.SHARE_FIELDS
    for field, tags in (balances | flows).items():
        for tag in tags if isinstance(tags, tuple) else [tags]:
            candidates.setdefault(tag, []).append(field)
    values = {}
    rejected = {}
    for r in inv["rows"]:
        ns, _, tag = r["concept"].partition("}")
        if not ns.startswith(("{http://fasb.org/us-gaap/", "{https://fasb.org/us-gaap/")):
            continue
        if standard and not views.gaap(r["concept"]):
            continue
        for field in candidates.get(tag, []):
            c = inv["contexts"].get(r["context"], {})
            unit = [[X + "unit", SHARES]] if field in counts else measure(tag)
            reason = r["reason"]
            if not reason and c.get("scope") != "undimensioned":
                reason = "dimensions"
            if not reason and not views.same_units(inv["units"].get(r["unit"]), unit):
                reason = "units"
            since = None if field in balances else start
            if not reason and (c.get("start"), c.get("end") or c.get("instant")) != (
                since,
                doc["end"],
            ):
                reason = "period"
            if reason:
                rejected.setdefault(reason, []).append([field, r["key"]])
                continue
            v = Decimal(r["value"])
            if field.endswith("eps"):
                amount = float(v)
            elif v == v.to_integral_value():
                amount = int(v)
            else:
                rejected.setdefault("fractional base unit", []).append([field, r["key"]])
                continue
            values.setdefault(field, []).append(
                dict(
                    key=r["key"],
                    ordinal=r["ordinal"],
                    concept=tag,
                    context=r["context"],
                    unit=r["unit"],
                    start=since,
                    end=doc["end"],
                    value=amount,
                )
            )
    facts = {}
    conflicts = []
    for field, rows in values.items():
        if len({Decimal(inv["rows"][r["ordinal"]]["value"]) for r in rows}) == 1:
            facts[field] = rows[0]["value"]
        else:
            conflicts.append(field)
    result = dict(
        source=doc,
        start=start,
        span=span,
        reported=facts,
        alternatives=values,
        conflicts=sorted(conflicts),
        rejected=rejected,
    )
    if standard:
        views.classify(inv, doc, start, result)
        if span == "ytd":
            begin = views.quarter_start(inv, doc["end"])
            result["quarter"] = mapping(inv, doc, begin, standard=True) if begin else None
    return result
