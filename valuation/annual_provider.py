"""Trace optional normalized amounts through the same unpriced annual workflow."""

from collections import Counter
from decimal import Context, localcontext
from decimal import Decimal as D

from .bundles import check
from .common_metrics import reconcile
from .history import digest
from .inline_inventory import key
from .standardized import READER
from .statement_comparison import LABELS, TAGS, match_cell, provider, spec, verified_export
from .statement_first import match_staged


def authorize(feed, path, manifest, entries):
    check(
        feed.get("metrics_allowed") is True and feed["synthetic"] is False,
        "Research permission required.",
    )
    seal = verified_export(path, manifest, entries)
    check(seal["version"] == READER, "Use a verified generic statement export.")
    return seal


def select(doc, normalized, expected):
    """Only absent roles may fall back. Never turn a contradictory role into a miss."""
    selected = {}
    trace = {}
    for name, native in expected.items():
        start, end, unit = spec(name, doc["start"], doc["end"])
        candidates = [r for r in normalized if r["field"] == name]
        if not candidates:
            selected[name] = native
            trace[name] = dict(status="filing", value=native)
            continue
        dated = [r for r in candidates if (r["start"], r["end"]) == (start, end)]
        check(
            dated
            and all(
                r["scope"] == "entity"
                and r["basis"] == "raw"
                and type(r["sign"]) is int
                and r["sign"] == 1
                and (type(r["decimals"]) is int or r["decimals"] == "INF")
                and r["concept"] == "us-gaap_" + TAGS[name]
                and r["label"] == LABELS[name]
                and r["role"] in ("IncomeStatement", "ComprehensiveIncome")
                for r in dated
            ),
            "Verify the normalized period, role, scope and sign.",
        )
        cell = match_cell(dated, name, start, end, unit)
        check(
            cell["status"] == "direct" and D(cell["value"]) == D(native),
            "Normalized amount or scope conflicts with annual evidence.",
        )
        if any(f["tag"] == name for f in doc["facts"]):
            match_staged(doc, name, cell)
        selected[name] = cell["value"]
        trace[name] = dict(cell, status="corroborated", observations=dated)
    return selected, trace


def apply(row, doc, entry, path, seal):
    hist = row.get("history")
    extra = row.get("additional_common") or {}
    if not hist and not extra.get("common"):
        return dict(
            status="excluded", reason="A normalized statement cannot replace a verified EPS role."
        )
    if hist:
        expected = dict(
            net=hist["gross"],
            income=hist["common"],
            basic=hist["weighted"],
            diluted=hist["diluted"],
        )
    else:
        e = extra["evidence"]
        expected = {k: e[k] for k in ("gross", "outside", "basic", "diluted")}
        expected[e["source"]] = e["common"]
    source = key(entry)
    check(source == doc["normalization"]["proof"]["source"], "Changed source.")
    observations = provider(path.parent, entry, seal, strict=tuple(expected))
    amounts, trace = select(doc, observations, expected)
    with localcontext(Context(prec=70)):
        if hist:
            numerator = D(amounts["income"])
            total = D(amounts["net"])
            if hist["allocation"] is None:
                check(total == numerator, "Parent or common scope mismatch.")
            else:
                check(
                    total - D(hist["allocation"]) == numerator, "Preserve the two-class allocation."
                )
            basic, diluted = D(amounts["basic"]), D(amounts["diluted"])
            eps = D(hist["basic_eps"])
            check(
                0 < basic <= diluted and (numerator / basic).quantize(eps) == eps,
                "Verify EPS and weights.",
            )
            hist.update(
                gross=amounts["net"],
                common=amounts["income"],
                weighted=amounts["basic"],
                diluted=amounts["diluted"],
            )
        else:
            selected = dict(
                e,
                common=amounts[e["source"]],
                **{k: amounts[k] for k in ("gross", "outside", "basic", "diluted")},
            )
            row["additional_common"] = reconcile(selected)
    return dict(
        status="checked",
        export=path.stem,
        source=source,
        payload=seal["items"][source],
        accession=doc["accession"],
        available=entry["chain"][0]["available"],
        fields=trace,
    )


def consume(row, doc, entry, path, seal):
    try:
        trace = apply(row, doc, entry, path, seal)
    except (ArithmeticError, ValueError, KeyError, TypeError, AttributeError, IndexError, OSError):
        reason = "Resolve the annual export, signed roles and original filing before using these observations."
        row.update(history=None, reason=reason, annual_provider=dict(status="veto", reason=reason))
        row.pop("additional_common", None)
        return False
    row["annual_provider"] = trace
    return True


def summary(rows, path):
    counts = Counter()
    for row in rows:
        info = row.setdefault(
            "annual_provider", dict(status="excluded", reason="Original filing checks incomplete.")
        )
        counts[info["status"]] += 1
        if info["status"] == "checked":
            info["annual"] = (row.get("annual_input") or {}).get("id")
            if not info["annual"]:
                counts["unresolved"] += 1
            for field in info["fields"].values():
                counts[field["status"]] += 1
                if "control" in field:
                    counts["staged"] += 1
        info["id"] = digest(info)
    return dict(version="annual-provider-1", export=path.stem, counts=dict(counts))


def describe(info):
    if "reason" in info:
        return info["reason"]
    return (
        "Annual inputs · "
        + ", ".join(f"{k} {v['status']}" for k, v in info["fields"].items())
        + ". Original roles and parent controls required."
    )
