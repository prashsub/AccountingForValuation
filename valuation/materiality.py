"""Output-specific exception diagnostics. No overrides of raw evidence or policy."""

from decimal import Decimal as D

from .annual_checks import declarations
from .case import require
from .observations import exact_amounts


def precision(total, parts, *, duplicate=False):
    """(value, XBRL decimals) in identical units, periods and scope, ordinary rounding only."""
    with exact_amounts():
        gap = D(total[0]) - sum(D(x) for x, _ in parts)
        radius = sum(D(1).scaleb(-int(k)) / 2 for _, k in [total, *parts])
    if not gap:
        status = "exact"
    elif duplicate or abs(gap) > radius:
        status = "conflict"
    else:
        status = "rounding-compatible"
    return dict(status=status, residual=str(gap), radius=str(radius))


def envelope(effects):
    """Take joint endpoints for dependent items. Only disjoint groups may add."""
    low = high = D(0)
    seen = set()
    for ids, lo, hi in effects:
        require(ids and not seen.intersection(ids) and len(ids) == len(set(ids)), "overlap")
        seen.update(ids)
        if lo is None or hi is None:
            return None
        require(lo.is_finite() and hi.is_finite() and lo <= hi, "invalid bounds")
        low += lo
        high += hi
    require(seen, "no evidence")
    return [str(low), str(high)]


def sensitivity(ledger, operating):
    if not operating or not ledger.fields.get("lease"):
        return None
    rate, tax = map(D, operating)
    require(
        rate.is_finite() and tax.is_finite() and rate > 0 and 0 <= tax < 1, "operating assumptions"
    )
    total = ledger.fields["lease"].value
    shares = ledger.fields["shares"].value
    require(total >= 0 and shares > 0, "amount or denominator")
    effect = total * (1 - tax) / rate / shares
    return dict(
        rate=str(rate),
        tax=str(tax),
        total=str(total),
        range=envelope([(["lease location"], -effect, D(0))]),
        assumption="All expensed and recurring, unchanged liability classification. No equity adjustment.",
    )


def assess(doc, ledger, raw, operating=None):
    rows = declarations(doc, ledger, raw)
    disagreements = []
    for r in rows:
        if r["event_residual"] is None:
            continue
        # The note events share scope. The equity declaration is a separate disclosure.
        note = next(
            v["row"]
            for v in r["refs"].values()
            if v["context"]["start"] == r["start"]
            and v["context"]["end"] == r["end"]
            and not v["context"]["axes"]
            and v["row"]["concept"].endswith("}DividendsCommonStockCash")
        )
        parts = [(e["value"], r["refs"][str(e["ordinal"])]["row"]["decimals"]) for e in r["events"]]
        item = dict(
            source=r["id"],
            period=r["end"],
            signed_gap=r["difference"],
            events=precision((r["declared"], note["decimals"]), parts),
        )
        if doc["end"] == r["end"] and ledger.fields.get("shares"):
            shares = ledger.fields["shares"].value
            require(shares > 0, "denominator")
            item["one_time_scale"] = str(D(r["difference"]) / shares)
            last = r["events"][-1]
            if last["terms"] and last["terms"]["inclusion"]:
                item["included_declaration"] = last["value"]
        disagreements.append(item)
    a = doc["normalization"]
    return dict(
        version="impact-1",
        source=a["proof"]["source"],
        numerator="direct",
        count_roll="derived" if a["residuals"].get("reported_counts") == "0" else "unknown",
        declarations=disagreements,
        entitlement="unknown",
        distribution="conflict" if "note_less_declared" in a["issues"] else "unverified",
        operating="unsupported",
        lease_sensitivity=sensitivity(ledger, operating),
        joint_effect=envelope([(["entitlement"], None, None)]),
        conclusion="Withheld. Unbounded entitlement or unsupported operating location. Do not sum separate scales.",
    )


def lines(info):
    yield info["conclusion"]
    for row in info["declarations"]:
        yield f"{row['period']} · note less equity USD {row['signed_gap']}. Quarterly note sum {row['events']['status']}."
        if "one_time_scale" in row:
            yield f"One-time scale USD {D(row['one_time_scale']):.6f} per ending share. This does not measure the payable."
        if "included_declaration" in row:
            yield f"Included declaration USD {row['included_declaration']}. Actual settlement and entitlement remain separate."
    lease = info["lease_sensitivity"]
    if lease:
        yield f"Estimated recurring lease-location effect per share at operating rate {lease['rate']} and tax {lease['tax']} is USD {D(lease['range'][0]):.2f} to 0."
        yield lease["assumption"]
