"""Read-only statement projection over the existing content-addressed ledger."""

import json

from .financial_reader import reopen
from .financial_store import require
from .history import digest

SCHEMA = "financial-input-1"
# Minimum lines for the displayed view, not a test of filing or model completeness.
CORE = {
    "income": ("sales", "operating", "pretax", "tax", "income", "basic", "diluted", "eps"),
    "balance": ("assets", "liabilities", "book", "cash", "shares"),
    "cash": ("cash_flow", "investing", "financing", "cash_capex"),
}
GROUPS = {
    "income": "sales operating pretax tax income profit outside allocated participation basic diluted eps diluted_eps equity_method comprehensive",
    "balance": "assets liabilities redeemable balance_total total book cash shares common preferred preferred_outstanding capital combined_capital retained treasury treasury_shares issued issued_less_treasury minority parent oci payable",
    "cash": "cash_flow investing financing cash_capex paid purchases withheld_cash issuance_cash",
}
COUNTS = "shares basic diluted issued treasury_shares issued_less_treasury issued_new count vested retired_shares repurchased preferred_outstanding".split()
COMPONENTS = {
    "liabilities": (
        "LiabilitiesCurrent",
        "OperatingLeaseLiabilityNoncurrent",
        "FinanceLeaseLiabilityNoncurrent",
        "LongTermDebtNoncurrent",
        "OtherLiabilitiesNoncurrent",
    ),
    "shares": ("issued", "treasury_shares"),
    "parent": ("assets", "liabilities", "total", "book", "minority"),
    "income": ("profit", "outside"),
    "participation": ("income", "allocated"),
    "issued_less_treasury": ("issued", "treasury_shares"),
}


def unit(name):
    if name in COUNTS:
        return "shares"
    return "USD/share" if name in ("eps", "diluted_eps") else "USD"


def group(name):
    return next((k for k, v in GROUPS.items() if name in v.split()), "equity")


def statements(db, key, cutoff):
    """Resolve a pinned graph once. Never scan newer records or read prior model outputs."""
    s = reopen(db, key, cutoff)
    graph = {}

    def visit(uid):
        if uid not in graph:
            # reopen checked current grants, dates, raw bytes and every ancestor.
            rec = json.loads(db._read("record", uid))
            graph[uid] = rec
            for parent in rec["parents"]:
                visit(parent)

    visit(key)
    at = s["identity"]["cutoff"]
    sources = {k: r["data"] for k, r in graph.items() if r["kind"] == "source"}
    observations = {}
    for role, oid in s["observations"].items():
        rec = graph[oid]
        require(rec["kind"] == "observation", "observation")
        observations[role] = dict(
            id=oid,
            version=rec["version"],
            receipts=rec["parents"],
            facts=len(rec["data"]["value"]["rows"]),
        )
    facts = {}

    def select(slot, name, period):
        adjustment = period.get("adjustment", {})
        change = adjustment.get("role") == name
        role = "comparative" if change and not adjustment.get("column") else slot
        mid = s["mapping_ids"][role]
        record = graph[mid]
        require(record["kind"] == "mapping", "mapping")
        mapped = record["data"]["value"]
        (oid,) = record["parents"]
        inventory = graph[oid]["data"]["value"]
        if change and adjustment.get("column"):
            chosen = [a for a in mapped["equity_columns"] if a["key"] in adjustment["evidence"]]
        else:
            chosen = period.get("adjusted_sources", {}).get(
                name, mapped["alternatives"].get(name, [])
            )
        ids = []
        for alt in chosen:
            row = inventory["rows"][alt["ordinal"]]
            require(row["key"] == alt["key"], "changed locator")
            (source,) = [i for i in graph[oid]["parents"] if sources[i]["sha256"] == row["sha256"]]
            fid = digest([oid, row["key"]])
            facts[fid] = dict(
                receipt=source,
                observation=oid,
                mapping=mid,
                row=row,
                context=inventory["contexts"][row["context"]],
                unit=inventory["units"][row["unit"]],
            )
            ids.append(fid)
        return ids

    periods = {}
    for slot, period in s["accounts"]["periods"].items():
        mid = s["mapping_ids"][slot]
        m = graph[mid]
        require(period["mapping"] == mid and m["kind"] == "mapping", "period mapping")
        sections = {k: [] for k in (*CORE, "equity")}
        reported = period["reported"]
        values = period["values"]
        conflicts = period["conflicts"]
        for name in sorted(set(reported) | set(values) | set(conflicts)):
            ids = select(slot, name, period)
            parts = {}
            if not ids and name in values:
                for part in COMPONENTS.get(name, ()):
                    items = select(slot, part, period)
                    if items:
                        parts[part] = items
                        ids.extend(items)
            conflict = name in conflicts
            resolved = (
                conflict
                and (s["status"] == "reconciled" or name in period.get("precision_reviews", {}))
                and name in values
                and period.get("eligibility", {}).get(name) == "normalized"
            )
            value = None if conflict and not resolved else values.get(name)
            gap = "competing contexts" if conflict and not resolved else None
            if not ids:
                gap = "no supported fact locator"
                value = None
            elif value is None and not gap:
                gap = "standardization unavailable"
            sections[group(name)].append(
                dict(
                    id=digest([key, slot, name]),
                    measure=name,
                    unit=unit(name),
                    reported=reported.get(name) if not conflict and ids else None,
                    standardized=value,
                    facts=ids,
                    components=parts,
                    reconciled_conflict=resolved,
                    gap=gap,
                    adjustment=period.get("adjustment")
                    if period.get("adjustment", {}).get("role") == name
                    else None,
                )
            )
        missing = {
            k: [
                n
                for n in fields
                if not any(
                    line["measure"] == n and line["standardized"] is not None
                    for line in sections[k]
                )
            ]
            for k, fields in CORE.items()
        }
        periods[slot] = dict(
            start=period["start"],
            end=period["source"]["end"],
            available=m["available"],
            span=period["span"],
            mapping=mid,
            version=m["version"],
            statements=sections,
            missing=missing,
            conflicts=conflicts,
        )
    lines = [x for p in periods.values() for sec in p["statements"].values() for x in sec]
    return dict(
        schema=SCHEMA,
        financial=key,
        version=graph[key]["version"],
        cutoff=at,
        identity=s["identity"],
        units=s["units"],
        status=s["status"],
        periods=periods,
        issues=s["issues"],
        decisions=s["decisions"],
        confirmations=s["accounts"].get("confirmations", []),
        sources=sources,
        observations=observations,
        facts=facts,
        levels=dict(
            L1=any(x["facts"] for x in lines), L2=any(x["standardized"] is not None for x in lines)
        ),
    )
