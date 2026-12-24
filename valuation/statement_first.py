"""Opt-in annual statement checks from sealed generic exports and targeted exceptions."""

import argparse
import hashlib
import json
import re
from collections import Counter
from pathlib import Path

from .annual_adapter import Ledger, scope_id
from .annual_feed import release
from .assessment import load, store
from .bundles import check
from .context_evidence import validate_chain
from .coverage import index, pinned
from .development import roster
from .history import digest, revision
from .inline_inventory import READER as INVENTORY
from .inline_inventory import address, key
from .observations import amount, exact_amounts
from .report import STYLE, table
from .review import parse
from .standardized import READER
from .statement_comparison import calculate, match_cell, provider, spec, verified_export

BALANCE = ("assets", "resources", "liabilities", "total_equity")
ACTIVITY = (
    "all_cash",
    "opening_cash",
    "cash_change",
    "cf_operating",
    "cf_financing",
    "cf_investing",
    "exchange",
    "exchange_continuing",
)
ATTRIBUTION = ("gross", "outside", "net")
FIELDS = BALANCE + ACTIVITY + ATTRIBUTION


def exception(entry, doc, inventory, reads):
    """Only the parent role. No full native reconciliation or primary-table extraction."""
    link = json.loads((inventory / address(entry)).read_bytes())
    reads["inventory links"] += 1
    (uid,) = link["inventories"]
    proof = doc["normalization"]["proof"]
    check(
        link["accessions"] == entry["accessions"]
        and link["source"] == key(entry)
        and link["reader"] == INVENTORY
        and uid == proof["reports"][0]["inventory"]
        and re.fullmatch("[a-f0-9]{64}", uid),
        "Verify inventory link",
    )
    raw = (inventory / (uid + ".json")).read_bytes()
    reads["inventory files"] += 1
    reads["inventory bytes"] += len(raw)
    check(hashlib.sha256(raw).hexdigest() == uid, "Changed inventory")
    data = json.loads(raw)
    ledger = Ledger(data, entry["cik"], doc["end"])
    check(data["accession"] == doc["accession"] and ledger.start == doc["start"], "Changed period")
    with exact_amounts():
        ledger.attribute_parent()
    parent = ledger.fields.get("net")
    check(parent is not None, "Confirm both parent and outside equity movements")
    return dict(
        status="targeted",
        inventory=uid,
        refs=list(parent.ids),
        rule=parent.rule,
        value=amount(parent.value),
    )


def match_staged(doc, field, cell):
    """Use the prior, bound native amount as a veto, never fill a provider disagreement."""
    (fact,) = [r for r in doc["facts"] if r["tag"] == field]
    start, end, unit = spec(field, doc["start"], doc["end"])
    check(
        fact["value"] == cell["value"]
        and fact["scale"] == 0
        and fact["inputs"]
        and (fact["start"], fact["end"], fact["unit"]) == (start, end, unit)
        and fact["scope"] in ("issuer-wide", "consolidated")
        and not fact["dimensions"],
        "Staged control conflict",
    )
    cell["control"] = fact["context"]


def metrics(doc, normalized, fallback):
    cells = {}
    for field in FIELDS:
        window = spec(field, doc["start"], doc["end"])
        cell = match_cell(normalized, field, *window)
        if "value" in cell:
            cell["observations"] = [
                r
                for r in normalized
                if r["field"] == field
                and (r["start"], r["end"]) == window[:2]
                and r["scope"] == "entity"
            ]
        cells[field] = cell

    def eligible(fields):
        return all(cells[k]["status"] in {"direct", "missing"} for k in fields)

    values = {}
    gaps = {}
    checks = {}
    if eligible(BALANCE):
        try:
            for k in ("assets", "liabilities", "total_equity"):
                if k == "total_equity" and cells[k]["status"] == "missing":
                    check(not any(r["tag"] == k for r in doc["facts"]), "Dropped control")
                    continue
                match_staged(doc, k, cells[k])
            calc = calculate({k: cells[k] for k in BALANCE})
            checks.update(calc["residuals"])
            values.update(calc["metrics"])
        except (ValueError, KeyError):
            pass
    if "net_assets" not in values:
        gaps["net_assets"] = "Verify assets, liabilities and independent consolidated totals."
    if eligible(ACTIVITY):
        calc = calculate({k: cells[k] for k in ACTIVITY})
        checks.update(calc["residuals"])
        values.update(calc["metrics"])
    if "after_investing" not in values:
        gaps["after_investing"] = (
            "Tie both cash balances, all three activities and the reported exchange effect."
        )
    if eligible(ATTRIBUTION) and all("value" in cells[k] for k in ("gross", "outside")):
        try:
            if cells["net"]["status"] == "missing":
                cells["net"] = fallback()
            match_staged(doc, "net", cells["net"])
            calc = calculate({k: cells[k] for k in ATTRIBUTION})
            checks.update(calc["residuals"])
            if checks.get("income") == "0":
                values["parent_income"] = cells["net"]["value"]
        except (ValueError, KeyError, OSError, ArithmeticError):
            gaps["parent_income"] = "Verify the income attribution and original equity controls."
    if "parent_income" not in values:
        gaps.setdefault(
            "parent_income",
            "Require consolidated profit, signed outside income and a matching parent role.",
        )
    return dict(metrics=values, residuals=checks, gaps=gaps, cells=cells)


def run(feed, manifest, statements, inventory, development):
    expected, _ = roster(*development)
    check(
        feed.get("metrics_allowed") is True
        and feed["synthetic"] is False
        and feed["schema"] == "annual-feed-1",
        "Research permission and actual evidence required",
    )
    entries = index(pinned(manifest))
    docs = index([dict(symbol=d["symbol"], cutoff=d["valid_from"], doc=d) for d in feed["filings"]])
    check(
        {k: v["cik"] for k, v in entries.items()} == expected and entries.keys() == docs.keys(),
        "Require segregated development inputs",
    )
    seal = verified_export(statements, manifest, entries)
    check(seal["version"] == READER, "Require a locally standardized export")
    reads = Counter()
    rows = []
    for k, e in sorted(entries.items()):
        doc = docs[k]["doc"]
        info = dict(symbol=k[0], cutoff=k[1], source=key(e))
        try:
            validate_chain(e)
            (report,) = e["chain"]
            reads["export lookups"] += 1
            normalized = provider(statements.parent, e, seal, strict=FIELDS)
            audit = doc["normalization"]
            proof = audit["proof"]
            (binding,) = proof["reports"]
            check(
                e["cik"] == doc["issuer"]
                and k[1] == doc["valid_until"]
                and release(doc) <= k[1]
                and doc["accession"] == report["acc"] == binding["accession"]
                and doc["form"] == report["form"]
                and doc["end"] == report["end"] == binding["end"]
                and doc["accepted"] == report["accepted"]
                and doc["filed"] == report["filed"]
                and audit["scope_id"] == scope_id(doc)
                and proof["source"] == key(e)
                and proof["reader"] == INVENTORY,
                "Verify dated staged scope",
            )
            result = metrics(doc, normalized, lambda: exception(e, doc, inventory, reads))
            info.update(
                result,
                accession=doc["accession"],
                start=doc["start"],
                end=doc["end"],
                available=report["available"],
                binding=audit["scope_id"],
                export=seal["items"][key(e)],
            )
        except (
            ValueError,
            TypeError,
            KeyError,
            OSError,
            ArithmeticError,
            AttributeError,
            IndexError,
        ):
            info.update(
                metrics={},
                gaps=dict(
                    source="Verify export, permissions, original vintage, scope, sign and file integrity."
                ),
            )
        rows.append(info)
    return dict(
        version="statement-first-1",
        code=revision(),
        population=manifest.stem,
        export=statements.stem,
        rows=rows,
        reads=dict(reads),
        results=dict(Counter(k for r in rows for k in r["metrics"])),
    )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("inputs", "manifest", "statements", "inventory"):
        p.add_argument(name, type=Path)
    p.add_argument(
        "--development", nargs=4, required=True, metavar=("PANEL", "RESERVED", "FIRST", "SECOND")
    )
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--replay")
    a = p.parse_args()
    feed = parse((a.inputs / "feed.json").read_text(encoding="utf8"))
    report = run(feed, a.manifest, a.statements, a.inventory, a.development)
    uid = digest(report)
    if a.replay:
        check(
            a.replay == uid and load(a.out, "statements", uid) == report,
            "Recheck permissions and frozen inputs",
        )
    else:
        store(a.out, "statements", report)
    content = (
        '<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">'
        f"<title>Annual statement checks</title><style>{STYLE}</style><main><h1>Annual statement checks</h1>"
        "<p>USD · Consolidated net assets, cash from operations plus investing, and attributed parent income. No common claim or valuation follows.</p>"
        + table(
            [
                "Company",
                "Cutoff",
                "Year end",
                "Net assets",
                "After investing",
                "Parent income",
                "Evidence needed",
            ],
            [
                [
                    r["symbol"],
                    r["cutoff"],
                    r.get("end", "—"),
                    *(
                        r["metrics"].get(k, "—")
                        for k in ("net_assets", "after_investing", "parent_income")
                    ),
                    " ".join(r["gaps"].values()),
                ]
                for r in report["rows"]
            ],
        )
        + "</main></html>"
    ).encode()
    path = a.out / "statements" / (uid + ".html")
    if not path.exists():
        with path.open("xb") as out:
            out.write(content)
    check(path.read_bytes() == content, "Changed HTML")
    print(uid, report["results"], report["reads"])


if __name__ == "__main__":
    main()
