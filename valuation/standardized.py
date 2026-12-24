"""Optional offline standardized statement exporter for previously captured filings."""

import argparse
import tempfile
from collections import defaultdict
from decimal import Decimal as D
from importlib.metadata import version
from pathlib import Path

from .bundles import check
from .context_evidence import validate_chain
from .coverage import pinned
from .history import digest, encode
from .inline_inventory import key, member

READER = "edgartools-generic-6.7.0"
TYPES = {
    "IncomeStatement",
    "BalanceSheet",
    "CashFlowStatement",
    "StatementOfEquity",
    "ComprehensiveIncome",
}
FILES = {
    "instance": "_htm.xml",
    "schema": ".xsd",
    "presentation": "_pre.xml",
    "calculation": "_cal.xml",
    "definition": "_def.xml",
    "label": "_lab.xml",
}


def package(root, report):
    from edgar.xbrl.xbrl import XBRL

    with tempfile.TemporaryDirectory() as tmp:
        paths = {}
        for kind, suffix in FILES.items():
            names = [n for n in report["files"] if n.endswith(suffix)]
            if not names:
                continue
            (name,) = names
            check(name == Path(name).name and ":" not in name, "Unexpected member")
            path = Path(tmp) / name
            path.write_bytes(member(root, report["files"][name]))
            paths[kind + "_file"] = path
        check({"instance_file", "schema_file"} <= paths.keys(), "Require instance and schema")
        return XBRL.from_files(**paths)


def contexts(x, issuer):
    # Version-pinned private API. Retain fact identities, never infer that a
    # displayed line was entity-wide just because its label lacks a dimension.
    index = defaultdict(list)
    for f in x._facts.values():
        if not f.element_id.startswith("us-gaap:") or f.numeric_value is None:
            continue
        c = x.contexts[f.context_ref]
        if (
            c.entity.get("identifier") != issuer
            or c.entity.get("scheme") != "http://www.sec.gov/CIK"
        ):
            continue
        if c.dimensions or c.nil_dimensions or f.is_nil:
            continue
        p = c.period
        if p["type"] == "instant":
            period = "instant_" + p["instant"]
        elif p["type"] == "duration":
            period = "duration_" + p["startDate"] + "_" + p["endDate"]
        else:
            continue
        index[f.element_id.replace(":", "_", 1), period].append(f)
    return index


def read(entry, root):
    from edgar.xbrl.standardization import ConceptMapper, MappingStore, standardize_statement

    class Generic(MappingStore):
        def _load_all_company_mappings(self):
            return {}

    store = Generic(read_only=True)
    check(not store.company_mappings, "Require generic mappings")
    mapper = ConceptMapper(store)
    (report,) = entry["chain"]
    x = package(root, report)
    lookup = contexts(x, entry["cik"])
    out = []
    for meta in x.get_all_statements():
        kind = meta["type"]
        if kind not in TYPES:
            continue
        rows = x.get_statement(meta["role"])
        for item in rows:
            item["statement_type"] = kind
        standardized = standardize_statement(rows, mapper)
        for number, r in enumerate(standardized):
            line = dict(
                statement=kind,
                role=meta["role"],
                ordinal=number,
                native=r["concept"],
                standard=r.get("standard_concept"),
                label=r.get("label"),
                dimension=r.get("is_dimension", False),
                cells=[],
            )
            for period, v in r.get("values", {}).items():
                unit = r.get("units", {}).get(period)
                measure = x.units.get(unit, {}).get("definition", {})
                facts = lookup[r["concept"], period]
                linked = []
                if not line["dimension"] and facts and v is not None:
                    try:
                        if all(
                            f.unit_ref == unit
                            and D(f.value) == D(str(v))
                            and str(f.decimals) == str(r["decimals"][period])
                            for f in facts
                        ):
                            linked = [
                                dict(context=f.context_ref, id=f.fact_id, taxonomy=f.namespace)
                                for f in facts
                            ]
                    except (ArithmeticError, ValueError, KeyError, TypeError):
                        pass
                line["cells"].append(
                    dict(
                        period=period,
                        value=str(v),
                        unit=measure,
                        sign=r.get("preferred_signs", {}).get(period),
                        decimals=r.get("decimals", {}).get(period),
                        refs=linked,
                    )
                )
            out.append(line)
    check(out, "No recognized statements")
    return dict(
        version=READER,
        issuer=entry["cik"],
        cutoff=entry["cutoff"],
        available=report["available"],
        accession=report["acc"],
        end=report["end"],
        source=key(entry),
        local_only=True,
        lines=out,
    )


def export(manifest, folder, inputs):
    from .review import parse

    feed = parse((inputs / "feed.json").read_text(encoding="utf8"))
    check(
        feed.get("metrics_allowed") is True and feed["synthetic"] is False,
        "Require local research rights",
    )
    members = {d["normalization"]["proof"]["source"] for d in feed["filings"]}
    entries = pinned(manifest)
    check(
        members == {key(e) for e in entries} and len(entries) == len(members),
        "Different export population",
    )
    check(version("edgartools") == "6.7.0", "Use the tested optional reader")
    folder.mkdir(parents=True, exist_ok=True)
    inventory = {}
    for entry in entries:
        validate_chain(entry)
        (report,) = entry["chain"]
        check(
            report["form"] == "10-K" and report["available"] <= entry["cutoff"],
            "Original annual accession required",
        )
        target = folder / (key(entry) + ".json")
        payload = read(entry, manifest.parent)
        if not target.exists():
            with target.open("x", encoding="utf8") as dst:
                dst.write(encode(payload))
        check(
            target.read_bytes() == encode(payload).encode(), "Changed export, use a fresh directory"
        )
        inventory[key(entry)] = digest(payload)
        print(key(entry)[:12], len(payload["lines"]), digest(payload)[:12], flush=True)
    seal = dict(
        version=READER,
        local_only=True,
        metrics_allowed=True,
        population=manifest.stem,
        items=inventory,
    )
    dest = folder / (digest(seal) + ".manifest")
    if not dest.exists():
        with dest.open("x", encoding="utf8") as dst:
            dst.write(encode(seal))
    check(pinned(dest) == seal, "Manifest changed")
    print(dest.name)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("manifest", type=Path)
    p.add_argument("--out", required=True, type=Path)
    p.add_argument("--inputs", required=True, type=Path)
    args = p.parse_args()
    export(args.manifest, args.out, args.inputs)


if __name__ == "__main__":
    main()
