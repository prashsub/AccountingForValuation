"""Offline field availability check for R18 pinned ordinary ticker runs.

Use the same installed environment and working directory as afv_financials.
Only row positions, stage labels and field coverage leave the reader.
No changed evidence, inferred financial amounts or new valuation approvals.
"""

import argparse
import json
import time
from collections import Counter
from pathlib import Path

from valuation.financial_inventory import inventory
from valuation.financial_platform import CORE, SCHEMA
from valuation.financial_store import Archive, require

SLOTS = ("oldest", "previous", "annual", "prior", "current")
EXPECTED = {
    "income": ("sales", "operating", "pretax", "tax", "income", "basic", "diluted", "eps"),
    "balance": ("assets", "liabilities", "book", "cash", "shares"),
    "cash": ("cash_flow", "investing", "financing", "cash_capex"),
}


def field_state(line, view):
    if not line:
        return "absent"
    if line["gap"] == "competing contexts":
        return "conflicting"
    if not line["facts"] or any(fid not in view["facts"] for fid in line["facts"]):
        return "unlocated"
    if line["standardized"] is not None and not line["gap"]:
        return "available"
    return "reported_only" if line["reported"] is not None else "withheld"


def inspect_period(view, slot):
    period = view["periods"][slot]
    sections = period["statements"]
    lines = {x["measure"]: x for values in sections.values() for x in values}
    require(len(lines) == sum(map(len, sections.values())), "ambiguous field")
    gaps = {}
    for section, names in EXPECTED.items():
        for field in names:
            state = field_state(lines.get(field), view)
            if state != "available":
                gaps.setdefault(section, {})[field] = state

    # This detects a candidate for original-source review. Never assign causality
    # from a missing displayed line alone (e.g. a derived or conflicting input).
    check = None
    missing = [n for n in ("assets", "liabilities") if n not in lines]
    withheld = [
        n
        for k in ("income", "cash")
        for n, state in gaps.get(k, {}).items()
        if state == "reported_only"
    ]
    if (
        missing
        and withheld
        and any(lines.get(n, {}).get("reported") is not None for n in ("book", "total"))
        and any(g["reason"] == "judgment" and g["scope"] == slot for g in view["issues"])
    ):
        check = dict(check_balance_inputs=missing, inspect_separately=withheld)
    return gaps, check


def diagnose(report, label):
    require(CORE == EXPECTED and report["schema"] == "financial-review-1", "reader changed")
    stops, coverage, signals = Counter(), Counter(), Counter()
    cases = []
    excluded = 0
    for number, row in enumerate(report["rows"], 1):
        if row["request"]["excluded"]:
            require(not row["attempted"], "attempt excluded")
            excluded += 1
            continue
        stage = row["stop"]
        if stage is None:
            require(row["growth"] is True, "ordinary run required")
            stage = "reader_reported_growth"
        stops[stage] += 1
        item = dict(position=number, reader_stop=stage)
        cases.append(item)
        view = row.get("statements")
        if not view or stage in ("integrity", "rights"):
            item["unmeasured"] = True
            continue
        require(view["schema"] == SCHEMA == "financial-input-1", "unsupported view")
        absent = [slot for slot in SLOTS if slot not in view["periods"]]
        complete = set(EXPECTED) if not absent else set()
        item.update(missing_periods=absent, gaps={}, investigate={})
        per_date = set()
        for slot in SLOTS:
            if slot in absent:
                continue
            gaps, check = inspect_period(view, slot)
            complete.difference_update(gaps)
            if gaps:
                item["gaps"][slot] = gaps
            if check:
                item["investigate"][slot] = check
                per_date.update(check["check_balance_inputs"])
        signals.update(per_date)
        coverage.update(complete)
    return dict(
        schema="ticker-availability-1",
        scope="R18 displayed core fields across five slots. No accounting or valuation approval.",
        run_label=label,
        fields=EXPECTED,
        slots=SLOTS,
        requested=len(report["rows"]),
        excluded=excluded,
        denominator=len(cases),
        first_stop=dict(stops.most_common()),
        all_slots_available={k: coverage[k] for k in EXPECTED},
        dates_to_check_by_absent_balance_input=dict(signals.most_common()),
        rows=cases,
    )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config", type=Path, required=True)
    p.add_argument("--run", required=True)
    p.add_argument("--inventory", type=Path, required=True)
    p.add_argument("--pass-type", choices=["first", "assisted", "refresh"], required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument(
        "--verify-core",
        action="store_true",
        help="Re-extract original documents for private statement checks (filings extra)",
    )
    p.add_argument(
        "--matrix",
        action="store_true",
        help="Include all requested rows, source locators and independent checks in the private audit",
    )
    a = p.parse_args()
    if a.matrix and not a.verify_core:
        p.error("--matrix requires --verify-core")
    start = time.monotonic()
    try:
        config = json.loads(a.config.read_bytes())
        requests = json.loads(a.inventory.read_bytes())
        db = Archive(config["store"], config["rights"])
        report = inventory(db, a.run, requests)
        analysis = diagnose(report, a.pass_type)
        if a.verify_core:
            from valuation.statement_audit import verify

            analysis["core"] = verify(db, report)
            analysis["run"] = a.run
            if a.matrix:
                from valuation.recovery_matrix import matrix

                analysis["matrix"] = matrix(db, report, analysis["core"])
                analysis["audit_seconds"] = time.monotonic() - start
        raw = json.dumps(analysis, indent=2, sort_keys=True)
        with a.output.open("x", encoding="utf-8") as handle:
            handle.write(raw + "\n")
    except FileExistsError:
        p.error("Choose an unused private output path.")
    except (ImportError, OSError, KeyError, ArithmeticError, IndexError, ValueError, TypeError):
        p.error(
            "Check the pinned run, inventory, local rights, reader version and output location."
        )


if __name__ == "__main__":
    main()
