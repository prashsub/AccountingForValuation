"""Read-only, private controls. No diagnostic values enter the annual feed."""

import argparse
import hashlib
import json
import re
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

from .annual_adapter import RETAINED, Ledger, adapt
from .annual_notes import primary_xml, text
from .assessment import store
from .case import financing_bridge, lease_endpoints, require, selected_usd
from .coverage import pinned
from .edgar import available, duration, filings
from .history import digest
from .inline_inventory import key, member
from .observations import amount, exact_amounts

DECLARED = "DividendsCommonStockCash"
PAID = "PaymentsOfDividendsCommonStock"
LEASE = "FinanceLeaseInterestExpense"
CASH = "FinanceLeaseInterestPaymentOnLiability"


def record(**fields):
    return dict(fields, id=digest(fields))


def vintage(rows, issuer, end, cutoff):
    """Return an observation from the original or a later comparative, as available."""
    choices = {}
    for row in rows:
        body = {k: v for k, v in row.items() if k != "id"}
        require(digest(body) == row["id"], "changed vintage")
        if row["issuer"] != issuer or row["end"] != end:
            continue
        release = available(row["filed"], row["accepted"])
        if release <= cutoff:
            choices.setdefault((release, row["accepted"]), {})[row["id"]] = row
    if not choices:
        return None
    selected = choices[max(choices)]
    require(len(selected) == 1, "conflicting observations")
    return next(iter(selected.values()))


def following_cash(exports, issuer, end, cutoff):
    """Local Company Facts is an aggregate control only."""
    if issuer not in exports:
        return None
    facts, sub, ids = exports[issuer]
    start = (date.fromisoformat(end) + timedelta(days=1)).isoformat()
    matches = [
        m
        for m in filings(sub, issuer).values()
        if m["form"] in ("10-Q", "10-Q/A")
        and m["available"] <= cutoff
        and duration(start, m["end"]) == "quarter"
    ]
    if len(matches) != 1 or matches[0]["form"] != "10-Q":
        return None
    m = matches[0]
    try:
        point = selected_usd(facts, m, PAID, start, m["end"])
    except ValueError:
        return None
    return record(sources=ids, accession=m["acc"], available=m["available"], point=point)


def check_financing(assets, liabilities, cash, borrowings, obligation, deduction):
    """Conditional immediate settlement. Never assert an amount actually settled."""
    require(
        0 < obligation <= min(cash, liabilities) and deduction == obligation,
        "duplicate or unsupported deduction",
    )
    before = financing_bridge(assets, liabilities, cash, borrowings, obligation)
    after = financing_bridge(
        assets - obligation, liabilities - obligation, cash - obligation, borrowings, 0
    )
    require(
        before[0:2] == after[0:2]
        and before[3] == after[3]
        and before[2] - cash == after[2] - (cash - obligation)
        and min(*before, *after) >= 0,
        "settlement does not conserve capital",
    )
    return dict(
        operating_assets=amount(before[0]),
        operating_liabilities=amount(before[1]),
        capital=amount(before[3]),
        net_debt=amount(before[2] - cash),
        cash_change=amount(-obligation),
        debt_change=amount(after[2] - before[2]),
    )


def dates(line):
    months = "january february march april may june july august september october november december".split()
    return [
        date(int(y), months.index(m) + 1, int(d)).isoformat()
        for m, d, y in re.findall(r"\b(" + "|".join(months) + r") (\d{1,2}), (\d{4})", line)
    ]


def terms(doc, locator, end):
    rows = doc.xpath('//*[@id=$value]/ancestor::*[local-name()="tr"][1]', value=locator)
    if len(rows) != 1:
        return None
    line = text(rows[0])
    times = dates(line)
    parent = rows[0].xpath('ancestor::*[local-name()="table"][1]')
    if (
        len(times) != 3
        or not parent
        or "declaration date record date payment date" not in text(parent[0])
    ):
        return None
    declared, recorded, scheduled = times
    if not declared <= end < recorded <= scheduled:
        return None
    matches = [
        s
        for s in re.findall(
            r"the dividend declared on [^.]+ was included in other current liabilities as of [^.]+",
            text(doc),
        )
        if dates(s) == [declared, end]
    ]
    return dict(
        declared=declared,
        record_date=recorded,
        scheduled=scheduled,
        row=digest(line),
        inclusion=digest(matches[0]) if len(matches) == 1 else None,
    )


def declarations(doc, ledger, raw):
    """Compare the same period across independent accession-specific records."""
    xml = primary_xml(raw)
    periods = sorted(
        {
            (a, b)
            for name, dim, (a, b) in ledger.buckets
            if name == DECLARED and not dim and b <= doc["end"] and duration(a, b) == "annual"
        }
    )
    results = []
    for start, end in periods:
        # A separate ledger keeps comparative reads out of the current filing roll.
        prior = Ledger(ledger.data, ledger.cik, doc["end"])
        prior.start, prior.end = start, end
        note = prior.read(DECLARED)
        equity = prior.read(DECLARED, RETAINED)
        payment = prior.read(PAID)
        if not note or not equity:
            continue
        windows = sorted(
            {
                (a, b)
                for name, dim, (a, b) in prior.buckets
                if name == DECLARED
                and not dim
                and a
                and start <= a <= b <= end
                and duration(a, b) == "quarter"
            }
        )
        events = []
        for a, b in windows:
            prior.start, prior.end = a, b
            cell = prior.read(DECLARED)
            if cell and len(cell.ids) == 1:
                row = prior.refs[cell.ids[0]]["row"]
                info = terms(xml, row["locator"], b) if row["locator"] else None
                events.append(
                    dict(start=a, end=b, value=amount(cell.value), ordinal=cell.ids[0], terms=info)
                )
        sequence = (
            len(events) == 4
            and events[0]["start"] == start
            and events[-1]["end"] == end
            and all(
                date.fromisoformat(x["end"]) + timedelta(days=1) == date.fromisoformat(y["start"])
                for x, y in zip(events, events[1:])
            )
        )
        residual = (
            amount(sum(Decimal(e["value"]) for e in events) - note.value) if sequence else None
        )
        results.append(
            record(
                issuer=ledger.cik,
                accession=doc["accession"],
                filed=doc["filed"],
                accepted=doc["accepted"],
                start=start,
                end=end,
                events=events,
                event_residual=residual,
                refs={str(k): v for k, v in prior.refs.items()},
                declared=amount(note.value),
                equity=amount(equity.value),
                difference=amount(note.value - equity.value),
                annual_cash=amount(payment.value) if payment else None,
            )
        )
    return results


def validate_components(ledger, total, inside, outside):
    """Exclusion tests only. No location mapping approved for these disclosures."""
    require(inside and outside, "missing location evidence")
    ids = [idx for cell in (total, inside, outside) for idx in cell.ids]
    require(len(ids) == len(set(ids)), "overlapping evidence")
    for idx in ids:
        ref = ledger.refs[idx]
        ctx = ref["context"]
        require(
            (ctx["entity"], ctx["start"], ctx["end"]) == (ledger.cik, ledger.start, ledger.end),
            "mixed periods",
        )
        require(ref["row"]["concept"].endswith("}" + LEASE), "different expense or payment")
    require(
        min(inside.value, outside.value) >= 0 and inside.value + outside.value == total.value,
        "unexplained interest",
    )
    return "unsupported without verified expense location roles"


def interest(ledger):
    total = ledger.fields.get("lease")
    if total is None:
        return None
    try:
        reason = validate_components(
            ledger, total, ledger.fields.get("lease_inside"), ledger.fields.get("lease_outside")
        )
    except ValueError as exc:
        reason = str(exc)
    paid = ledger.read(CASH)
    expense = ledger.read("InterestExpenseNonoperating")
    profit = ledger.fields.get("operating")
    endpoints = None
    if profit and total.value > 0:
        endpoints = {k: amount(profit.value - x) for k, x in lease_endpoints(total.value)}
    return dict(
        total=amount(total.value),
        cash=amount(paid.value) if paid else None,
        nonoperating=amount(expense.value) if expense else None,
        location="unsupported" if total.value else "no expense",
        reason=reason if total.value else None,
        inside=None,
        outside=None,
        conditional_all_expensed_profit=endpoints,
        sources=[ledger.refs[i] for c in (total, paid, expense, profit) if c for i in c.ids],
    )


def controls(doc, ledger, raw, exports):
    rows = declarations(doc, ledger, raw)
    current = next((x for x in rows if x["end"] == doc["end"]), None)
    distribution = None
    if current and current["event_residual"] == "0":
        event = current["events"][-1]
        info = event["terms"]
        if info and info["inclusion"] and current["end"] == event["end"]:
            f = ledger.fields
            bridge = None
            liability = Decimal(event["value"])
            if all(
                k in f for k in ("assets", "liabilities", "cash", "investments", "debt", "current")
            ):
                bridge = check_financing(
                    f["assets"].value,
                    f["liabilities"].value,
                    f["cash"].value + f["investments"].value,
                    f["current"].value + f["debt"].value,
                    liability,
                    liability,
                )
            payment = following_cash(exports, doc["issuer"], doc["end"], doc["valid_from"])
            # Test a proposed equivalence, never populate payable fields from declarations.
            opening = (date.fromisoformat(current["start"]) - timedelta(days=1)).isoformat()
            prior = next(
                (x for x in rows if x["end"] == opening and x["event_residual"] == "0"), None
            )
            gaps = {}
            if prior and current["annual_cash"] is not None:
                previous = prior["events"][-1]
                if previous["terms"] and previous["end"] == opening:
                    for k in ("equity", "declared"):
                        gaps[k] = amount(
                            Decimal(previous["value"])
                            + Decimal(current[k])
                            - Decimal(current["annual_cash"])
                            - liability
                        )
            distribution = dict(
                declaration_proxy_residuals=gaps,
                cash_less_declared=amount(Decimal(payment["point"]["val"]) - liability)
                if payment
                else None,
                reference=current["id"],
                included_declaration=event["value"],
                quarter_cash=payment,
                opening_payable=None,
                closing_payable=None,
                settlement=None,
                entitlement=None,
                conditional_settlement=bridge,
            )
    return record(
        source=doc["normalization"]["proof"]["source"],
        cutoff=doc["valid_from"],
        declarations=rows,
        distribution=distribution,
        lease=interest(ledger),
    )


def inspect(folder, manifest, inventory, exports):
    feed = json.loads((folder / "feed.json").read_bytes())
    captures = {key(e): e for e in pinned(manifest)}
    results = []
    for doc in feed["filings"]:
        audit = doc["normalization"]
        proof = audit["proof"]
        entry = captures[proof["source"]]
        (filing,) = entry["chain"]
        raw = member(manifest.parent, filing["files"][filing["primary"]])
        uid = proof["reports"][0]["inventory"]
        require(re.fullmatch("[a-f0-9]{64}", uid), "inventory ID")
        blob = (inventory / (uid + ".json")).read_bytes()
        require(hashlib.sha256(blob).hexdigest() == uid, "changed inventory")
        data = json.loads(blob)
        require(
            adapt(entry, proof, data, audit["review"], primary=raw) == doc,
            "restage verified evidence",
        )
        with exact_amounts():
            ledger = Ledger(data, entry["cik"], filing["end"])
            ledger.reconcile()
            results.append(controls(doc, ledger, raw, exports))
    require(len({r["source"] for r in results}) == len(results), "duplicate review source")
    return sorted(results, key=lambda x: x["source"])


def load_exports(pairs, history=None):
    from .filing_history import Submissions

    exports = {}
    for pair in pairs:
        raw = [p.read_bytes() for p in pair]
        facts, sub = json.loads(raw[0]), Submissions(raw[1], history)
        issuer = str(int(facts["cik"])).zfill(10)
        require(int(sub["cik"]) == int(issuer) and issuer not in exports, "check quarterly issuer")
        exports[issuer] = facts, sub, [hashlib.sha256(b).hexdigest() for b in raw]
    return exports


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", type=Path)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("inventory", type=Path)
    parser.add_argument(
        "--quarterly",
        type=Path,
        nargs=2,
        action="append",
        default=[],
        metavar=("FACTS", "SUBMISSIONS"),
    )
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    checks = inspect(args.inputs, args.manifest, args.inventory, load_exports(args.quarterly))
    uid = store(args.out, "annual_checks", dict(version="obligations-1", checks=checks))
    print(len(checks), "private checks", uid)
    print("Conditional controls only. No verified settlement or lease allocation.")


if __name__ == "__main__":
    main()
