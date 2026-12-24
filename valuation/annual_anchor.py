"""Opt-in annual ownership checks. Never promote an arithmetic tie to class rights."""

import hashlib
import re
from collections import defaultdict
from decimal import Decimal as D

from .annual_adapter import CAPITAL, RETAINED, SHARES, TREASURY, USD, X
from .annual_feed import release
from .annual_notes import primary_xml, text
from .bundles import check
from .common_book import link_for
from .history import digest
from .observations import amount, exact_amounts

OCI = "AccumulatedOtherComprehensiveIncomeMember"
OUTSIDE = "NoncontrollingInterestMember"
PARENT = "ParentMember"
COMPONENTS = (CAPITAL, RETAINED, TREASURY, OCI)
BALANCE = "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"
ERRORS = (ValueError, KeyError, IndexError, TypeError, ArithmeticError, AttributeError)


def precision_equal(exact, reported, decimals):
    """Test at disclosed scale. Never resolve an ambiguous half-way case."""
    if decimals == "INF":
        return exact == reported
    places = int(decimals)
    check(-12 <= places <= 12, "Check filed precision.")
    quantum = D(1).scaleb(-places)
    return reported % quantum == 0 and abs(exact - reported) * 2 < quantum


def roles(tree, issuer):
    links = defaultdict(set)
    for tr in tree.xpath('//*[local-name()="tr"]'):
        label = text(tr)
        for kind, pattern in (
            ("charter", r"(certificate|articles) of incorporation"),
            ("description", r"description of .*securities"),
        ):
            if not re.search(pattern, label):
                continue
            for node in tr.iter():
                url = node.get("href", "")
                if url.startswith("https://www.sec.gov/Archives/edgar/data/"):
                    try:
                        links[kind].add(link_for(url, issuer, url))
                    except ValueError:
                        continue
    return {k: sorted(v) for k, v in links.items()}


def equity_table(tree, ledger, sha):
    by_id = defaultdict(list)
    for r in ledger.data["rows"]:
        if r["locator"]:
            by_id[r["locator"]].append(r)
    for table in tree.xpath('//*[local-name()="table"]'):
        if table.xpath('.//*[local-name()="table"]'):
            continue
        entries = []
        for pos, tr in enumerate(table.xpath('.//*[local-name()="tr"]')):
            for node in tr.iter():
                ref = by_id.get(node.get("id"), [])
                if not ref:
                    continue
                (row,) = ref
                ctx = ledger.data["contexts"][row["context"]]
                if ctx["instant"] not in (ledger.open, ledger.end) and (
                    ctx["start"],
                    ctx["end"],
                ) != (ledger.start, ledger.end):
                    continue
                entries.append((pos, tr, node, row, ctx))
        ends = {
            c["instant"]
            for _, _, _, r, c in entries
            if len(c["axes"]) == 1
            and c["axes"][0][2].endswith("}" + CAPITAL)
            and r["concept"].endswith("}" + BALANCE)
        }
        if {ledger.open, ledger.end} <= ends:
            check(
                all(
                    r["sha256"] == sha
                    and r["accession"] == ledger.data["accession"]
                    and c["entity"] == ledger.cik
                    and c["scheme"] == "http://www.sec.gov/CIK"
                    for _, _, _, r, c in entries
                ),
                "Verify primary source.",
            )
            yield entries


def column(ctx):
    if not ctx["axes"]:
        return ""
    ((box, axis, member),) = ctx["axes"]
    check(box == X + "segment", "Verify segment axis.")
    check(
        re.fullmatch(r"\{https?://fasb.org/us-gaap/\d{4}\}StatementEquityComponentsAxis", axis)
        and member.split("}")[0] == axis.split("}")[0],
        "Verify equity axis.",
    )
    return member.split("}")[1]


def signed(node, row):
    # A debit tag can be positive in XBRL and displayed as a negative movement.
    check(
        not row["nil"] and not row["reason"] and row["decimals"] is not None,
        "Check movement precision.",
    )
    cell = (
        text(node.xpath('ancestor::*[local-name()="td"]')[-1])
        .replace(" ", "")
        .replace("$", "")
        .replace(",", "")
    )
    v = D(row["value"])
    if row["format"] == "ixt:fixed-zero":
        check(v == 0, "Verify explicit zero.")
        return v
    check(re.fullmatch(r"\(\d+(?:\.\d+)?\)|-?\d+(?:\.\d+)?", cell), "Verify displayed amount.")
    number = D(cell.strip("()")).scaleb(int(row["scale"]))
    check(abs(number) == abs(v), "Check presentation scale.")
    return -number if cell.startswith("(") else number


def parent_roll(ledger, entries, common):
    endpoints = defaultdict(dict)
    movements = defaultdict(dict)
    trace = []
    for pos, tr, node, row, ctx in entries:
        if not ctx["axes"] or ledger.data["units"].get(row["unit"]) != [[X + "unit", USD]]:
            continue
        axis = column(ctx)
        check(axis in (*COMPONENTS, OUTSIDE, PARENT), "Unexpected equity component.")
        if ctx["instant"]:
            if not row["concept"].endswith("}" + BALANCE):
                continue
            target = endpoints[ctx["instant"]]
        else:
            target = movements[pos]
        check(axis not in target, "Repeated column.")
        val = signed(node, row)
        target[axis] = val
        trace.append(
            dict(
                position=pos,
                axis=axis,
                ordinal=row["ordinal"],
                signed=amount(val),
                concept=row["concept"],
                label=digest(text(tr)),
            )
        )
    parents = []
    for date in (ledger.open, ledger.end):
        cols = endpoints[date]
        parent = sum(cols[c] for c in COMPONENTS)
        check(
            parent + cols[OUTSIDE] == ledger.read(BALANCE, stock=date).value, "Consolidated equity."
        )
        if PARENT in cols:
            check(
                parent == cols[PARENT]
                and parent == ledger.read("StockholdersEquity", stock=date).value,
                "Parent subtotal.",
            )
        parents.append(parent)
    for c in (*COMPONENTS, OUTSIDE):
        flows = [r[c] for r in movements.values() if c in r]
        check(
            flows and endpoints[ledger.open][c] + sum(flows) == endpoints[ledger.end][c],
            "Column continuity.",
        )
    for r in movements.values():
        if PARENT in r:
            check(sum(r[k] for k in COMPONENTS if k in r) == r[PARENT], "Parent movement mismatch.")

    def retained(tag):
        (pos,) = [
            r["position"]
            for r in trace
            if r["axis"] == RETAINED and r["concept"].endswith("}" + tag)
        ]
        return movements[pos]

    earnings = retained("ProfitLoss")
    declared = retained("DividendsCommonStockCash")
    check(
        earnings[RETAINED] == D(common) and declared[RETAINED] < 0,
        "Tie annual earnings and declarations.",
    )
    consolidated = ledger.read("DividendsCommonStockCash")
    check(
        sum(v for k, v in declared.items() if k != PARENT) == -consolidated.value,
        "Separate distributions to outside interests.",
    )
    check(
        sum(r[OCI] for r in movements.values() if OCI in r) == ledger.fields["oci"].value,
        "OCI tie.",
    )
    return dict(
        opening=amount(parents[0]),
        closing=amount(parents[1]),
        subtotal=PARENT in endpoints[ledger.end],
        declared=amount(-declared[RETAINED]),
        group_declared=amount(consolidated.value),
        trace=trace,
    )


def exact_and_rounded(ledger, entries, refs):
    """Test exact face counts against every reported precision without changing the inventory."""
    candidates = ledger.buckets["TreasuryStockSharesAcquired", "", (ledger.start, ledger.end)]

    def observation(r):
        ctx = ledger.data["contexts"][r["context"]]
        check(
            ctx["entity"] == ledger.cik
            and ctx["scheme"] == "http://www.sec.gov/CIK"
            and not ctx["axes"]
            and not r["nil"]
            and r["reason"] in (None, "conflict")
            and ledger.data["units"][r["unit"]] == [[X + "unit", SHARES]]
            and r["format"] == "ixt:num-dot-decimal"
            and r["sign"] is None
            and re.fullmatch(r"(?:\d+|\d{1,3}(?:,\d{3})+)(?:\.\d+)?", r["raw"])
            and 0 <= int(r["scale"]) <= 12,
            "Confirm unadjusted count.",
        )
        refs.append(r["ordinal"])
        return D(r["raw"].replace(",", "")).scaleb(int(r["scale"]))

    (purchase,) = [
        r
        for _, tr, _, r, c in entries
        if r in candidates and r["decimals"] == "INF" and "shares repurchased" in text(tr)
    ]
    (delivered,) = [
        r
        for _, tr, _, r, c in entries
        if not c["axes"]
        and c["start"] == ledger.start
        and c["end"] == ledger.end
        and re.search(r"common shares issued from treasury", text(tr))
        and ledger.data["units"].get(r["unit"]) == [[X + "unit", SHARES]]
    ]
    count = observation(purchase)
    check(
        delivered["decimals"] == "INF"
        and delivered["reason"] is None
        and all(
            precision_equal(count, observation(r), r["decimals"])
            for r in candidates
            if r is not purchase
        ),
        "Conflicting treasury count.",
    )
    return count, observation(delivered)


def share_roll(ledger, entries):
    balances = []
    refs = []

    def get(tag, day, axis=""):
        cell = ledger.read(tag, axis, stock=day, shares=True)
        check(cell and cell.value >= 0, "Verify share count.")
        refs.extend(cell.ids)
        return cell.value

    for day in (ledger.open, ledger.end):
        issued = get("CommonStockSharesIssued", day)
        held = get("TreasuryStockCommonShares", day)
        candidates = []
        for axis in ("", CAPITAL):
            for row in ledger.buckets.get(("CommonStockSharesOutstanding", axis, (None, day)), []):
                check(
                    not row["reason"]
                    and not row["nil"]
                    and ledger.data["units"][row["unit"]] == [[X + "unit", SHARES]]
                    and precision_equal(issued - held, D(row["value"]), row["decimals"]),
                    "Disputed outstanding count.",
                )
                candidates.append(row["ordinal"])
        check(candidates and issued > held, "Check outstanding statement.")
        refs += candidates
        balances.append((issued, held))
    check(balances[0][0] == balances[1][0], "Separate newly issued capital.")

    def volume(tag):
        a, b = [get(tag, None, member) for member in (CAPITAL, TREASURY)]
        check(a == b, "Verify gross treasury movement.")
        return a

    if any(
        ("TreasuryStockSharesAcquired", axis, (ledger.start, ledger.end)) in ledger.buckets
        for axis in (CAPITAL, TREASURY)
    ):
        basis = "dual column"
        before = len(refs)
        purchased = volume("TreasuryStockSharesAcquired")
        delivered = volume("StockIssuedDuringPeriodSharesTreasuryStockReissued")
        positions = {row["ordinal"] for _, _, _, row, _ in entries}
        check(set(refs[before:]) <= positions, "Verify both movements on statement.")
    else:
        basis = "exact face and rounded comparison"
        purchased, delivered = exact_and_rounded(ledger, entries, refs)
    check(balances[0][1] + purchased - delivered == balances[1][1], "Reconcile treasury movement.")
    return dict(
        basis=basis,
        opening=amount(balances[0][0] - balances[0][1]),
        closing=amount(balances[1][0] - balances[1][1]),
        issued=amount(delivered),
        purchased=amount(purchased),
        ordinals=refs,
    )


def inspect(row, doc, ledger, raw):
    result = dict(
        version="annual-evidence-1",
        date=doc["end"],
        available=release(doc),
        accession=doc["accession"],
        source=doc["normalization"]["scope_id"],
    )
    extra = row.get("additional_common") or {}
    history = row.get("history") or {}
    gaps = []
    if history.get("allocation") is not None:
        gaps.append("Separate participation and future distributions.")
    elif not extra.get("common"):
        gaps.append(
            "Keep the reviewed dated path separate."
            if history
            else "Verify the annual common numerator and denominators."
        )
    else:
        tree = primary_xml(raw)
        result["incorporated"] = roles(tree, doc["issuer"])
        try:
            (entries,) = equity_table(tree, ledger, hashlib.sha256(raw).hexdigest())
            for name, fn, why in (
                (
                    "parent",
                    lambda: parent_roll(ledger, entries, extra["common"]),
                    "Reconcile parent equity columns and distributions.",
                ),
                (
                    "shares",
                    lambda: share_roll(ledger, entries),
                    "Resolve gross treasury issues, purchases and split basis.",
                ),
            ):
                try:
                    with exact_amounts():
                        result[name] = fn()
                except ERRORS:
                    gaps.append(why)
        except ERRORS:
            gaps.append("Require one comparable equity statement.")
        if not (row.get("claim") or {}).get("review"):
            gaps.append(
                "Verify the incorporated class instruments, amendments and competing rights at both endpoints."
            )
        gaps.append(
            "Review split history, award settlement, withholding, purchase costs and the annual reinvestment thesis."
        )
    result["gaps"] = gaps
    return dict(result, id=digest(result))


def describe(r):
    notes = [f"Fiscal anchor {r['date']} · available {r['available']} · {r['accession']}."]
    if "parent" in r:
        p = r["parent"]
        notes.append(
            f"Parent component tie USD {p['opening']} to {p['closing']}. Parent cash declarations {p['declared']} of group {p['group_declared']}."
        )
    if "shares" in r:
        s = r["shares"]
        notes.append(
            f"Reported shares {s['opening']} + {s['issued']} - {s['purchased']} = {s['closing']}."
        )
    return " ".join(notes + ["Annual common value withheld."] + r["gaps"])
