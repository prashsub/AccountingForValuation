"""Operating reconciliation diagnostics. No unrestricted-cash or lease election."""

import re
from decimal import Decimal as D

from .annual_checks import check_financing, controls, record
from .annual_notes import X, measure, primary_xml, text
from .case import require
from .ownership import describe

INCOME = (
    "InvestmentIncomeNet",
    "InterestExpenseNonoperating",
    "GainLossOnInvestments",
    "GainLossOnDerivativeInstrumentsNetPretax",
    "ForeignCurrencyTransactionGainLossBeforeTax",
    "OtherNonoperatingIncomeExpense",
)


def included(total, current, long_term, short_line, long_line):
    require(
        None not in (total, current, long_term, short_line, long_line)
        and 0 <= current <= short_line
        and 0 <= long_term <= long_line
        and current + long_term == total,
        "unreconciled restrictions",
    )
    return short_line - current, long_line - long_term


def compact(label):
    return re.sub("[^a-z]", "", label.lower())


def restriction(ledger, raw, short, long):
    total = ledger.read("RestrictedInvestments", stock=ledger.end)
    require(total and short and long and len(total.ids) == 1, "verify total")
    tree = primary_xml(raw)

    def parent(locator, name):
        (node,) = tree.xpath("//*[@id=$locator]", locator=locator)
        return node.xpath("ancestor::*[local-name()=$name][1]", name=name)[0]

    source = ledger.refs[total.ids[0]]["row"]
    paragraph = parent(source["locator"], "p")
    note = text(paragraph)
    ns = source["concept"].split("}")[0] + "}"
    parts = []
    for kind, line in (("Current", short), ("Noncurrent", long)):
        tag = "RestrictedInvestments" + kind
        candidates = []
        for r in ledger.data["rows"]:
            ctx = ledger.data["contexts"][r["context"]]
            if r["concept"] == ns + tag and ctx["instant"] == ledger.end:
                candidates.append((r, ctx))
        ((r, ctx),) = candidates
        (axis,) = ctx["axes"]
        require(
            axis[:2] == [X + "segment", ns + "BalanceSheetLocationAxis"]
            and ctx["scope"] == "dimensional"
            and ctx["entity"] == ledger.cik
            and ctx["scheme"] == "http://www.sec.gov/CIK"
            and not ctx["start"]
            and not ctx["end"]
            and not r["reason"]
            and not r["nil"]
            and r["accession"] == source["accession"]
            and r["sha256"] == source["sha256"]
            and ledger.data["units"][r["unit"]] == measure(tag)
            and parent(r["locator"], "p") is paragraph,
            "restricted scope",
        )
        # A custom member alone has no authority. Check its label at both primary locations.
        label = compact(axis[2].split("}")[-1].removesuffix("Member"))
        require(
            label
            and "includedin" + label in compact(note)
            and compact(text(parent(ledger.refs[line.ids[0]]["row"]["locator"], "tr"))) == label,
            "location",
        )
        parts.append(
            dict(
                value=r["value"],
                ordinal=r["ordinal"],
                member=axis[2],
                locator=r["locator"],
                decimals=r["decimals"],
            )
        )
    remaining = included(total.value, *(D(x["value"]) for x in parts), short.value, long.value)
    return dict(
        total=describe(total),
        parts=parts,
        remainder=list(map(str, remaining)),
        supplier="supplier agreement" in note,
    )


def review(doc, ledger, raw, exports):
    evidence = controls(doc, ledger, raw, exports or {})
    short = ledger.read("ShortTermInvestments", stock=ledger.end)
    long = ledger.read("LongTermInvestments", stock=ledger.end)
    try:
        restricted = restriction(ledger, raw, short, long)
    except (KeyError, IndexError, TypeError, ValueError, ArithmeticError):
        restricted = None
    flows = {name: ledger.read(name) for name in (*INCOME, "NonoperatingIncomeExpense")}
    total = flows["NonoperatingIncomeExpense"]
    profit = ledger.fields.get("operating")
    pretax = ledger.fields.get("pretax")
    bridge = None
    if all(flows.values()) and profit and pretax:
        net = sum(
            flows[k].value * (-1 if k == "InterestExpenseNonoperating" else 1) for k in INCOME
        )
        bridge = dict(
            detail_gap=str(net - total.value),
            pretax_gap=str(profit.value + total.value - pretax.value),
        )
    dist = evidence["distribution"]
    if dist and dist["conditional_settlement"]:
        f = ledger.fields
        liability = D(dist["included_declaration"])
        dist = dict(
            dist,
            conditional_settlement=check_financing(
                f["assets"].value,
                f["liabilities"].value,
                f["cash"].value,
                f["debt"].value + f["current"].value,
                liability,
                liability,
            ),
            basis="Cash only, no investment offset. Conditional arithmetic, not a classification.",
        )
    return record(
        version="operating-review-1",
        cutoff=doc["valid_from"],
        source=evidence["source"],
        control=evidence["id"],
        short=describe(short),
        long=describe(long),
        restriction=restricted,
        income={k: describe(v) for k, v in flows.items()},
        bridge=bridge,
        distribution=dist,
        lease=evidence["lease"],
        value=None,
        reason="Withheld. Verify operating liquidity, ownership, supplier obligations, tax and income attribution, distribution rights and lease expense locations.",
    )


def lines(info):
    yield info["reason"]
    for field, title in (("short", "Short-term investments"), ("long", "Long-term investments")):
        if info[field]:
            yield f"{title} · USD {info[field]['value']} carrying amount."
    r = info["restriction"]
    if r:
        yield f"Restricted within these lines · USD {r['parts'][0]['value']} + {r['parts'][1]['value']} = {r['total']['value']}. Neither remainder is proven excess."
    else:
        yield "No verified two-line restriction split. Unrestricted amount unknown."
    if info["bridge"]:
        yield f"Other income component gap USD {info['bridge']['detail_gap']}. Pretax gap USD {info['bridge']['pretax_gap']}. No holding-specific tax inference."
    dist = info["distribution"]
    if dist and dist["conditional_settlement"]:
        yield "Equal cash and liability settlement conserves net value in the cash-only test. Actual payable and entitlement unverified."
        if dist["cash_less_declared"] is not None:
            yield f"Following quarterly aggregate cash less last declaration USD {dist['cash_less_declared']}."
    if info["lease"] and info["lease"]["conditional_all_expensed_profit"]:
        yield (
            "Lease expense location unverified. Operating profit endpoints in USD assuming full expensing · "
            + ", ".join(info["lease"]["conditional_all_expensed_profit"].values())
        )
