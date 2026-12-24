"""Interim observations are not audited basic EPS allocations."""

import re
from datetime import date, timedelta
from decimal import Decimal as D
from decimal import localcontext

from .annual_notes import primary_xml, text
from .case import require
from .edgar import duration, extract, filings, trailing
from .history import digest
from .judgments import Event, apply


def interim_bridge(doc, history, exports):
    issuer = doc["issuer"]
    raw, sub, ids = exports[issuer]
    start, end, cutoff = doc["start"], doc["end"], doc["valid_from"]
    begin = (date.fromisoformat(end) + timedelta(days=1)).isoformat()
    eligible = {
        k: v for k, v in filings(sub, issuer).items() if v["available"] <= cutoff and v["accepted"]
    }
    current = [
        m for m in eligible.values() if m["form"] in ("10-Q", "10-Q/A") and end < m["end"] <= cutoff
    ]
    require(
        len(current) == 1 and current[0]["form"] == "10-Q",
        "require one first quarter without amendments",
    )
    m = current[0]
    acc = m["acc"]
    statements = extract(raw, {acc: m}, issuer)[acc]

    def one(field, first, stop):
        values = [
            x
            for x in statements
            if x["field"] == field and x["start"] == first and x["end"] == stop
        ]
        require(len(values) == 1, "missing or ambiguous interim role")
        return values[0]

    now = one("net", begin, m["end"])
    length = (date.fromisoformat(m["end"]) - date.fromisoformat(begin)).days
    prior_end = (date.fromisoformat(start) + timedelta(days=length)).isoformat()
    then = one("net", start, prior_end)
    require(duration(begin, m["end"]) == "quarter" and prior_end < end, "duration")
    earlier = [
        x for x in eligible.values() if x["form"].startswith("10-Q") and x["end"] == prior_end
    ]
    require(earlier, "prior quarter missing")
    if earlier:
        require(len(earlier) == 1 and earlier[0]["form"] == "10-Q", "review prior amendment")
        (original,) = extract(raw, {earlier[0]["acc"]: earlier[0]}, issuer).values()
        require(
            [
                r["val"]
                for r in original
                if r["field"] == "net" and r["start"] == start and r["end"] == prior_end
            ]
            == [then["val"]],
            "prior comparative changed",
        )
    require(
        now["fp"] == then["fp"] == "Q1" and now["tag"] == then["tag"] == "NetIncomeLoss",
        "interim scope",
    )
    gross = int(history["gross"])
    annual = dict(field="net", unit="USD", start=start, end=end, val=gross)
    ttm = trailing(*(dict(x, cik=issuer, scope="parent") for x in (annual, now, then)))
    closing = one("shares", None, m["end"])
    weighted = one("basic", begin, m["end"])
    require(min(closing["val"], weighted["val"]) > 0, "share evidence")
    body = dict(
        version="interim-net-1",
        annual=doc["accession"],
        quarter=m,
        annual_net=gross,
        current=now,
        prior=then,
        net=ttm,
        ending=closing,
        weighted=weighted,
        sources=ids,
        common=None,
        adjusted_trailing=None,
        warning="Company Facts supports parent income only. Require interim EPS roles and both signed after-tax investment reconciliations.",
    )
    return dict(body, id=digest(body))


def millions(cells):
    first = next(x for x in cells[1:] if x != "$")
    require(re.fullmatch(r"\(?[0-9]{1,3}(?:,[0-9]{3})*", first), "amount")
    require(first.startswith("(") == (cells[cells.index(first) + 1 :][:1] == [")"]), "sign")
    return int(first.replace(",", "").replace("(", "-")) * 1000000


def issuer_adjustment(doc, raw, hist):
    """Current-column only. A later explanation never enters an older accession."""
    matches = []
    for table in primary_xml(raw).xpath('//*[local-name()="table"]'):
        if "adjusted net income (non-gaap)" not in text(table):
            continue
        rows = [[text(c) for c in tr if text(c)] for tr in table.xpath('.//*[local-name()="tr"]')]
        rows = [r for r in rows if r]
        if "in millions" not in rows[0][0] or rows[0][1] != doc["end"][:4]:
            continue
        for i in range(2, len(rows)):
            label = rows[i - 1][0]
            if not (
                rows[i][0] == "adjusted net income (non-gaap)"
                and rows[i - 2][0] == "net income"
                and "investments" in label
                and "net of tax" in label
            ):
                continue
            reported, delta, adjusted = map(millions, rows[i - 2 : i + 1])
            require(
                reported == int(hist["gross"]) and reported + delta == adjusted, "income bridge"
            )
            locator = digest([doc["accession"], rows[0], rows[i - 2 : i + 1]])
            matches.append(
                dict(
                    source=locator,
                    reported=reported,
                    adjustment=delta,
                    issuer_adjusted=adjusted,
                    tax="after-tax",
                    scope="annual only",
                )
            )
    return matches[0] if len(matches) == 1 else None


def challenge(doc, adjustment, shares):
    with localcontext() as context:
        context.prec *= 2
        result = _replay(doc, adjustment, shares)
    for field in ("per_ending_share", "restored"):
        result[field] = str(+D(result[field]))
    require(
        D(result["per_ending_share"])
        == (D(adjustment["reported"]) + D(adjustment["adjustment"])) / shares,
        "per share bridge",
    )
    require(D(result["restored"]) == D(adjustment["reported"]) / shares, "reversal")
    return result


def _replay(doc, adjustment, shares):
    """Stress a single after-tax item without altering the carrying investment."""
    before = D(adjustment["reported"]) / shares
    delta = D(adjustment["adjustment"])
    target = doc["normalization"]["scope_id"]
    cutoff = doc["valid_from"]
    events = []
    current = before
    for change in (delta, -delta):
        after = current + change / shares
        events.append(
            Event(
                digest([target, adjustment, events != []]),
                target,
                doc["security_id"],
                "common",
                adjustment["source"],
                "trailing persistence" if "period" in adjustment else "annual EPS sensitivity",
                adjustment.get("period", doc["end"]),
                cutoff,
                None,
                "persistence",
                events[0].id if events else None,
                "USD",
                change,
                current,
                after,
                "after-tax",
                None,
                "Challenge recurrence, then restore. Keep investment value and income treatment linked.",
                adjustment["source"],
                ("investment carrying value", "no second tax"),
                True,
            )
        )
        current = apply(events, opening=before, shares=shares, target=target, cutoff=cutoff)
    require(events[0].amount == -events[1].amount, "reversal")
    return dict(
        ids=[e.id for e in events],
        per_ending_share=str(events[0].after),
        restored=str(current),
        rationale=events[0].rationale,
    )


def quality(doc, hist, ref, raw, exports):
    info = dict(interim=None, issuer=None, analyst=None)
    if exports and doc["issuer"] in exports:
        try:
            info["interim"] = interim_bridge(doc, hist, exports)
        except (ValueError, KeyError, TypeError, ArithmeticError):
            info["gap"] = (
                "Verify comparable first quarter, amendment history, units and dated share counts."
            )
    if ref:
        adjustment = issuer_adjustment(doc, raw, hist)
        info["issuer"] = adjustment
        if adjustment:
            info["analyst"] = challenge(doc, adjustment, D(ref["closing"]))
    return info


def lines(info):
    q = info["interim"]
    if q:
        yield f"Trailing parent income through {q['quarter']['end']} · USD {q['annual_net']:,} + {q['current']['val']:,} − {q['prior']['val']:,} = {q['net']:,}."
        yield f"{q['quarter']['acc']} · available {q['quarter']['available']}. Ending shares {q['ending']['val']:,} vs basic weighted {q['weighted']['val']:,}."
        if not info.get("primary"):
            yield q["warning"]
    else:
        yield info.get("gap", "No verified interim bridge.")
    if info.get("primary_gap"):
        yield info["primary_gap"]
    if info.get("primary"):
        from .quarter_roles import lines as primary_lines

        yield from primary_lines(info["primary"])
    a = info["issuer"]
    if a:
        yield f"Annual only · issuer adjustment USD {a['adjustment']:,} after tax. Adjusted net income USD {a['issuer_adjusted']:,}."
        yield f"Analyst sensitivity on ending shares USD {D(info['analyst']['per_ending_share']):.4f}. Restored USD {D(info['analyst']['restored']):.4f}. No sustained level inferred."
        yield info["analyst"]["rationale"]
