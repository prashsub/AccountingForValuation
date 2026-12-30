"""Inspect reported presentations on the original inline filing, without electing facts."""

import hashlib
import re
from decimal import Decimal

from .annual_notes import USD, X, primary_xml, text
from .financial_store import require
from .inline_inventory import IX
from .operating_history import FLOW, PRETAX
from .statement_views import CASH, gaap, same_units

BROAD = "PaymentsToAcquireProductiveAssets"
INCLUSIVE = "RevenueFromContractWithCustomerIncludingAssessedTax"
HTML = "{http://www.w3.org/1999/xhtml}"


def equipment_label(label):
    return bool(re.fullmatch(r"purchases? of property(?:, plant,)? and equipment", label))


def displayed(cell, raw, value):
    """Use the visible parentheses once, independent of the taxonomy's debit convention."""
    compact = "".join(cell.split()).removeprefix("$")
    amount = "".join(raw.split())
    require(amount and compact in (amount, f"({amount})"), "unclear displayed sign")
    return -abs(value) if compact.startswith("(") else abs(value)


def ancestor(node, name):
    return next(node.iterancestors(HTML + name), None)


def location(node, row, tables):
    table = ancestor(node, "table")
    line = ancestor(node, "tr")
    cell = ancestor(node, "td")
    result = dict(
        key=row["key"], ordinal=row["ordinal"], locator=row["locator"],
        value=row["value"], decimals=row["decimals"], concept=row["concept"],
        context=row["context"], unit=row["unit"], table=tables.get(table),
        label=None, signed=None,
    )
    if table is None or line is None or cell is None:
        return result
    for parent in (node, *node.iterancestors()):
        style = "".join(parent.get("style", "").lower().split())
        if parent.tag == IX + "hidden" or "display:none" in style or "visibility:hidden" in style:
            return result
    cells = line.findall(HTML + "td")
    if not cells or cell not in cells or cell is cells[0]:
        return result
    result["label"] = text(cells[0])
    if row["reason"] or len(list(cell.iter(IX + "nonFraction"))) != 1:
        return result
    content = text(cell)
    following = cell.getnext()
    if following is not None and following.tag == HTML + "td" and text(following) == ")":
        content += ")"
    try:
        value = Decimal(row["value"])
        if value.is_finite() and value == int(value):
            result["signed"] = displayed(content, row["raw"], int(value))
    except (ArithmeticError, ValueError):
        pass
    return result


def trace(raw, inv, mapped, review):
    """Called only on the raw bytes and inventory revalidated by review_period."""
    rows = inv["rows"]
    sha = hashlib.sha256(raw).hexdigest()
    require(rows and all(r["sha256"] == sha for r in rows), "changed primary")
    root = primary_xml(raw)
    tables = {t: i for i, t in enumerate(root.iter(HTML + "table"))}
    nodes = list(root.iter(IX + "nonFraction"))
    require(len(nodes) == len(rows), "changed inline inventory")
    selected = {}
    for name, comparison in review["conflicts"].items():
        selected[name] = comparison["keys"]
    for name, caption in review["presentation"]["captions"].items():
        selected[name] = caption.get("keys", [])
    wanted = {key for keys in selected.values() for key in keys}
    evidence = {}
    for i, row in enumerate(rows):
        if row["key"] in wanted:
            node = nodes[i]
            require(
                row["ordinal"] == i and node.get("id") == row["locator"]
                and node.get("contextRef") == row["context"]
                and node.get("unitRef") == row["unit"],
                "changed inline location",
            )
            evidence[row["key"]] = location(node, row, tables)
    require(evidence.keys() == wanted, "missing inline location")
    return dict(
        schema="statement-face-review-1",
        sha256=sha,
        centers={
            name: center_check([evidence[k] for k in group["keys"]])
            for name, group in review["conflicts"].items()
            if group.get("relation") == "overlap"
        },
        proposals=proposals(inv, mapped, nodes, tables, evidence),
        occurrences={name: [evidence[k] for k in keys] for name, keys in selected.items()},
    )

def center_check(rows):
    """Describe the finest center, never resolve a conflict."""
    from .claim_roll import radius
    from .observations import exact_amounts

    with exact_amounts():
        step = radius(rows)
        best = {Decimal(r["value"]) for r in rows if radius([r]) == step}
        if len(best) != 1:
            return "competing centers"
        value = best.pop()
        margins = [
            radius([r]) - abs(Decimal(r["value"]) - value)
            for r in rows if radius([r]) > step
        ]
        if not margins:
            return "no coarser point"
        if min(margins) < 0:
            return "outside"
        return "interior" if min(margins) > 0 else "rounding boundary"


def investing_tie(row, amount, signed, subtotal, overlap):
    require(not overlap, "coexisting purchase amounts")
    require(row["label"] and equipment_label(row["label"]), "purchase caption")
    require(amount > 0 and row["signed"] == -amount, "purchase sign")
    require(signed and None not in signed and sum(signed) == subtotal, "investing subtotal")
    return amount


def face_rows(target, tags, inv, nodes, tables, evidence):
    """Require one table and one exact context for a complete set of statement anchors."""
    choices = []
    for point in target:
        cell = evidence[point["key"]]
        if cell["table"] is None or not cell["label"]:
            continue
        table = ancestor(nodes[cell["ordinal"]], "table")
        items = []
        for row, node in zip(inv["rows"], nodes, strict=True):
            if row["context"] == cell["context"] and ancestor(node, "table") is table:
                items.append((gaap(row["concept"]), row, node))
        if tags <= {tag for tag, _, _ in items}:
            choices.append(items)
    require(len(choices) == 1, "missing or competing statement tables")
    items = choices[0]
    labels = [tag for tag, _, _ in items]
    require(all(labels.count(tag) == 1 for tag in tags), "repeated statement anchors")
    start, end = min(labels.index(t) for t in tags), max(labels.index(t) for t in tags)
    lines = []
    for tag, row, node in items[start:end + 1]:
        require(
            not row["reason"] and same_units(inv["units"].get(row["unit"]), [[X + "unit", USD]]),
            "statement operand scope",
        )
        line = location(node, row, tables)
        require(line["signed"] is not None, "unverified statement sign")
        lines.append(dict(line, tag=tag))
    return lines


def cash_candidate(points, mapped, face):
    from .statement_election import exact

    start, end = FLOW["cash_flow"], CASH["investing"]
    require(FLOW["cash_capex"] not in points, "coexisting purchase amounts")
    lines = face(points[BROAD], {start, BROAD, end})
    require(lines[0]["tag"] == start and lines[-1]["tag"] == end, "investing order")
    require(len({x["concept"] for x in lines}) == len(lines), "repeated investing line")
    subtotal = exact(points.get(end), end)
    require(
        subtotal == mapped["reported"].get("investing") == lines[-1]["signed"],
        "investing control",
    )
    components = lines[1:-1]
    row = next(x for x in components if x["tag"] == BROAD)
    value = investing_tie(
        row, exact(points[BROAD], BROAD), [x["signed"] for x in components], subtotal,
        any(x["tag"] == FLOW["cash_capex"] for x in components),
    )
    return dict(
        status="candidate", amount=value, lines=lines, evidence=points[BROAD],
        pending="Review purchase inclusions and overlap with disclosures.",
    )


def cost_detail(rows, amount):
    if not rows:
        return
    require(
        len({x["concept"] for x in rows}) == len(rows)
        and all(
            x["tag"] is None and x["signed"] >= 0
            and re.fullmatch(r"costof[a-z]+revenue", x["concept"].split("}")[-1].lower())
            for x in rows
        )
        and sum(x["signed"] for x in rows) == amount,
        "unexplained cost components",
    )


def sales_candidate(points, mapped, face):
    from .statement_election import COST, exact, tied

    require(INCLUSIVE not in points, "tax-inclusive revenue needs a tax bridge")
    value = tied("gross", points, mapped["reported"])["sales"]
    cost = next(tag for tag in COST if tag in points)
    anchors = ["Revenues", cost, "GrossProfit", "OperatingExpenses", FLOW["operating"]]
    lines = face(points["Revenues"], set(anchors))
    require([r["tag"] for r in lines if r["tag"] in anchors] == anchors, "income order")
    index = next(i for i, x in enumerate(lines) if x["tag"] == cost)
    cost_detail(lines[1:index], lines[index]["signed"])
    require(
        lines[0]["label"] == "total revenue" and lines[0]["signed"] == value
        and lines[index]["signed"] == exact(points[cost], cost)
        and lines[index + 1]["tag"] == "GrossProfit"
        and lines[index + 1]["signed"] == exact(points["GrossProfit"], "gross profit")
        and lines[-2]["tag"] == "OperatingExpenses"
        and lines[index + 1]["signed"] - lines[-2]["signed"] == lines[-1]["signed"]
        and lines[-1]["signed"] == mapped["reported"].get("operating"),
        "income statement scope",
    )
    return dict(
        status="candidate", amount=value, lines=lines, evidence=points["Revenues"],
        pending="Confirm net-tax disclosure for this issuer and vintage.",
    )


def pretax_bridge(points, mapped, face):
    from .statement_election import exact

    equity = "IncomeLossFromEquityMethodInvestments"
    income = "ProfitLoss" if "ProfitLoss" in points else FLOW["income"]
    sequence = [PRETAX[0], FLOW["tax"], equity, income]
    lines = face(points[PRETAX[0]], set(sequence))
    require([x["tag"] for x in lines] == sequence, "pretax bridge order")
    before, tax, result, total = [exact(points.get(k), k) for k in sequence]
    reported = mapped["reported"]
    require(
        tax == reported.get("tax") and total == reported.get("profit", reported.get("income"))
        and before - tax + result == total,
        "equity method bridge",
    )
    return dict(
        status="withheld", reason="before equity method results", lines=lines,
        pending="Review attribution and the pretax definition separately.",
    )


def proposals(inv, mapped, nodes, tables, evidence):
    from .statement_election import COST, collect

    def face(target, tags):
        return face_rows(target, tags, inv, nodes, tables, evidence)

    checks = {
        "cash_capex": (
            BROAD, [BROAD, FLOW["cash_capex"], CASH["investing"]], cash_candidate,
        ),
        "sales": (
            "Revenues", ["Revenues", INCLUSIVE, FLOW["sales"], "GrossProfit", *COST],
            sales_candidate,
        ),
        "pretax": (
            PRETAX[0], [*PRETAX, FLOW["tax"], "IncomeLossFromEquityMethodInvestments",
                        "ProfitLoss", FLOW["income"]], pretax_bridge,
        ),
    }
    result = {}
    for field, (tag, tags, check) in checks.items():
        sources = [x for x in evidence.values() if gaap(x["concept"]) == tag]
        if field == "sales" and not sources:
            sources.extend(x for x in evidence.values() if gaap(x["concept"]) == INCLUSIVE)
        if not sources or (field != "cash_capex" and field in mapped["reported"]):
            continue
        try:
            require(field not in mapped["conflicts"], "competing originals")
            require(field not in mapped["reported"], "coexisting reported field")
            issuer = inv["contexts"][sources[0]["context"]]["entity"]
            points = collect(inv, issuer, mapped, tags, False)
            result[field] = check(points, mapped, face)
        except (ValueError, ArithmeticError) as exc:
            result[field] = dict(status="withheld", reason=str(exc))
    return result
