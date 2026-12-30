"""Inspect reported presentations on the original inline filing, without electing facts."""

import hashlib
import re
from decimal import Decimal

from .annual_notes import primary_xml, text
from .financial_store import require
from .inline_inventory import IX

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
        sha256=sha,
        occurrences={name: [evidence[k] for k in keys] for name, keys in selected.items()},
    )
