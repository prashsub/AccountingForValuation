"""Read-only checks on physical share counts within a single filing vintage."""

import re
from collections import defaultdict

from .annual_notes import SHARES, X
from .component_bridge import precise
from .statement_views import gaap, same_units

STOCK_POINTS = {
    "CommonStockSharesIssued": "issued",
    "CommonStockSharesOutstanding": "outstanding",
    "TreasuryStockCommonShares": "treasury",
}


def share_class(axes):
    if len(axes) != 1:
        return None
    _, axis, member = axes[0]
    name = gaap(member)
    if gaap(axis) == "StatementClassOfStockAxis" and re.fullmatch(
        r"CommonClass[A-Z]Member", name or ""
    ):
        return name
    return None


def opaque_class(axes):
    """Keep the qualified name. Matching text cannot establish GAAP meaning."""
    if len(axes) != 1:
        return None
    _, axis, member = axes[0]
    if (
        gaap(axis) == "StatementClassOfStockAxis"
        and not gaap(member)
        and re.fullmatch(r"\{[^}]+\}CommonClass[A-Z]Member", member)
    ):
        return member
    return None


def difference(a, b):
    return None if a is None or b is None else a - b


def identity(values):
    net = difference(values.get("issued"), values.get("treasury"))
    return difference(net, values.get("outstanding"))


def stock_comparison(classes, total):
    """Compare the selected class rows to independently reported totals only."""
    sums = {}
    for field in STOCK_POINTS.values():
        points = [values.get(field) for values in classes.values()]
        sums[field] = sum(points) if points and None not in points else None
    return dict(
        sums=sums,
        differences={k: difference(v, total.get(k)) for k, v in sums.items()},
        issued_less_treasury_less_outstanding=identity(sums),
        class_counts_less_reported_treasury=identity(dict(sums, treasury=total.get("treasury"))),
        reported_total_residual=identity(total),
        by_class={name: identity(values) for name, values in classes.items()},
    )


def collapse(rows, inventory):
    errors = []
    for r in rows:
        if r["reason"] or not same_units(inventory["units"].get(r["unit"]), [[X + "unit", SHARES]]):
            errors.append(r["key"])
    value = None
    if not errors:
        try:
            value = precise(rows)
            if value < 0:
                value = None
                errors = [r["key"] for r in rows]
        except ValueError:
            errors = [r["key"] for r in rows]
    return dict(
        value=value,
        rejected=errors,
        originals=[
            {
                field: r.get(field)
                for field in (
                    "key",
                    "ordinal",
                    "concept",
                    "context",
                    "unit",
                    "value",
                    "decimals",
                    "reason",
                )
            }
            for r in rows
        ],
    )


def physical_units(inventory, opening, closing):
    """Do not mix a statement equity member, a class or an undimensioned total."""
    rows = defaultdict(list)
    names = set()
    unclassified = []
    extensions = set()
    incomplete = set()
    for r in inventory["rows"]:
        tag = gaap(r["concept"])
        if tag not in STOCK_POINTS:
            continue
        c = inventory["contexts"][r["context"]]
        when = c.get("instant")
        if when not in (opening, closing):
            continue
        axes = c.get("axes") or []
        if c["scope"] == "undimensioned" and not axes:
            member = "total"
        elif c["scope"] == "dimensional" and (name := share_class(axes)):
            names.add(name)
            member = name
        elif c["scope"] == "dimensional" and (name := opaque_class(axes)):
            extensions.add(name)
            names.add(name)
            member = name
        elif (
            c["scope"] == "dimensional"
            and len(axes) == 1
            and gaap(axes[0][1]) == "StatementEquityComponentsAxis"
            and gaap(axes[0][2]) == "CommonStockMember"
        ):
            member = "common_column"
        else:
            if any(gaap(a[1]) == "StatementClassOfStockAxis" for a in axes):
                incomplete.add(when)
            unclassified.append(
                dict(instant=when, key=r["key"], context=r["context"], ordinal=r["ordinal"])
            )
            continue
        rows[when, member, STOCK_POINTS[tag]].append(r)
    members = ["total", "common_column", *sorted(names)]

    def snapshot(day):
        evidence = {
            m: {
                k: collapse(rows[day, m, k], inventory)
                for k in STOCK_POINTS.values()
                if (day, m, k) in rows
            }
            for m in members
        }
        values = {m: {k: v["value"] for k, v in fields.items()} for m, fields in evidence.items()}
        totals = values["total"]
        column = values["common_column"].get("outstanding")
        selected = {m: values[m] for m in sorted(names)}
        comparison = stock_comparison(
            selected if not extensions and day not in incomplete else {}, totals
        )
        return dict(
            day=day,
            evidence=evidence,
            values=values,
            comparison=comparison,
            provisional_with_extensions=stock_comparison(selected, totals)
            if extensions and day not in incomplete
            else None,
            unclassified_axis=day in incomplete,
            column_less_aggregate={
                k: difference(column, totals.get(k)) for k in ("issued", "outstanding")
            },
            column_less_class_sum={
                k: difference(column, comparison["sums"][k]) for k in ("issued", "outstanding")
            },
        )

    before = snapshot(opening)
    after = snapshot(closing)
    changes = {
        m: {
            k: difference(after["values"][m].get(k), before["values"][m].get(k))
            for k in STOCK_POINTS.values()
        }
        for m in members
    }
    return dict(
        opening=before,
        closing=after,
        change=changes,
        unclassified=unclassified,
        review_extensions=sorted(extensions),
        scope="Same-filing reported differences only. Confirm class continuity, conversions, common rights, splits and scope against notes. A change is not a gross flow. Missing classes, quantities and settlements are not zero.",
    )
