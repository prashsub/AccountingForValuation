"""Parent stock and movement controls. No implicit allocation of parent capital."""

from .bundles import check
from .history import digest


def tie(parts, total):
    return len(parts) in (3, 6) and None not in parts and sum(parts) == total


def describe(cell, sign=1):
    if cell is not None:
        return dict(value=str(cell.value * sign), ordinals=list(cell.ids), rule=cell.rule)


def composition(ledger, date, total):
    from .earnings import COMPONENTS

    treasury = (
        "PreferredStockValue",
        "CommonStockValue",
        "AdditionalPaidInCapitalCommonStock",
        *COMPONENTS[1:],
        "TreasuryStockValue",
    )
    options = []
    for tags in (COMPONENTS, treasury):
        cells = [ledger.read(k, stock=date) for k in tags]
        if any(x is None for x in cells):
            continue
        signs = [-1 if k == "TreasuryStockValue" else 1 for k in tags]
        if not tie([c.value * s for c, s in zip(cells, signs)], total.value):
            return None
        options.append({k: describe(c, s) for k, c, s in zip(tags, cells, signs)})
    return options[0] if len(options) == 1 else None


def reconcile(doc, ledger, hist):
    a = doc["normalization"]
    review = a["review"]
    locators = {
        k: review.get(k)
        for k in ("common_rights", "cover", "statements", "last_split", "split_history", "through")
    }
    check(all(locators.values()), "class and split references required")
    f = ledger.fields
    books = ("opening", "net", "oci", "issues", "buybacks", "dividends", "direct", "book")
    shares = ("opening_shares", "issued_shares", "repurchased_shares", "shares")

    def roll(keys, negative):
        cells = [f.get(k) for k in keys]
        if any(c is None for c in cells):
            return None
        vals = [-c.value if k in negative else c.value for k, c in zip(keys, cells)]
        if sum(vals[:-1]) != vals[-1]:
            return None
        return {k: describe(c, -1 if k in negative else 1) for k, c in zip(keys, cells)}

    start = composition(ledger, ledger.open, f["opening"]) if "opening" in f else None
    end = composition(ledger, ledger.end, f["book"]) if "book" in f else None
    equity = roll(books, {"buybacks", "dividends"})
    counts = roll(shares, {"repurchased_shares"})
    unresolved = [
        "temporary or redeemable rights",
        "conversion terms",
        "noncontrolling attribution",
    ]
    for key in ("preferred", "minority"):
        if key not in f or f[key].value != 0:
            unresolved.append(key)
    unresolved.append(
        "participating allocation" if hist["allocation"] else "separate participation rights"
    )
    if not (start and end and equity and counts):
        unresolved.append("component or movement tie")
    summary = dict(
        version="parent-roll-1",
        scope=a["scope_id"],
        accession=doc["accession"],
        role=hist["role"],
        references=locators,
        opening=start,
        closing=end,
        equity=equity,
        shares=counts,
        common_book=None,
        preferred=describe(f.get("preferred")),
        minority=describe(f.get("minority")),
        unresolved=unresolved,
    )
    return dict(summary, id=digest(summary))


def lines(info, *, allocated=False):
    for name, title in (
        ("equity", "Reported parent equity · USD"),
        ("shares", "Outstanding shares"),
    ):
        roll = info[name]
        if roll:
            yield (
                title
                + " · "
                + ", ".join(
                    k.replace("_", " ") + " " + format(int(v["value"]), ",")
                    for k, v in roll.items()
                )
            )
    if info["opening"] and info["closing"]:
        yield "Both component totals agree. This checks parent balances only."
    if allocated:
        yield "See the separate reported allocation. The parent roll alone cannot establish economic ownership."
    else:
        yield "Common book withheld. Review " + ", ".join(info["unresolved"]) + "."
    yield "Class evidence · " + info["references"]["common_rights"]
