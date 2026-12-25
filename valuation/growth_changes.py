"""Attribute the dated anchor and premium without substituting later evidence."""

from .bundles import check
from .decisions import day


def changes(before, after):
    check(
        day(before["cutoff"]) < day(after["cutoff"])
        and before["profile"]["security"] == after["profile"]["security"]
        and before["statement"]["identity"]["split"] == after["statement"]["identity"]["split"]
        and before["anchors"]["policy"]["version"] == after["anchors"]["policy"]["version"],
        "comparable freezes",
    )
    prior = before["interim"]["trailing"]["income"]
    return decompose(before, after, after["interim"]["trailing"]["income"] - prior)


def decompose(before, after, reported):
    a, b = before["forecast"], after["forecast"]
    # Additive bridge at the old denominator, then rebase and roll.

    def settlement(f):
        return f["replacement"] / f["sales"]

    diff = {
        "Reported trailing": reported,
        "Nonoperating reset": b["carry_change"] - a["carry_change"],
        "Tax reset": b["tax_change"] - a["tax_change"],
        "Replacement volume": settlement(a) * (b["sales"] - a["sales"]),
        "Replacement rate": b["sales"] * (settlement(b) - settlement(a)),
    }
    if "participating" in before or "participating" in after:
        diff["Common allocation"] = a["owner_deduction"] - b["owner_deduction"]
    rows = []
    for i, (u, v) in enumerate(
        zip(before["anchors"]["rows"], after["anchors"]["rows"], strict=True)
    ):
        rate = u["rate"]
        check(rate == v["rate"], "hurdle changed")
        parts = {k: x * u["factor"] / rate / a["shares"] for k, x in diff.items()}
        parts["Share count"] = (
            b["earnings"] * u["factor"] / rate * (1 / b["shares"] - 1 / a["shares"])
        )
        parts["Days"] = b["earnings"] * (v["factor"] - u["factor"]) / rate / b["shares"]
        if "detached" in u or "detached" in v:
            parts["Detached dividend"] = u.get("detached", 0) - v.get("detached", 0)
        delta = v["dated"] - u["dated"]
        remainder = delta - sum(parts.values())
        check(abs(remainder) < 0.01, "anchor attribution")
        row = dict(
            rate=rate,
            parts=parts,
            anchor=delta,
            remainder=remainder,
            book_change=b["opening"] / b["shares"] - a["opening"] / a["shares"],
        )
        if "market" in before and "market" in after:
            x, y = [c["market"]["rows"][i] for c in (before, after)]
            price = float(after["market"]["quote"]["close"]) - float(
                before["market"]["quote"]["close"]
            )
            row.update(
                price=price,
                gap=y["gap"] - x["gap"],
                gap_remainder=y["gap"] - x["gap"] - price + delta,
            )
            check(abs(row["gap_remainder"]) < 0.01, "premium attribution")
            if "growth" in x and "growth" in y:
                row.update(old_growth=x["growth"], growth_change=y["growth"] - x["growth"])
        rows.append(row)
    return dict(
        prior=before["cutoff"],
        freeze=before.get("freeze") or before["snapshot"],
        rows=rows,
        inputs=[
            dict(tax=f["tax"], carry=f["carry"], settlement=settlement(f), shares=f["shares"])
            for f in (a, b)
        ],
        prior_sources=[
            before["profile"]["quarter"],
            before["profile"].get("accession") or before["knowledge"]["company"]["scope"]["annual"],
        ],
        prior_quote=before.get("market", {}).get("quote"),
    )


def compare(cfg, r, out):
    from .earnings_power import build, store
    from .evaluate import ERRORS
    from .required_growth import match

    try:
        prior = cfg.get("compare_with", {}).get(r["cutoff"])
        if not prior:
            return
        check(day(prior) < day(r["cutoff"]), "chronology")
        before = build(cfg, r["symbol"], prior, r["requested"])
        check(before["status"] == "indicative", "missing prior")
        before["freeze"] = store(out, "forward", before)
        if "market" in r:
            match(cfg, before)
        r["changes"] = changes(before, r)
        if "price" not in r["changes"]["rows"][0]:
            r["warnings"].append("Matched closes unavailable for the change in premium.")
    except ERRORS:
        r["warnings"].append(
            "Attribution withheld. Check prior date, evidence, persistence and split basis."
        )
