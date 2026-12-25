"""Count all attempted security dates, including unknowns and unrun stages."""

from collections import Counter

stages = (
    "identity",
    "discovery",
    "original",
    "extraction",
    "mapping",
    "reconciliation",
    "valuation",
    "price",
    "growth",
)
states = ("automatic", "assisted", "partial", "withheld", "failed", "skipped", "unattempted")


def count(rows):
    rows = list(rows)
    seen = set()
    for row in rows:
        key = row["security"], row["cutoff"]
        values = row["stages"]
        if (
            not key[0]
            or key in seen
            or set(values) != set(stages)
            or not set(values.values()) <= set(states)
        ):
            raise ValueError("duplicate attempt or incomplete stage record")
        seen.add(key)
    summary = {}
    for stage in stages:
        totals = Counter(r["stages"][stage] for r in rows)
        summary[stage] = dict(
            {k: totals[k] for k in states}, passed=totals["automatic"] + totals["assisted"]
        )
    return dict(
        attempts=len(rows),
        securities=len({k[0] for k in seen}),
        issuers=len({r["issuer"] for r in rows if r["issuer"]}),
        stages=summary,
    )
