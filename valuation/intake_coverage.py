"""Count the earliest evidence gate once per requested date, retaining later diagnostics."""

from collections import Counter
from decimal import Decimal, InvalidOperation

from .financial_store import require

STAGES = (
    "identity",
    "discovery",
    "admission",
    "extraction",
    "normalization",
    "common_claim",
    "valuation",
    "price",
    "inversion",
)


def valid_growth(model, market):
    """Require every requested hurdle to solve on the same quote and reprice to a cent."""
    rows = market["rows"]
    anchors = model["anchors"]["rows"]
    try:
        return (
            bool(rows)
            and len(rows) == len(anchors)
            and all(
                x["rate"] == a["rate"]
                and Decimal(str(x["growth"])).is_finite()
                and abs(Decimal(str(x["repriced"])) - Decimal(str(market["quote"]["close"])))
                <= Decimal("0.01")
                for x, a in zip(rows, anchors, strict=True)
            )
        )
    except (KeyError, TypeError, InvalidOperation):
        return False


def stop(plan, row):
    gap = plan.get("gap", {})
    why = gap.get("reason")
    if why in ("alias", "unsupported"):
        return "identity", why
    selection = plan.get("selection", {})
    if not selection.get("cover") or selection["missing"]:
        return "discovery", why or "incomplete fiscal slots"
    docs = [d for d in plan.get("manifest", {}).get("documents", []) if d["requested"]]
    for d in [*([plan["cover"]] if "cover" in plan else []), *docs]:
        if d["state"] != "verified":
            return "admission", d.get("gap", {}).get("admission", d["state"])
    if "identity" not in plan:
        return "identity", why or "unconfirmed claim"
    if not docs:
        return "admission", why or "no originals"
    for code, stage in (
        ("rights", "admission"),
        ("integrity", "admission"),
        ("missing_original", "admission"),
        ("extraction", "extraction"),
        ("context", "normalization"),
    ):
        for problem in row["issues"]:
            if problem["reason"] == code:
                return stage, problem.get("admission", problem["scope"])
    if "statements" not in row:
        return "extraction", "financial record unavailable"
    if row["statements"]["status"] != "reconciled":
        return "common_claim", next(
            (x["scope"] for x in row["issues"] if x["reason"] == "judgment"), "review common equity"
        )
    if "model" not in row:
        return "valuation", "review claim and conditional forecast"
    if "market" not in row:
        return "price", "no permitted comparison"
    if not valid_growth(row["model"], row["market"]):
        return "inversion", "incomplete or unverified inverse"
    return None, None


def summarize(plans, rows):
    counts = Counter()
    items = []
    for p, row in zip(plans, rows, strict=True):
        require((p["input"], p["cutoff"]) == (row["symbol"], row["cutoff"]), "different attempts")
        stage, reason = stop(p, row)
        if stage:
            counts[stage] += 1
        items.append(
            dict(
                symbol=row["symbol"],
                cutoff=row["cutoff"],
                first_stop=stage,
                detail=reason,
                blocked=list(STAGES[STAGES.index(stage) + 1 :]) if stage else [],
            )
        )
    return dict(
        valid_growth=len(items) - sum(counts.values()),
        attempts=len(items),
        first_stops=dict(counts.most_common()),
        rows=items,
    )
