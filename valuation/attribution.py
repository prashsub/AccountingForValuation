"""Counterfactuals for one fixed common-share basis, using the existing scanner."""

from datetime import date
from math import fsum

from .decisions import FIELDS
from .screen import screen


def metrics(row):
    if "growth" not in row or "comparison" not in row:
        return None
    return (row["premium"], row["growth"])


def difference(end, start):
    return tuple(a - b for a, b in zip(end, start, strict=True))


def impact(label, reason, before, after, delta=None):
    return dict(
        input=label,
        reason=reason,
        before=before,
        after=after,
        premium_change=delta[0] if delta else None,
        growth_change=delta[1] if delta else None,
    )


def explain_change(old, new):
    """Both orders close to the same total. Interaction is already in sequential steps."""
    result = dict(before=old["status"], after=new["status"], steps=[])
    a, b = metrics(old), metrics(new)

    def unavailable(reason):
        result["steps"] = [impact("Eligibility", reason, old["status"], new["status"])]
        return result

    if a is None or b is None:
        return unavailable("No matched inference on both sides. See evidence warnings.")
    if any(old[k] != new[k] for k in ("source_fingerprint", "cutoff", "policy")):
        result["steps"] = [
            impact(
                "Basis changed",
                "Source, cutoff or policy changed. Reconcile separately.",
                old["reported"]["source_id"],
                new["reported"]["source_id"],
            ),
            impact("Unexplained", "No comparable bridge", None, None, difference(b, a)),
        ]
        return result
    factors = []
    if old["quote"] != new["quote"]:
        factors.append(
            (
                "quote",
                "Raw close · " + new["quote"]["provider"],
                old["quote"]["close"],
                new["quote"]["close"],
            )
        )
    for field in FIELDS:
        if old["inputs"][field] != new["inputs"][field]:
            d = new["active"].get(field)
            reason = d["id"] + " · " + d["rationale"] if d else "Reported scenario restored"
            factors.append((field, reason, old["inputs"][field], new["inputs"][field]))
    if not factors:
        result["steps"] = [
            impact("No economic change", "Same effective values", None, None, difference(b, a))
        ]
        return result

    def path(changes):
        item = dict(old["inputs"])
        quote = old["quote"]
        points = [a]
        for field, _, _, after in changes:
            if field == "quote":
                quote = new["quote"]
            else:
                item[field] = after
            row = screen(item, [quote], date.fromisoformat(old["cutoff"]), old["policy"])
            points.append(metrics(row))
        return points

    forward = path(factors)
    reverse = path(factors[::-1])
    standalone = [path([f])[-1] for f in factors]
    if None in forward + reverse + standalone:
        return unavailable("A counterfactual loses eligibility. No numerical allocation.")

    def steps(order, points):
        return [
            impact(*factor, difference(points[i + 1], points[i])) for i, factor in enumerate(order)
        ]

    result["steps"] = steps(factors, forward)
    result["reverse_steps"] = steps(factors[::-1], reverse)
    total = difference(b, a)
    main = [difference(x, a) for x in standalone]
    result["standalone"] = [impact(*f, m) for f, m in zip(factors, main, strict=True)]
    joint = tuple(total[i] - fsum(m[i] for m in main) for i in range(2))
    result["interaction"] = impact(
        "Interaction", "Included in ordered effects. Do not add again.", None, None, joint
    )
    result["total"] = impact(
        "Total", "Price less value and implied residual growth", None, None, total
    )
    # Keep machine precision. Reconcile the displayed totals separately at cents / 0.01 pp.
    residual = []
    rounding = []
    for i, k in enumerate(("premium_change", "growth_change")):
        effects = [step[k] for step in result["steps"]]
        residual.append(total[i] - fsum(effects))
        digits = 2 if i == 0 else 4
        rounding.append(
            round(round(total[i], digits) - fsum(round(v, digits) for v in effects), digits)
        )
    result["rounding"] = impact(
        "Display rounding", "Displayed total less displayed steps", None, None, rounding
    )
    result["residual"] = impact(
        "Unexplained", "Unrounded total less ordered effects", None, None, residual
    )
    return result
