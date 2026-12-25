"""Fiscal YTD matched to the same comparative period in the latest 10-Q."""

from datetime import date, timedelta

from .edgar import trailing


def trailing_common(latest, quarter):
    m = quarter["metadata"]
    start = (date.fromisoformat(latest["end"]) + timedelta(days=1)).isoformat()
    field = "income"
    fact = latest["provenance"].get(field)
    if not fact or fact["field"] not in ("net", "income"):
        raise ValueError("verify annual common attribution")
    # The annual income alias is set only after explicit common attribution.
    field = fact["field"]
    if (
        latest.get("cik", quarter["cik"]) != quarter["cik"]
        or latest.get("scope", quarter["scope"]) != quarter["scope"]
    ):
        raise ValueError("claim mismatch")

    def select(begin, end=None):
        rows = [
            x
            for x in quarter["facts"]
            if x["field"] == field and x["start"] == begin and (end is None or x["end"] == end)
        ]
        if len(rows) != 1:
            raise ValueError("verify comparable YTD common income periods")
        return rows[0]

    current = select(start, m["end"])
    prior = select(fact["start"])
    if (date.fromisoformat(current["end"]) - date.fromisoformat(start)).days > 105 and current[
        "duration"
    ] != "ytd":
        raise ValueError("quarter is not cumulative")
    scope = dict(cik=quarter["cik"], scope=quarter["scope"])
    result = trailing(*(dict(x, **scope) for x in (fact, current, prior)))
    return dict(
        income=result,
        annual=latest["acc"],
        interim=m["acc"],
        url=m["url"],
        current_ytd=current,
        prior_ytd=prior,
        end=m["end"],
    )


def seasonal(annual, current, prior, original):
    """Known opening quarter plus last year's remaining period. Flows only."""
    from .model import numbers

    numbers(annual, current, prior, original)
    rest = annual - prior
    if min(rest, current, prior) <= 0:
        raise ValueError("positive comparable periods required")
    return dict(
        annual=annual,
        current=current,
        prior=prior,
        q_growth=current / prior - 1,
        old_fiscal=original,
        old_remaining=original - current,
        old_required_growth=(original - current) / rest - 1,
        remaining=rest,
        fiscal=current + rest,
    )
