"""Report-time assumptions are explicit. Prices never enter the forecast."""

from dataclasses import asdict
from datetime import date

from .model import chapter3, compare, implied, numbers, project
from .returns import implied_return
from .sessions import last_session

DEFAULT = dict(rates=[0.08, 0.10, 0.12], shocks=[-0.1, 0.0, 0.10], cushion=0.20)


def projection_record(projection):
    # Match the cached JSON representation on the first run as well.
    data = asdict(projection)
    data["years"] = list(data["years"])
    return data


def scenarios(row, policy):
    b, a, d, e, f = (float(row[k]) for k in ("book", "e1", "d1", "e2", "d2"))
    rates, shocks = policy["rates"], policy["shocks"]
    numbers(b, a, d, e, f, *rates, *shocks, policy["cushion"])
    if b <= 0 or min(a, e) <= 0 or not 0 <= d <= a or not 0 <= f <= e:
        raise ValueError("check positive book, earnings and covered payouts")
    if (
        len(rates) != 3
        or not 0 < rates[0] < rates[1] < rates[2] < 1
        or len(shocks) != 3
        or not -1 < shocks[0] < shocks[1] == 0 < shocks[2]
        or not 0 <= policy["cushion"] < 1
    ):
        raise ValueError("check rate, shock and cushion grid")
    grid = []
    for r in rates:
        for s in shocks:
            flows = [(a * (1 + s), d * (1 + s)), (e * (1 + s), f * (1 + s))]
            flat = project(b, flows, r)
            end = project(b, flows, r, expire=True)
            grid.append(
                dict(
                    rate=r,
                    shock=s,
                    flat=flat.value,
                    expire=end.value,
                    earnings=[y.earnings for y in flat.years],
                )
            )
    p = project(b, [(a, d), (e, f)], rates[1])
    if abs(chapter3(b, a, d, e, rates[1]) - p.value) > 1e-8 * p.book:
        raise ValueError("two-year identity failed")
    vals = [case[key] for case in grid for key in ("flat", "expire")]
    if min(vals) <= 0:
        raise ValueError("nonpositive sensitivity – review distress")
    return dict(
        grid=grid,
        projection=projection_record(p),
        expiry_projection=projection_record(project(b, [(a, d), (e, f)], rates[1], expire=True)),
        low=min(vals),
        high=max(vals),
        review=min(vals) * (1 - policy["cushion"]),
    )


def quotes_for(rows, ticker, cutoff):
    eligible = [
        r for r in rows if r["security"] == ticker and date.fromisoformat(r["date"]) <= cutoff
    ]
    if not eligible:
        raise ValueError("missing price by cutoff – supply a dated close")
    latest = max(r["date"] for r in eligible)
    matches = [r for r in eligible if r["date"] == latest]
    if len(matches) != 1:
        raise ValueError("duplicate close – resolve provider conflict")
    q = matches[0]
    price = float(q["close"])
    numbers(price)
    if (
        price <= 0
        or q["basis"] != "raw"
        or q["currency"] != "USD"
        or not (q["provider"] or "").strip()
        or last_session(date.fromisoformat(latest)).isoformat() != latest
    ):
        raise ValueError("need a positive raw USD session close with provider")
    return dict(q, close=price)


def classify(price, low, high, review):
    if price <= review:
        return "Review cushion met"
    if price < low:
        return "Below range · cushion unmet"
    if price <= high:
        return "Inside range"
    return "Above range"


def screen(row, quotes, cutoff, policy, cached=None):
    out = dict(
        security=row["security"],
        inputs=row,
        status="Insufficient evidence",
        warnings=[],
        policy=policy,
        cutoff=cutoff.isoformat(),
    )
    try:
        out["quote"] = quotes_for(quotes, row["security"], cutoff)
    except (KeyError, TypeError, ValueError) as exc:
        out["warnings"].append(f"Price: {exc}")
    try:
        if row.get("industry") != "operating":
            raise ValueError("separate industry model required – review classification")
        if row.get("review") != "synthetic":
            raise ValueError("unverified forecast – reconcile issuer and share basis")
        anchor = date.fromisoformat(row["anchor"])
        if anchor > cutoff:
            out["inputs"] = {"security": row["security"]}
            raise ValueError("future anchor – choose an earlier statement")
        out.update(cached or scenarios(row, policy))
        if "quote" not in out:
            return out
        q = out["quote"]
        if q["date"] != anchor.isoformat() or cutoff != anchor:
            raise ValueError("stale or unmatched dates – supply matching forecast and close")
        price_result(out, policy)
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        out["warnings"].append(f"Review inputs: {exc}")
    return out


def price_result(out, policy):
    q = out["quote"]
    price, ref = q["close"], out["projection"]["value"]
    out["premium"] = price - ref
    p = out["projection"]
    model = project(p["book"], [(y["earnings"], y["payout"]) for y in p["years"]], p["rate"])
    if model.years[-1].residual < 0:
        raise ValueError("negative terminal residual – extend the forecast before inference")
    out["growth"] = implied(model, price)
    try:
        out["flat_return"] = implied_return(
            model.book, [(y.earnings, y.payout) for y in model.years], price, 0.0
        )
    except ValueError as exc:
        out["warnings"].append(f"Flat-tail return unavailable: {exc}")
    out["comparison"] = compare(price, ref, policy["cushion"])
    out["comparison"].pop("review")
    out["comparison"]["low_margin"] = 1 - price / out["low"]
    out["status"] = classify(price, out["low"], out["high"], out["review"])
    if out["low"] < price < out["high"]:
        out["warnings"].append("Changing the scenario can reverse the price comparison.")
