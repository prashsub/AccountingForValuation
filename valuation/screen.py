"""Report-time assumptions are explicit. Prices never enter the forecast."""

from datetime import date

from . import engines
from .engines import classify as classify
from .model import numbers
from .sessions import last_session

DEFAULT = dict(rates=[0.08, 0.10, 0.12], shocks=[-0.1, 0.0, 0.10], cushion=0.20)


def scenarios(row, policy):
    values = engines.forward(engines.Forecast.from_row(row), policy["rates"], policy["shocks"])
    return dict(values, review=engines.threshold(values["low"], policy["cushion"]))


def quotes_for(rows, ticker, cutoff):
    eligible = []
    for row in rows:
        if not isinstance(row, dict) or row.get("security") != ticker:
            continue
        stamp = row.get("date")
        if not isinstance(stamp, str):
            raise ValueError("invalid quote date")
        try:
            session = date.fromisoformat(stamp)
        except ValueError:
            raise ValueError("invalid quote date") from None
        if session.isoformat() != stamp:
            raise ValueError("invalid quote date")
        if session <= cutoff:
            eligible.append(row)
    if not eligible:
        raise ValueError("missing price by cutoff – supply a dated close")
    latest = max(r["date"] for r in eligible)
    matches = [r for r in eligible if r["date"] == latest]
    if len(matches) != 1:
        raise ValueError("duplicate close – resolve provider conflict")
    q = matches[0]
    if any(not isinstance(q.get(field), str) for field in ("basis", "currency", "provider")):
        raise ValueError("invalid quote metadata - check basis, currency and provider")
    if type(q.get("close")) not in (str, int, float):
        raise ValueError("invalid quote close")
    try:
        price = float(q["close"])
    except (ValueError, OverflowError):
        raise ValueError("invalid quote close") from None
    numbers(price)
    if (
        price <= 0
        or q["basis"] != "raw"
        or q["currency"] != "USD"
        or not q["provider"].strip()
        or last_session(date.fromisoformat(latest)).isoformat() != latest
    ):
        raise ValueError("need a positive raw USD session close with provider")
    return dict(q, close=price)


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
        if cached:
            out.update(cached, review=engines.threshold(cached["low"], policy["cushion"]))
        else:
            out.update(scenarios(row, policy))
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
    solved = engines.inverse(out, price)
    if "return_warning" in solved:
        out["warnings"].append(solved.pop("return_warning"))
    out.update(solved)
    out.update(engines.policy(out, price, policy["cushion"]))
    if out["low"] < price < out["high"]:
        out["warnings"].append("Changing the scenario can reverse the price comparison.")
