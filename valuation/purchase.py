"""ADR 008 arithmetic for trusted, independently validated model results only.

This is not a reader for untrusted JSON. No annual reference is a valuation.
"""

from datetime import date
from decimal import Context, localcontext
from decimal import Decimal as D

from .history import digest
from .observations import LIMIT, amount, exact_amounts

UNKNOWN = "INSUFFICIENT EVIDENCE"
KEYS = ("session", "security", "claim", "currency", "basis", "split")
PROOF = ("source", "judgments", "method", "assumptions", "forecast")
VALUES = ("downside", "base", "upside")


def operand(value):
    if not isinstance(value, (str, D)):
        raise ValueError("use decimal strings")
    x = D(value)
    if (
        not x.is_finite()
        or not -LIMIT <= x.as_tuple().exponent <= LIMIT
        or len(x.as_tuple().digits) > LIMIT
    ):
        raise ValueError("precision")
    return x


def ratio(a, b):
    # Display ratios only. No rounded division participates in a decision.
    with localcontext(Context(prec=50)):
        return amount(a / b)


def evaluate(model=None, quote=None, margin=None, *, trial=False):
    out = dict(
        version="entry-1", outcome=UNKNOWN, policy="test" if trial else "personal", margin=None
    )
    try:
        m = operand(margin)
        if 0 <= m < 1:
            out["margin"] = amount(m)
    except (ValueError, ArithmeticError):
        pass
    try:
        if not (
            model
            and model.get("purchase_eligible", True) is True
            and not str(model.get("schema", "")).startswith("indicative-")
            and model.get("supported") is True
            and model.get("available") is True
            and model.get("unresolved") is False
            and model["method"] == "residual-equity"
            and model["claim"] == "common"
            and all(isinstance(model[k], str) and model[k].strip() for k in KEYS + PROOF)
            and date.fromisoformat(model["session"]).isoformat() == model["session"]
        ):
            raise ValueError("model")
        low, base, high = (operand(model[k]) for k in VALUES)
        if not 0 < low <= base <= high:
            raise ValueError("order")
    except (ValueError, ArithmeticError, KeyError, AttributeError, TypeError):
        return dict(
            out,
            reason="Require dated common equity scenarios, rights, supported assumptions and resolved conflicts.",
        )
    identity = {k: model[k] for k in KEYS + PROOF}
    identity.update({k: amount(v) for k, v in zip(VALUES, (low, base, high))})
    out.update(identity, forward=digest(identity))
    with exact_amounts():
        if out["margin"] is not None:
            ceiling = low * (1 - m)
            out["ceiling"] = amount(ceiling)
            whole, _, fraction = out["ceiling"].partition(".")
            out["whole_cent"] = whole + "." + (fraction + "00")[:2]
        try:
            if not (
                quote
                and quote.get("permitted") is True
                and quote.get("available") is True
                and isinstance(quote["source"], str)
                and quote["source"].strip()
                and all(quote[k] == model[k] for k in KEYS)
            ):
                raise ValueError("quote")
            p = operand(quote["close"])
            if p <= 0:
                raise ValueError("close")
        except (ValueError, ArithmeticError, KeyError, AttributeError, TypeError):
            return dict(
                out,
                reason="Require an available, permitted matching close, session, currency, class and split.",
            )
        out.update(
            price=quote["source"],
            close=amount(p),
            relative="below" if p < base else "above" if p > base else "equal",
            range="below" if p < low else "above" if p > high else "within",
            discount=ratio(base - p, base),
            premium=ratio(p - base, base),
            upside_to_base=ratio(base - p, p),
            cushion=ratio(low - p, low),
            largest_margin=ratio(low - p, low) if p <= low else None,
        )
        if out["margin"] is None:
            return dict(
                out, reason="Select an explicit margin from zero up to, but excluding, one."
            )
        out.update(
            distance=amount(ceiling - p),
            minimum_low=ratio(p, 1 - m),
            outcome="GO" if p <= ceiling else "NO-GO",
        )
    return out


def changes(old, new):
    groups = {
        "evidence": KEYS + ("source",),
        "judgments": ("judgments",),
        "forecast": VALUES + ("method", "forecast", "assumptions"),
        "price": ("price", "close"),
        "policy": ("version", "policy", "margin"),
    }
    return [name for name, keys in groups.items() if any(old.get(k) != new.get(k) for k in keys)]


def lines(r):
    yield r["outcome"]
    if "forward" in r:
        yield f"{r['session']} · {r['currency']} per share · downside {r['downside']}, base {r['base']}, upside {r['upside']}."
    yield r["policy"].capitalize() + " margin · " + (r["margin"] or "unset or invalid")
    if "ceiling" in r:
        yield f"Entry ceiling {r['ceiling']}. Pass at or below this amount."
    if "price" in r:
        yield f"Close {r['close']} · {r['relative']} base, {r['range']} range. Signed discount {r['discount']}, upside {r['upside_to_base']}."
        yield f"Conservative cushion {r['cushion']}. Largest margin {r['largest_margin'] or 'none'}."
    if "distance" in r:
        yield f"Ceiling less close {r['distance']}. Required conservative value {r['minimum_low']}. Ratios approximate."
    if "reason" in r:
        yield r["reason"]


def transition(previous, current):
    """Additive threshold-distance bridge. Value changes are not a causal attribution."""
    result = dict(changed=changes(previous, current))
    if not all("forward" in r for r in (previous, current)):
        return result
    with exact_amounts():

        def delta(k):
            return D(current[k]) - D(previous[k])

        result.update({k: amount(delta(k)) for k in VALUES})
        if all("ceiling" in r for r in (previous, current)):
            value_effect = delta("downside") * (1 - D(previous["margin"]))
            policy_effect = -D(current["downside"]) * delta("margin")
            if value_effect + policy_effect != delta("ceiling"):
                raise ValueError("ceiling bridge")
            result.update(value_effect=amount(value_effect), policy_effect=amount(policy_effect))
            if all("close" in r for r in (previous, current)):
                if value_effect + policy_effect - delta("close") != delta("distance"):
                    raise ValueError("distance bridge")
                result.update(
                    price_effect=amount(-delta("close")), distance=amount(delta("distance"))
                )
    return result
