"""Read-only reconciliation of two authorized method outputs. No eligibility writes."""

from datetime import date
from decimal import Decimal, localcontext
from statistics import median

from .financial_reader import reopen
from .financial_store import require


def screen(row):
    """A triage experiment. Never supplies a policy to either method."""
    stage = row.get("stop")
    reason = {
        "identity": "Verify the dated security first. Distinguish a failed lookup from incompatible rights.",
        "common_claim": "Resolve common allocation and dilution.",
        "normalization": "Adjudicate competing accounting evidence.",
        "valuation": "Review the dated policy and outstanding exposures separately.",
        "excluded": "Outside the selected claim scope.",
    }.get(stage)
    blocker = {
        "identity": "missing evidence"
        if row.get("detail") != "unsupported"
        else "claim incompatibility",
        "excluded": "scope exclusion",
        "common_claim": "accounting judgment",
        "normalization": "accounting judgment",
        "valuation": "forecast approval",
    }.get(stage, "missing evidence")
    if row.get("reconciled"):
        blocker = "forecast approval"
        reason = "Recheck the forecast and material events."
    return dict(
        version="straightforward-1",
        approval=False,
        blocker=blocker,
        reason=reason or "Verify evidence and permission before considering a forecast.",
    )


def audit(db, row):
    result = dict(schema="method-audit-1", status="withheld", screen=screen(row))
    p, c = (row["methods"].get(name, {}) for name in ("penman", "capitalization"))
    if row.get("reconciled"):
        s = reopen(db, row["financial"], row["request"]["cutoff"])
        a = s["accounts"]
        near = {
            "uncertain financing or dilution": bool(
                a.get("share_disclosures") or a.get("limitations")
            ),
            "review subsequent events": bool(a.get("events")),
            "competing contexts": any(x.get("conflicts") for x in a["periods"].values()),
            "settlement judgment": bool(s.get("decisions")),
            "missing operating or tax history": any(
                not {"sales", "operating", "pretax", "tax"}
                <= set(a["periods"].get(k, {}).get("values", {}))
                for k in ("oldest", "previous", "annual", "prior", "current")
            ),
        }
        result["screen"]["recheck"] = [name for name, needed in near.items() if needed]
        if any(near.values()):
            result["screen"].update(
                blocker="accounting judgment",
                reason="Reconcile financing, event disclosures and possible dilution before any forecast approval.",
            )
    if not (p.get("eligible") and c.get("eligible")):
        return dict(
            result, reason=p.get("reason") or c.get("reason") or "Two supported results required."
        )
    require(p["financial"] == c["financial"] == row["financial"], "snapshot mismatch")
    at = p["cutoff"]
    s = reopen(db, p["financial"], at)
    model, ref = p["output"], c["output"]
    if model["assumptions"]["decision"]["treatment"] != "vesting-proxy":
        return dict(result, reason="This attribution requires a reviewed vesting proxy.")
    require(
        s["identity"] == model["identity"] == ref["identity"]
        and s["identity"]["cutoff"] == at == c["cutoff"]
        and model["anchors"]["at"] == ref["period"] == s["accounts"]["balance_date"]
        and p["currency"] == c["currency"] == "USD"
        and model["entitlement"]["basis"] == "unchanged",
        "claim or timing mismatch",
    )
    rates = [x for x in model["anchors"]["rows"] if x["rate"] == ref["rate"]]
    if len(rates) != 1:
        return dict(result, reason="Use a shared approved hurdle.")
    result["screen"].update(
        blocker="accounting judgment",
        reason="A material debt event and award settlement require specific review.",
    )
    with localcontext() as ctx:
        ctx.prec = 50
        return dict(result, **reconcile(s, model, ref, rates[0]))


def number(x):
    return Decimal(str(x))


def reconcile(s, model, ref, anchor):
    """Reconstruct the components from the approved scope at original precision."""
    a = s["accounts"]
    f = model["forecast"]
    roles = ("oldest", "previous", "annual", "prior", "current")
    v = {k: a["periods"][k]["values"] for k in roles}
    annual, prior, live = (v[k] for k in roles[2:])
    history = [v[k] for k in roles[:3]]
    t = a["trailing"]
    for name, amount in t.items():
        require(annual[name] + live[name] - prior[name] == amount, "trailing " + name)
    rolls = a["common_rolls"]
    for k in roles[2:]:
        q = rolls[k]
        require(
            not any(q["residuals"].values())
            and v[k]["preferred"] == 0
            and v[k]["assets"] - v[k]["liabilities"] == v[k]["book"]
            and q["opening"] + q["net"]
            == v[k]["shares"]
            == s["shares"][k]["counts"]["outstanding"],
            "historical ownership or common roll",
        )
    direct = (
        rolls["annual"]["plan_credit"]
        + rolls["current"]["plan_credit"]
        - rolls["prior"]["plan_credit"]
    )
    require(
        prior["book"] + t["comprehensive"] + direct == live["book"] == f["opening"]
        and t["income"] == t["pretax"] - t["tax"] + t["equity_method"] == ref["earnings"]
        and f["opening"] + f["earnings"] - f["payout"] == f["closing"]
        and f["sales"] == t["sales"]
        and f["operating"] == t["operating"],
        "common surplus",
    )
    rate = number(ref["rate"])
    shares = number(ref["shares"])
    forward_shares = number(f["shares"])
    require(
        shares == live["shares"]
        and forward_shares == model["anchors"]["shares"]
        and rate > 0
        and shares > 0
        and forward_shares > 0,
        "basis",
    )
    cal = number(sum(x["tax"] for x in history)) / sum(x["pretax"] for x in history)
    carry = median(x["pretax"] - x["operating"] for x in history)
    investee = median(x["equity_method"] for x in history)
    end = date.fromisoformat(f["end"])
    coupons = []
    for key, event in a["events"].items():
        for amount, yield_rate, maturity in event.get("notes", []):
            days = (end - date.fromisoformat(event["end"])).days
            require(
                days > 0
                and event["end"] <= event["filed"] <= s["identity"]["cutoff"]
                and maturity > end.year,
                "coupon period",
            )
            coupons.append(
                dict(
                    event=key,
                    principal=amount,
                    rate=yield_rate,
                    days=days,
                    accrual=str(number(amount) * number(yield_rate) * days / 365),
                )
            )
    coupon = sum(number(x["accrual"]) for x in coupons)
    require(coupon > 0 and len(coupons) == len(f["settlement"]["notes"]), "debt tie")
    scale = number(t["sales"]) / annual["sales"]
    gross = number(annual["vested_value"]) * rolls["annual"]["net"] / annual["vested"] * scale
    credit = rolls["annual"]["plan_credit"] * scale
    change = number(carry) - (t["pretax"] - t["operating"])
    tax_reset = number(t["tax"]) - (t["operating"] + carry - coupon) * cal
    effects = [
        (
            "Forward operating level",
            number(f["operating"]) - t["operating"],
            "Operating profit held at the trailing level, including the expense already reported.",
        ),
        (
            "Nonoperating normalization",
            change,
            "Three annual median pretax less operating income, before the subsequent offering.",
        ),
        (
            "Investee normalization",
            number(investee) - t["equity_method"],
            "Median after-tax equity-method income. No second tax.",
        ),
        (
            "New financing",
            -coupon,
            "Gross coupons from settlement to forecast end. No proceeds return.",
        ),
        (
            "Tax reset",
            tax_reset,
            "Signed pooled tax on revised pretax income. Includes the interest shield.",
        ),
        (
            "Direct plan credit",
            credit,
            "Annual credit to common capital scaled by sales. Distinct from compensation expense.",
        ),
        (
            "Replacement of net deliveries",
            -gross,
            "Annual net shares at average vesting cost scaled by sales. Fixed share scenario.",
        ),
    ]
    earnings = number(ref["earnings"])
    book = number(f["opening"])
    days = (date.fromisoformat(s["identity"]["cutoff"]) - date.fromisoformat(ref["period"])).days
    factor = (1 + rate) ** (number(days) / 365)
    expected = earnings + sum(x[1] for x in effects)
    require(
        abs(expected - number(f["earnings"])) < number(".01")
        and abs(credit - gross - number(f["replacement"])) < number(".01")
        and abs(book * rate - number(anchor["total"]["charge"])) < number(".01")
        and abs(expected - book * rate - number(anchor["total"]["residual"])) < number(".01"),
        "forecast audit",
    )
    require(
        t["cash_flow"] - t["cash_capex"] == f["cash_before_financing"]
        and abs(number(f["cash_before_financing"]) - gross - number(f["cash_after_replacement"]))
        < number(".01")
        and abs(expected - credit + gross - number(f["alternatives"]["Keep recorded compensation"]))
        < number(".01"),
        "cash or reversal",
    )
    start = number(ref["per_share"])
    finish = number(anchor["dated"])
    parts = [
        dict(label=name, amount=str(value), per_share=str(value / (rate * shares)), basis=basis)
        for name, value, basis in effects
    ]
    parts.extend(
        [
            dict(
                label="Share basis",
                per_share=str(expected / rate * (1 / forward_shares - 1 / shares)),
                basis="Replace the statement share count with forecast shares after changing earnings.",
            ),
            dict(
                label="Timing",
                per_share=str(expected / (rate * forward_shares) * (factor - 1)),
                basis="Carry the revised anchor ACT/365 to the decision. No extra distribution.",
            ),
        ]
    )
    matched = []
    for label, amount, n in (
        ("Trailing", earnings, shares),
        ("Forward", number(f["earnings"]), forward_shares),
    ):
        residual = amount - rate * book
        level = (book + residual / rate) / n
        capital = amount / rate / n
        require(abs(level - capital) < number("1e-35"), "matched identity")
        matched.append(
            dict(
                label=label,
                earnings=str(amount),
                shares=str(n),
                residual=str(residual),
                level=str(level),
                capitalized=str(capital),
                dated=str(level * factor),
                dated_capitalized=str(capital * factor),
            )
        )
    require(
        abs(start - number(matched[0]["level"])) < number("1e-10")
        and abs(finish - number(matched[1]["dated"])) < number("1e-10"),
        "endpoint mismatch",
    )
    difference = finish - start
    remainder = difference - sum(number(x["per_share"]) for x in parts)
    rounding = (
        finish.quantize(number(".01"))
        - start.quantize(number(".01"))
        - sum(number(x["per_share"]).quantize(number(".01")) for x in parts)
    )
    return dict(
        status="reconciled",
        rate=float(rate),
        book=int(book),
        reference=str(start),
        anchor=str(finish),
        difference=str(difference),
        effects=parts,
        remainder=str(remainder),
        display_difference=str(rounding),
        matched=matched,
        days=days,
        prior_book=prior["book"],
        trailing_income=t["income"],
        oci=t["comprehensive"] - t["income"],
        direct=direct,
        ending_shares=int(shares),
        tax=str(cal),
        conflicts={k: a["periods"][k]["conflicts"] for k in roles},
        gross_replacement=str(gross),
        annual_recorded=annual["compensation"],
        annual_credit=rolls["annual"]["plan_credit"],
        net_deliveries=rolls["annual"]["net"],
        retained=f["retained"],
        capital_charge=anchor["total"]["charge"],
        coupons=coupons,
        financing_tax_interaction=str(coupon * cal / (rate * shares)),
        timing_interaction=str(
            (expected / (rate * forward_shares) - earnings / (rate * shares)) * (factor - 1)
        ),
        reversal=dict(
            label="Keep recorded compensation",
            dated=str((expected - credit + gross) * factor / (forward_shares * rate)),
            restored=str(expected * factor / (forward_shares * rate)),
        ),
        cash_before=f["cash_before_financing"],
        cash_after=f["cash_after_replacement"],
        decision=model["assumptions"]["decision"]["id"],
        mappings=s["mapping_ids"],
        events=a["events"],
    )
