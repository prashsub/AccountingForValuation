"""One independently reviewed event pattern. All inputs precede the quote step."""

from datetime import date

from .anchor import RATES, level
from .financial_store import require


def days(start, end):
    return (date.fromisoformat(end) - date.fromisoformat(start)).days


def forward(check, trailing, facts, x, decision, judgment):
    f = check["forecast"]
    identity = check["identity"]
    at = identity["cutoff"]
    units = facts["proxy"]
    cash = facts["cost"]
    dividend = float(facts["amount"])
    span = days(check["period"], at)
    pace = x["program_units"] * x["program_unit_cost"]
    require(
        f["shares"] - facts["retired"] == units > x["program_units"]
        and cash > facts["cost_radius"]
        and f["payout"] >= units * dividend,
        "rights basis",
    )
    stress = {}
    rows = []
    scenarios = dict(f["alternatives"])
    for k in ("tax_low", "tax_mid", "tax_high"):
        scenarios[f"Tax at {x[k]:.2%}"] = (f["operating"] + f["carry"]) * (1 - x[k]) + f[
            "replacement"
        ]
    scenarios["Replace one quarter of median carry with outlook"] = f["earnings"] + (
        x["quarter_other"] - f["carry"] / 4
    ) * (1 - f["tax"])
    scenarios["Charge repeats without prior provision releases"] = f["earnings"] - x["releases"] * (
        1 - f["tax"]
    )
    scenarios["Additional gross inventory charge"] = f["earnings"] - x["charge"] * (1 - f["tax"])
    require(min(scenarios.values()) > f["payout"], "stress payout")
    for rate in RATES:
        # Express aggregate period claims per continuing proxy unit throughout
        # the inverse, including the first residual and terminal book.
        a = level(f["opening"], f["earnings"], f["payout"], units, rate, span)

        def carry(when):
            return (1 + rate) ** (days(when, at) / 365)

        right = dividend * carry(facts["payment"])
        spend = cash * carry(facts["last"])
        gross = a["total"]["anchor"] * a["factor"]
        detached = spend / units + right
        a.update(
            detached=detached,
            program_per_unit=spend / units,
            right=right,
            timing=a["timing"] - detached,
            dated=a["dated"] - detached,
        )
        require(a["dated"] > 0, "negative proxy")
        rows.append(a)
        cases = {k: v / rate * a["factor"] / units - detached for k, v in scenarios.items()}
        for name, count in [
            ("Cover lower endpoint", facts["cover_low"]),
            ("Cover upper endpoint", facts["cover_high"]),
            ("Denominator-only dilution", units + x["dilution"]),
        ]:
            cases[name] = (gross - spend) / count - right
        cases["Program at first disclosed day"] = (
            gross - cash * carry(facts["first"])
        ) / units - right
        for sign, label in ((1, "High"), (-1, "Low")):
            cases[label + " rounded spend"] = (
                gross - (cash + sign * facts["cost_radius"]) * carry(facts["last"])
            ) / units - right
        cases["Additional program at cutoff after record"] = (
            gross - spend - pace - units * right
        ) / (units - x["program_units"])
        expiry = f["opening"] + a["total"]["residual"] / (1 + rate)
        cases["Residual expires after one year"] = expiry * a["factor"] / units - detached
        for label, value in cases.items():
            stress.setdefault(label, []).append(value)
    left = (
        check["headroom_before_commitments"]
        - cash
        - sum(x[k] for k in ("principal", "investments", "conditional", "other"))
    )
    downside = left - trailing["cash_flow"] * x["cfo_decline"]
    funding = dict(
        before=check["cash_before_financing"],
        annual=check["spending"],
        program=cash,
        after_commitments=left,
        downside_paused=downside,
        downside_program=downside - pace,
    )
    basis = (
        "ACT/365, level dollar residual after year one. Retained funds earn the hurdle. "
        "Period claims below are per remaining proxy unit. Deduct additional discretionary cash at the interval end and the discounted unpaid dividend once. "
        "Cover limits describe rounding on the cover date only. Dilution changes the denominator only. Further program stress changes both cash and units after record. Neither bounds actual intervening activity."
    )
    return dict(
        schema="forward-1",
        identity=identity,
        currency="USD",
        purchase_eligible=False,
        status="conditional",
        judgment=judgment,
        profile=dict(security=identity["issuer"] + ":" + identity["listing"]["venue"] + ":common"),
        assumptions=dict(decision=decision, period=check["decision"], hurdles=list(RATES)),
        forecast=dict(
            f, reported=check["reported"], cash_before_financing=check["cash_before_financing"]
        ),
        entitlement=dict(
            basis="detached",
            inference="ordinary-post-record",
            record=facts["record"],
            payment=facts["payment"],
            amount=facts["amount"],
            source=facts["url"],
        ),
        bridge=dict(
            facts=facts, funding=funding, stress_earnings=scenarios, evidence=check["evidence"]
        ),
        anchors=dict(
            at=check["period"],
            decision=at,
            days=span,
            shares=units,
            rows=rows,
            sensitivity=stress,
            basis=basis,
        ),
        warnings=[
            decision["assumptions"],
            decision["exclusions"],
            "Conditional research only. Reopen on new activity, financing, class changes or unusual distribution terms.",
        ],
    )
