"""Retrospective analyst choices. No changes to issuer-reported facts."""

from dataclasses import asdict
from math import isclose

from .history import digest
from .model import implied, project
from .screen import classify, scenarios


def rules(fy, qt, study):
    """Signed changes to annual after-tax income in USD millions, in review order."""
    if study["basis"] == "management":
        for name, src, sign, prefix in [
            ("Fiscal year", fy, 1, ""),
            ("Current quarter", qt, 1, ""),
            ("Prior quarter", qt, -1, "prior_"),
        ]:
            reported = src[prefix + "net"]
            adjusted = src[prefix + "management_net"]
            yield dict(
                rule=name,
                amount=sign * (adjusted - reported),
                source=src,
                period=src[prefix + "end"],
                tax="Management after-tax measure",
                evidence=f"Management {adjusted:,} vs GAAP {reported:,}. TTM weight {sign:+d}.",
                rationale="Use management's adjusted earnings as a persistence scenario.",
            )
    elif study["basis"] == "reported":
        low, high = study["interest_loss"]
        rate = study["tax_rate"]
        if not 0 <= rate < 1 or not 0 <= low <= high:
            raise ValueError("check tax rate and interest loss range")
        for name, pre, reason, evidence in [
            (
                "Special tax benefit",
                study["tax_benefit"],
                "Do not repeat the special tax benefit.",
                "Tax effect already net",
            ),
            (
                "Refunds",
                study["refunds"],
                "Remove temporary refunds from future earnings.",
                "Disclosed pre-tax refunds",
            ),
            (
                "Interest",
                (low + high) / 2,
                "Model the post-distribution reduction once in the run rate.",
                f"Analyst midpoint of {low} to {high}",
            ),
        ]:
            net = name == "Special tax benefit"
            yield dict(
                rule=name,
                amount=-pre if net else -pre * (1 - rate),
                source=qt,
                period=qt["end"],
                tax="Already after tax" if net else f"Proxy tax {rate:.2%}",
                evidence=f"{evidence} · {pre:,}m",
                rationale=reason,
            )
    else:
        raise ValueError("unknown earnings basis")


def fade(forecast, rate):
    """Distribute all post-horizon earnings and keep book fixed."""
    f = forecast
    flows = [(f["e1"], f["d1"]), (f["e2"], f["d2"])]
    last = project(f["book"], flows, rate, expire=True).years[-1]
    for fraction in (1, 1, 1, 0.8, 0.6, 0.4, 0.2, 0):
        earnings = rate * last.closing + fraction * last.residual
        flows.append((earnings, earnings))
    return asdict(project(f["book"], flows, rate, expire=True))


def adjustment_path(row, changes, shares, forecast, reported):
    policy = row["policy"]
    rate = policy["rates"][1]
    price = row.get("quote", {}).get("close") if "growth" in row else None

    def evaluate(net):
        f = dict(forecast, e1=net / shares, e2=net / shares)
        grid = scenarios(f, policy)
        value = grid["projection"]["value"]
        growth = None
        if price is not None:
            try:
                m = project(f["book"], [(f["e1"], f["d1"]), (f["e2"], f["d2"])], rate)
                if m.years[-1].residual > 0:
                    growth = implied(m, price)
            except ValueError:
                pass
        return dict(
            net=net,
            eps=f["e1"],
            value=value,
            low=grid["low"],
            high=grid["high"],
            threshold=grid["review"],
            growth=growth,
            premium=None if price is None else price - value,
            status=classify(price, grid["low"], grid["high"], grid["review"])
            if growth is not None
            else "Insufficient evidence",
            input_id=digest([f, policy, price, row["cutoff"]]),
        )

    initial = evaluate(reported)
    steps = []
    current = initial
    for change in changes:
        src = change["source"]
        uid = digest(
            [
                row["security"],
                src["acc"],
                change["rule"],
                change["period"],
                change["evidence"],
                current["net"],
                change["amount"],
                change["tax"],
                row["cutoff"],
                "v1",
            ]
        )
        nxt = evaluate(current["net"] + change["amount"])
        steps.append(
            dict(
                id=uid,
                security=row["security"],
                claim="common",
                period=change["period"],
                source_id=src["acc"],
                link=src.get("source") or src["index"],
                rule_version=1,
                author_role="analyst scenario",
                effective=row["cutoff"],
                source_retrieved=src.get("retrieved"),
                decision_basis="Retrospective analyst sensitivity. No contemporaneous decision claimed.",
                unit="USD millions",
                statements=["forward common earnings, years 1 and 2", "forecast retained equity"],
                tax_basis=change["tax"],
                rule=change["rule"],
                rationale=change["rationale"],
                evidence=change["evidence"],
                before=current,
                after=nxt,
                amount=change["amount"],
                supersedes=None,
            )
        )
        current = nxt
    normalized = current
    direct = sum(evaluate(reported + c["amount"])["value"] - initial["value"] for c in changes)
    # Reversals are new counterfactual observations. The selected case remains normalized.
    for original in reversed(steps.copy()):
        nxt = evaluate(current["net"] - original["amount"])
        if not isclose(nxt["net"], original["before"]["net"], abs_tol=1e-8, rel_tol=1e-13):
            raise ValueError("reversal does not reconcile")
        nxt = evaluate(original["before"]["net"])
        steps.append(
            dict(
                original,
                id=digest(["undo", original["id"]]),
                supersedes=original["id"],
                rule="Undo " + original["rule"],
                before=current,
                after=nxt,
                amount=-original["amount"],
                rationale="Restore the prior scenario. No change to the issuer's records.",
            )
        )
        current = nxt
    if current != initial or not isclose(
        normalized["value"], row["projection"]["value"], abs_tol=1e-9
    ):
        raise ValueError("historical adjustment bridge failed")
    return dict(
        reported=initial,
        normalized=normalized,
        restored=current,
        steps=steps,
        order="Reported, analyst choices in order, then counterfactual reversals in reverse order",
        value_interaction=normalized["value"] - initial["value"] - direct,
        value_residual=normalized["value"]
        - initial["value"]
        - sum(x["after"]["value"] - x["before"]["value"] for x in steps if not x["supersedes"]),
        fade=fade(forecast, rate),
    )


def since_previous(old, new):
    """Separate the price, forecast and policy effects only when both sides qualify."""
    if not old or "growth" not in old or "growth" not in new:
        return {"reason": "Two eligible runs required. No numeric allocation."}
    if "bridge" not in old or "bridge" not in new or old["cutoff"] != new["cutoff"]:
        return {"reason": "Different date or legacy method. No like-for-like allocation."}
    if old.get("code") != new.get("code"):
        return {"reason": "Method changed. Reconcile versions separately."}
    old_f = old["research"]["forecast"]
    new_f = new["research"]["forecast"]
    try:
        revised = scenarios(new_f, old["policy"])
    except ValueError:
        return {"reason": "Revised forecast fails the earlier policy. No numerical allocation."}
    source_changed = (
        old["quarter"]["acc"] != new["quarter"]["acc"]
        or old["annual"][-1]["acc"] != new["annual"][-1]["acc"]
    )
    prev = old["projection"]["value"]
    mid = revised["projection"]["value"]
    final = new["projection"]["value"]
    quote = new["quote"]["close"] - old["quote"]["close"]
    # The flat identity depends on year-two earnings and the first payout only.
    r = old["policy"]["rates"][1]

    def effect(x):
        return (x["bridge"]["normalized"]["eps"] - x["bridge"]["reported"]["eps"]) / r / (1 + r)

    decision = effect(new) - effect(old)
    reported = (new["bridge"]["reported"]["eps"] - old["bridge"]["reported"]["eps"]) / r / (1 + r)
    payout = (new_f["d1"] - old_f["d1"]) / (1 + r)
    return dict(
        quote=quote,
        reported=reported,
        decisions=decision,
        payout=payout,
        policy=final - mid,
        source_changed=source_changed,
        value=final - prev,
        threshold=new["review"] - old["review"],
        premium=quote - (final - prev),
        residual=mid - prev - reported - decision - payout,
    )
