"""After the forward freeze only. All amounts per current share unless labeled."""

from .bundles import check
from .business import HORIZON, price_free
from .decisions import day
from .model import implied, project


def timing(report, path):
    at = day(report["cutoff"])
    dividend = report["bridge"]["distribution"]

    def factor(start):
        return (1 + path["rate"]) ** ((at - day(start)).days / 365)

    return factor(report["economic_date"]), dividend["dps"] * factor(dividend["paid"])


def growth(path, shares, close, factor, cash):
    """Replace the entire post-year-five schedule with a growing residual stream."""
    check(close > 0 and shares > 0 and factor >= 1 and cash >= 0, "inverse basis")
    rate = path["rate"]
    flows = [(y["earnings"], y["payout"]) for y in path["years"][:HORIZON]]
    p = project(path["opening"], flows, rate)
    target = (close + cash) / factor
    g = implied(p, target * shares)
    repriced = project(path["opening"], flows, rate, g).value / shares * factor - cash
    check(abs(repriced - close) < 0.01, "repricing")
    last = p.years[-1]
    premium = last.residual / shares
    result = dict(
        growth=g,
        spread=rate - g,
        repriced=repriced,
        fiscal_equivalent=target,
        required_year_six=(last.closing * rate / shares) + premium * (1 + g),
        assumption="Hold five explicit years and the hurdle fixed. Replace all subsequent earnings assumptions with perpetual residual growth from year five.",
    )
    if path.get("operating"):
        op = path["operating"][-1]
        incremental = op["incremental_return"]
        actual = op["reinvestment"] / shares
        result.update(
            funded_growth=(incremental - rate) * actual / premium if premium else None,
            funded_investment=actual,
            year_six_before_fade=path["year_six_before_fade"] / shares,
            modeled_year_six=path["years"][HORIZON]["earnings"] / shares,
        )
        if incremental > rate and premium > 0 and g > 0:
            result.update(
                investment_equivalent=premium * g / (incremental - rate),
                limiting_retention=g / incremental,
                challenge="Positive residual growth forever conflicts with the full-payout fade. The funding equivalent uses unchanged incremental profitability. The frozen year-five distribution stays fixed.",
            )
        else:
            result["challenge"] = (
                "A positive funded expansion at sustained excess returns is not established by this inverse."
            )
    return result


def matched(report):
    q = float(report["comparison"]["quote"]["close"])
    cases = {}
    for name, path in report["paths"].items():
        try:
            cases[name] = growth(
                path, report["statement"]["reported"]["shares"], q, *timing(report, path)
            )
        except (ValueError, ArithmeticError):
            cases[name] = dict(
                reason="No stable convergent growth within the supported search interval."
            )
    return cases


def settings(report):
    profile = report["profile"]
    return profile.get("revision", profile)["cases"]["base"]


def attribute(earlier, later):
    """Ordered substitution. Intermediate cases are diagnostics, never forecasts."""
    before, after = [r["paths"]["base"] for r in (earlier, later)]
    check(
        earlier["cutoff"] < later["cutoff"]
        and earlier["profile"]["security"] == later["profile"]["security"]
        and earlier["statement"]["identity"]["split"] == later["statement"]["identity"]["split"]
        and earlier["profile"]["version"] == later["profile"]["version"] == "business-1",
        "comparable forecasts",
    )
    x = dict(before["inputs"])
    params = dict(settings(earlier))
    increments = {}
    current = before["value"]
    for name, src, keys in (
        (
            "Filed scale and financing",
            x,
            [
                "sales",
                "book",
                "plant",
                "debt",
                "carry",
                "depreciation_rate",
                "plant_intensity",
                "reported",
            ],
        ),
        ("Ending denominator", x, ["shares"]),
        ("Share settlement", x, ["credit", "withheld", "replacement", "issued", "proceeds"]),
        ("Margin and tax", params, ["margin", "tax"]),
        ("Capital intensity", params, ["capital"]),
        ("Retention", params, ["retention"]),
        ("Hurdle and continuation", params, ["rate", "duration", "policy"]),
    ):
        target = after["inputs"] if src is x else settings(later)
        src.update({k: target[k] for k in keys})
        value = price_free(x, **params)["value"]
        increments[name] = value - current
        current = value
    time0, d0 = timing(earlier, before)
    time1, d1 = timing(later, after)
    increments["Change in accrued return"] = after["value"] * (time1 - 1) - before["value"] * (
        time0 - 1
    )
    increments["Dividend timing"] = d0 - d1
    delta = later["bridge"]["rows"]["base"]["value"] - earlier["bridge"]["rows"]["base"]["value"]
    unexplained = delta - sum(increments.values())
    check(abs(unexplained) < 0.01, "unexplained")
    out = dict(
        from_date=earlier["cutoff"],
        to_date=later["cutoff"],
        base_change=delta,
        effects=increments,
        unexplained=unexplained,
        prior_valuation=earlier["valuation_id"],
        method="Fiscal inputs replaced in display order. Interactions go to the later step. Add the change in the two date bridges.",
    )
    out["order"] = list(increments)
    if "comparison" in earlier and "comparison" in later:
        move = float(later["comparison"]["quote"]["close"]) - float(
            earlier["comparison"]["quote"]["close"]
        )
        out.update(price_change=move, value_less_price_change=delta - move)
    return out


def legacy_bridge(intrinsic, report):
    """Explain two already-computed results. The old control never enters the new forecast."""
    from .operating_history import diagnose

    original = diagnose(intrinsic)
    old = intrinsic["forward"]["paths"]["base"]
    new = report["paths"]["base"]
    check(
        old["terminal"] == "fade"
        and int(intrinsic["forward"]["inputs"]["annual"])
        == report["statement"]["reported"]["income"]
        and float(old["rate"]) == new["rate"]
        and new["policy"] == "incremental",
        "control scope",
    )
    (finite,) = [
        trial["value"]
        for trial in new["grid"]
        if trial["rate"] == new["rate"]
        and trial["policy"] == "finite"
        and trial["duration"] == new["duration"]
    ]
    opening = new["opening"] / new["shares"]
    explicit = new["explicit_pv"] / new["shares"]
    final = report["bridge"]["rows"]["base"]["value"]
    effects = {
        "change of opening date and share basis": opening - float(old["opening_per_share"]),
        "five residuals": explicit - float(old["explicit_pv"]),
        "remove separate post-horizon financing": -float(old["runoff_pv"])
        / int(intrinsic["forward"]["inputs"]["cover"]),
        "finite tail reset": (finite - opening - explicit)
        - (original["base"] - original["expiry"]),
        "preserve installed excess": new["value"] - finite,
        "time and distribution": final - new["value"],
    }
    gap = final - original["base"] - sum(effects.values())
    check(abs(gap) < 0.01, "legacy difference")
    return dict(original=original["base"], effects=effects, dated=final, unexplained=gap)
