"""A flat residual stream beginning one year after the last observed book."""

from .bundles import check
from .model import numbers, project

RATES = (0.08, 0.10, 0.12)


def level(book, earnings, payout, shares, rate, days):
    numbers(book, earnings, payout, shares, rate)
    check(
        min(book, shares, rate, earnings) > 0 and 0 <= payout <= earnings,
        "unsupported level stream",
    )
    check(type(days) is int and 0 <= days < 365, "invalid bridge")
    kernel = project(book, [(earnings, payout)], rate, growth=0)
    charge = book * rate
    residual = earnings - charge
    value = book + residual / rate
    check(max(abs(value - kernel.value), abs(value - earnings / rate)) < 0.01, "anchor identity")
    total = dict(
        book=book,
        earnings=earnings,
        charge=charge,
        residual=residual,
        capitalized=residual / rate,
        anchor=value,
        crosscheck=earnings / rate,
        closing=kernel.years[0].closing,
    )
    per_share = {k: v / shares for k, v in total.items()}
    factor = (1 + rate) ** (days / 365)
    return dict(
        rate=rate,
        total=total,
        per_share=per_share,
        factor=factor,
        timing=per_share["anchor"] * (factor - 1),
        dated=per_share["anchor"] * factor,
    )


def freeze(report, policy):
    check(
        policy["version"] == "level-residual-1"
        and policy["assumed"] is True
        and policy["reason"].strip()
        and policy["accession"] == report["profile"]["quarter"]
        and policy["cutoff"] == report["cutoff"],
        "unconfirmed persistence",
    )
    f = report["forecast"]
    data = report["interim"]
    days = data["day_count"]

    def calculate(earnings):
        return [
            level(f["opening"], earnings, f["payout"], f["shares"], rate, days) for rate in RATES
        ]

    rows = calculate(f["earnings"])
    stress = {
        name: [v["dated"] for v in calculate(earnings)]
        for name, earnings in f["alternatives"].items()
    }
    return dict(
        at=data["quarter"]["end"],
        decision=report["cutoff"],
        policy=policy,
        days=days,
        shares=f["shares"],
        rows=rows,
        sensitivity=stress,
        basis="End-of-quarter common proxy and raw shares. One forward residual, then level dollars forever. New funds earn the hurdle. September declaration already removed. Carry ACT/365 without deducting the payment again.",
    )
