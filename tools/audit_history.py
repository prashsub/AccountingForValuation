"""Independent spreadsheet-style tie-out. Standard library only, no valuation imports."""

import json
import sys
from datetime import date
from decimal import Decimal as D
from decimal import getcontext
from pathlib import Path

if not __debug__:
    raise RuntimeError("Audit requires assertions enabled")
getcontext().prec = 42
M = D(1000000)


def eq(x, y, tol=D("1e-9")):
    assert abs(x - y) <= tol, (x, y)


def check(row):
    q = row["quarter"]
    a = row["annual"][-1]
    study = row["inputs"]["study"]
    s = D(q["shares"]) / M
    gross = (D(a["income"]) + q["income"] - row["ttm"]["prior_ytd"]["val"]) / M
    fy, qt = [x["statement"] for x in row["checks"]]
    if study["basis"] == "management":
        adjustments = [
            fy["management_net"] - fy["net"],
            qt["management_net"] - qt["net"],
            qt["prior_net"] - qt["prior_management_net"],
        ]
    else:
        net = 1 - study["tax_rate"]
        adjustments = [
            -study["tax_benefit"],
            -study["refunds"] * net,
            -sum(study["interest_loss"]) * net / 2,
        ]
    total = gross + sum(adjustments)
    e = total / s
    days = (date.fromisoformat(row["cutoff"]) - date.fromisoformat(q["end"])).days
    stub = e * days / 365
    opening = D(q["book"]) / q["shares"] + stub + study["pending"]
    d = q["ordinary_dps"] * 4
    P = row["quote"]["close"]
    f = row["research"]["forecast"]
    r = row["policy"]["rates"][1]
    assert (
        row["quote"]["currency"] == "USD"
        and row["quote"]["basis"] == "raw"
        and row["quote"]["date"] == row["cutoff"]
        and row["inputs"]["issuer"]["class"] == "common"
    )
    assert a["available"] <= q["available"] <= row["cutoff"] and r == D(".10")
    assert a["acc"] == study["annual"] and q["acc"] == study["interim"]
    assert row["projection"]["growth"] == 0
    for item, statement in ((a, fy), (q, qt)):
        assert item["assets"] == item["liabilities"] + item["book"]
        eq(
            statement["opening"] + statement["net"] + sum(statement["movements"].values()),
            D(item["book"]) / M,
        )
        eq(D(item["net"]) / item["diluted"], statement["eps"], D("0.005"))
    assert f["e1"] == f["e2"] and f["d1"] == f["d2"] and len(row["projection"]["years"]) == 2
    eq(f["book"], opening)
    eq(f["e1"], e)
    eq(f["d1"], d)
    years = []
    book = opening
    for year in (1, 2):
        charge = r * book
        re = e - charge
        df = (1 + r) ** -year
        closing = book + e - d
        years.append(
            dict(
                year=year,
                opening=book,
                earnings=e,
                aggregate_m=total,
                payout=d,
                other=0,
                closing=closing,
                charge=charge,
                residual=re,
                df=df,
                pv=re * df,
            )
        )
        for k in ("opening", "earnings", "payout", "closing", "residual", "pv"):
            eq(years[-1][k], row["projection"]["years"][year - 1][k])
        book = closing
    expiry = opening + sum(x["pv"] for x in years)
    tail = years[1]["residual"] / r / (1 + r) ** 2
    eq(tail, row["projection"]["pv_tail"])
    value = expiry + tail
    gaap = (10 * gross / s + d) / D("1.1")
    eq(value, (10 * e + d) / D("1.1"))
    eq(value, row["projection"]["value"])
    eq(gaap, row["research"]["gaap_value"])
    eq(expiry, row["expiry_projection"]["value"])
    assert row["expiry_projection"]["growth"] is None

    def price(k, g):
        assert k > g
        return (
            opening
            + (e - k * opening) / (1 + k)
            + (e - k * years[0]["closing"]) / ((1 + k) * (k - g))
        )

    def growth(k):
        return k - (e - k * years[0]["closing"]) / ((1 + k) * (P - opening) - (e - k * opening))

    g = growth(r)
    eq(g, row["growth"])
    implied = ((P - d) ** 2 + 4 * P * e).sqrt() / (2 * P) - (P - d) / (2 * P)
    eq(implied, row["flat_return"])
    rep = price(r, row["growth"])
    ret = price(row["flat_return"], 0)
    eq(rep, P, D(".01"))
    eq(ret, P, D(".01"))
    rounded = g.quantize(D("0.0001"))
    fade = expiry + sum(
        years[1]["residual"] * D(n) / 5 / (1 + r) ** i
        for i, n in enumerate((5, 5, 5, 4, 3, 2, 1, 0), 3)
    )
    if "bridge" in row:
        eq(fade, row["bridge"]["fade"]["value"])
        for i, x in enumerate(row["bridge"]["steps"][:3]):
            eq(x["amount"], adjustments[i])
        eq(row["bridge"]["restored"]["value"], gaap)
        assert row["bridge"]["restored"] == row["bridge"]["reported"]
        income = gross
        for x in row["bridge"]["steps"]:
            eq(income, x["before"]["net"])
            income += x["amount"]
            eq(income, x["after"]["net"])
            eq((10 * income / s + d) / D("1.1"), x["after"]["value"])
        eq(income, gross)
    return dict(
        issuer=row["security"],
        annual=a["acc"],
        annual_available=a["available"],
        quarter=q["acc"],
        quarter_available=q["available"],
        cutoff=row["cutoff"],
        book_date=q["end"],
        claim="common",
        basis="raw USD",
        quote=row["quote"],
        close=P,
        shares_m=s,
        diluted_m=D(q["diluted"]) / M,
        reported_m=gross,
        adjustments_m=adjustments,
        normalized_m=total,
        days=days,
        stub=stub,
        pending=study["pending"],
        book_per_share=D(q["book"]) / q["shares"],
        years=years,
        policy="flat excess earnings from year three",
        hurdle=r,
        expiry=expiry,
        flat_tail_pv=tail,
        value=value,
        gaap=gaap,
        g=g,
        implied_return_g0=implied,
        reprice_exported_g=rep,
        error=rep - P,
        reprice_exported_r=ret,
        display_g=rounded,
        rounded_price=price(r, rounded),
        rounded_error=price(r, rounded) - P,
        fade=fade,
        sensitivity=[
            dict(hurdle=k, g=growth(k), price_fixed_g=price(k, g), value_flat=price(k, 0))
            for k in [D(".0975"), r, D(".1025")]
        ],
    )


def show(x):
    lines = [
        f"## {x['issuer']} · {x['cutoff']} · {x['basis']} {x['close']}",
        f"Annual {x['annual']} eligible {x['annual_available']}. Quarter {x['quarter']} eligible {x['quarter_available']}. Common stock, {x['shares_m']}m closing shares. Diluted average {x['diluted_m']}m only for EPS checks.",
        f"Book at {x['book_date']} of {x['book_per_share']:.6f} + {x['days']}/365 of annual scenario earnings ({x['stub']:.6f}) + dividend right {x['pending']} = {x['years'][0]['opening']:.6f}. Common earnings each year {x['normalized_m']:,}m USD. Annual payouts at year end. Other equity changes zero.",
        "| Year | Opening | Earnings | Net paid | Other | Closing | Charge | Residual | Discount | PV |\n|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    lines += [
        "| "
        + str(y["year"])
        + " | "
        + " | ".join(
            f"{y[k]:.6f}"
            for k in (
                "opening",
                "earnings",
                "payout",
                "other",
                "closing",
                "charge",
                "residual",
                "df",
                "pv",
            )
        )
        + " |"
        for y in x["years"]
    ]
    return (
        "\n\n".join(lines[:3])
        + "\n\n"
        + "\n".join(lines[3:])
        + f"""

At 10%, expiry {x["expiry"]:.6f} plus PV of flat residuals after year two {x["flat_tail_pv"]:.6f} gives **{x["value"]:.6f}**. Repeating reported earnings at the same anchor gives {x["gaap"]:.6f}. Finite fade gives {x["fade"]:.6f}.

Both inversions hold the normalized two-year forecasts, estimated opening book and payouts fixed. Solving for growth at 10% gives {x["g"]:.9%} and reprices the close at {x["reprice_exported_g"]:.9f}. Rounding growth to {x["display_g"]:.2%} gives {x["rounded_price"]:.6f} ({x["rounded_error"]:+.6f}). Solving for return with flat residuals gives {x["implied_return_g0"]:.9%} and reprices to {x["reprice_exported_r"]:.9f}.

| Hurdle | Growth matching close | Value holding original implied growth | Flat value |
|---|---:|---:|---:|
"""
        + "\n".join(
            f"| {s['hurdle']:.2%} | {s['g']:.6%} | {s['price_fixed_g']:.2f} | {s['value_flat']:.2f} |"
            for s in x["sensitivity"]
        )
    )


folder = Path(sys.argv[1])
rows = json.loads((folder / "watchlist.json").read_text(encoding="utf8"), parse_float=D)
assert (
    len(rows) == 3
    and rows[2]["status"] == "Separate method required"
    and "projection" not in rows[2]
)
results = [check(r) for r in rows[:2]]
(folder / "independent.json").write_text(
    json.dumps(results, default=str, indent=2), encoding="utf8"
)
(folder / "calculations.md").write_text(
    "# Independent historical calculations\n\nUSD per share unless indicated. Decimal arithmetic from the exported observations. Full precision in independent.json.\n\n"
    + "\n\n".join(map(show, results))
    + """

The flat benchmark reduces to (E/r + d)/(1+r). With forecast residuals R1 and R2, g = r − R2 / ((1+r)(P−B) − R1). Repricing uses B + R1/(1+r) + R2/((1+r)(r−g)). Charges change with each hurdle. A small r−g makes the continuation particularly sensitive. Expiry has no growth parameter.

Fade holds year-two residual income constant for years 3–5 then reduces it to 80%, 60%, 40%, 20% and zero in years 6–10. Distribute all earnings from year 3, keeping equity constant. Capital thereafter earns only its charge. This is an illustrative comparison outside the existing limited flat and expiry grid. Neither path is an investment verdict.
""",
    encoding="utf8",
)
for x in results:
    print(x["issuer"], x["value"], x["gaap"], x["error"], x["rounded_error"], x["fade"])
