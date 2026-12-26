"""Explicit, price-free cost of replacing plan shares using disclosed vesting economics."""

from datetime import date
from statistics import median

from .anchor import freeze
from .component_bridge import SLOTS
from .earnings_power import one_year
from .financial_store import require


def plan_estimate(r, d):
    a = r["recovery"]
    p = a["periods"]
    t = a["trailing"]
    at = r["cutoff"]
    end = date.fromisoformat(a["balance_date"])
    cal = [p[k]["values"] for k in SLOTS[:3]]
    v = cal[-1]
    live = p["current"]["values"]
    annual = a["common_rolls"]["annual"]
    first_end = end.replace(year=end.year + 1)
    terms = d["parameters"]
    require(
        not a["issues"]
        and not a["missing"]
        and not a["conflicts"]
        and not a["limitations"]
        and d["evidence"] == [p[k]["mapping"] for k in SLOTS] + sorted(a["events"])
        and d["reason"].strip()
        and terms
        == dict(
            period=end.isoformat(),
            replacement="vested unit cost",
            tax="signed pool",
            carry="median",
            payout="no-cash-dividends",
            entitlement="unchanged",
            debt="gross coupon",
        )
        and all(not any(v["residuals"].values()) for v in a["common_rolls"].values()),
        "review plan economics",
    )
    require(
        a["events"] and all(x["items"] in ("2.02,9.01", "8.01,9.01") for x in a["events"].values()),
        "new event",
    )
    debt = []
    for key, x in a["events"].items():
        if x["items"] == "8.01,9.01":
            require(
                x.get("notes") and end < date.fromisoformat(x["end"]) <= date.fromisoformat(at),
                "verify note sale",
            )
            for amount, rate, maturity in x["notes"]:
                require(amount > 0 and 0 < rate < 1 and maturity > first_end.year, "check terms")
                days = (first_end - date.fromisoformat(x["end"])).days
                debt.append(
                    dict(
                        source=key,
                        principal=amount,
                        rate=rate,
                        days=days,
                        expense=amount * rate * days / 365,
                    )
                )
    require(
        debt
        and sum(x["pretax"] for x in cal) > 0
        and v["vested"] > 0
        and v["vested_value"] > 0
        and annual["net"] > 0
        and v["sales"] > 0
        and t["sales"] > 0,
        "calibration",
    )
    coupon = sum(x["expense"] for x in debt)
    tax = sum(x["tax"] for x in cal) / sum(x["pretax"] for x in cal)
    require(0 <= tax < 1, "tax pool")
    carry = median(x["pretax"] - x["operating"] for x in cal)
    investee = median(x["equity_method"] for x in cal)
    unit = v["vested_value"] / v["vested"]
    settlement = dict(
        net_credit=annual["plan_credit"],
        replacement=unit * annual["net"],
        sales=v["sales"],
        carry=carry - coupon,
        annual_vesting_price=unit,
        normalized_carry=carry,
        after_tax_investee=investee,
        notes=debt,
    )
    f = one_year(
        t,
        live,
        settlement,
        tax,
        0,
        end.isoformat(),
        payout_policy="no-cash-dividends",
        after_tax_investee=investee,
    )
    require(
        abs(
            f["reported"]
            + f["carry_change"]
            + f["tax_change"]
            + f["investee_change"]
            + f["replacement"]
            - f["earnings"]
        )
        < 0.01,
        "forward income bridge",
    )
    f["method"] = (
        "Hold trailing sales and operating income for a year. Use median annual nonoperating income, signed pooled tax including losses and separate median after-tax investee results. Charge new debt coupons ACT/365 without any proceeds return. Assume no cash dividends. Replace annual net plan deliveries at the disclosed average vesting value, offset by the direct plan credit. Scale the net adjustment by sales."
    )
    f["alternatives"]["Before new interest"] = f["earnings"] + coupon * (1 - tax)
    f["alternatives"]["Keep recorded compensation"] = f["normalized"]
    f["cash_before_financing"] = t["cash_flow"] - t["cash_capex"]
    f["cash_after_replacement"] = (
        f["cash_before_financing"] - settlement["replacement"] * t["sales"] / v["sales"]
    )
    quarter = p["current"]["source"]["acc"]
    r.update(
        forecast=f,
        status="indicative",
        entitlement=dict(basis="unchanged", period=end.isoformat()),
        interim=dict(
            quarter=dict(end=end.isoformat()), day_count=(date.fromisoformat(at) - end).days
        ),
        profile=dict(
            issuer=r["issuer"],
            security=d["security"],
            quarter=quarter,
            accession=p["annual"]["source"]["acc"],
        ),
    )
    r["warnings"] = [
        "The vesting cost is a conditional replacement proxy. No actual repurchase or future share price is assumed observed. Interim share movement is net only.",
        f"Trailing cash after productive asset spending is ${f['cash_before_financing'] / 1e9:.2f}bn. After hypothetical gross replacement it would be ${f['cash_after_replacement'] / 1e9:+.2f}bn before incremental financing costs. A deficit requires financing, lower investment or dilution.",
        "Investment gains can reverse. Tax benefits may not recur. The coupon estimate ignores fees, discounts and income on proceeds. A level continuation perpetuates first-year economics.",
    ]
    r["anchors"] = freeze(
        r,
        dict(
            version="level-residual-1",
            assumed=True,
            accession=quarter,
            cutoff=at,
            reason=d["reason"],
        ),
    )
    r["anchors"]["basis"] = (
        "Quarter-end common book and actual outstanding shares, carried ACT/365 with unchanged distribution rights. First-year residual earnings continue in level dollars."
    )
