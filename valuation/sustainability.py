"""Point-in-time annual tests. The common proxy is indicative throughout."""

from datetime import date, timedelta
from pathlib import Path

from .annual_checks import load_exports
from .bundles import check
from .operating_history import STOCK, original, select_cell

PROCEEDS = "ProceedsFromIssuanceOfCommonStock"
ACQUIRED = "GoodwillAcquiredDuringPeriod"


def transition(points, rate):
    residuals = [e - rate * b for e, b in points]
    n = len(points) - 1
    increase = points[-1][1] - points[0][1]
    return dict(
        first=residuals[0],
        last=residuals[-1],
        growth=(residuals[-1] / residuals[0]) ** (1 / n) - 1 if n and min(residuals) > 0 else None,
        incremental=(points[-1][0] - points[0][0]) / increase if increase > 0 else None,
    )


def window(years, n, rate):
    if len(years) <= n:
        return dict(years=n, missing=n + 1 - len(years))
    seq = years[-n - 1 :]
    a, z = seq[0], seq[-1]
    return dict(
        years=n,
        start=a["end"],
        end=z["end"],
        comparative=a["comparative"],
        reported=transition([(y["income"], y["opening"]) for y in seq], rate),
        common_basis=transition([(y["owner"], y["opening"]) for y in seq], rate),
        share_change=z["shares"] / a["shares"] - 1,
        net_cash=sum(y["net_cash"] for y in seq[1:]),
        funding_years=sum(y["net_cash"] >= 0 for y in seq[1:]),
    )


def metric(row, gaap, f, comparative):
    v = row["values"]
    doc = row["source"]

    def cell(tag, start=row["start"], source=doc):
        return select_cell(gaap[tag]["units"]["USD"], source, start)

    prior = (date.fromisoformat(row["start"]) - timedelta(days=1)).isoformat()
    opening = cell(STOCK["book"], None, dict(doc, end=prior))
    sales = v["sales"]
    check(min(opening, v["assets"], sales) > 0, "positive common proxy and activity")
    proceeds = cell(PROCEEDS)
    payout = v["purchases"] + v["paid"] - proceeds
    earnings = (v["operating"] + f["carry"]) * (1 - f["tax"]) + sales * f["replacement"] / f[
        "sales"
    ]
    return dict(
        start=row["start"],
        end=doc["end"],
        acc=doc["acc"],
        available=doc["available"],
        comparative=comparative,
        opening=opening,
        book=v["book"],
        shares=v["shares"],
        income=v["income"],
        owner=earnings,
        roe=v["income"] / opening,
        margin=v["operating"] / sales,
        turnover=sales / v["assets"],
        intensity=v["plant"] / sales,
        capex=v["cash_capex"] / sales,
        debt=(v["debt"] + v["current"]) / v["book"],
        goodwill_added=cell(ACQUIRED),
        proceeds=proceeds,
        payout=payout,
        net_cash=v["cash_flow"] - v["cash_capex"] - payout,
    )


def assess(cfg, r):
    h = r["history"]
    f = r["forecast"]
    exports = load_exports([[Path(cfg[k]) for k in ("facts", "submissions")]])
    facts, _, hashes = exports[r["profile"]["issuer"]]
    check(hashes == h["exports"], "vintage")
    gaap = facts["facts"]["us-gaap"]
    rows = h["rows"]
    years = [metric(y, gaap, f, False) for y in rows]
    extra = None
    if len(years) <= 10:
        # A comparative is usable only at the later filing's availability.
        first = rows[0]
        end = (date.fromisoformat(first["start"]) - timedelta(days=1)).isoformat()
        try:
            comp = original(gaap, dict(first["source"], end=end))
            prior = metric(comp, gaap, f, True)
            check(prior["book"] == years[0]["opening"], "comparative equity")
            extra = dict(
                filing_end=first["source"]["end"],
                values=comp["values"],
                pretax_role=comp["pretax_role"],
            )
            years.insert(0, prior)
        except (KeyError, ValueError, TypeError):
            pass
    for prev, y in zip(years, years[1:]):
        check(prev["book"] == y["opening"], "changed prior equity")
    t = r["interim"]["trailing"]
    roll = r["interim"]["roll"]
    rates = []
    for a in r["anchors"]["rows"]:
        rate = a["rate"]
        rates.append(
            dict(
                rate=rate,
                windows=[window(years, n, rate) for n in (3, 5, 10)],
                latest=window(years, 1, rate),
                trailing_reported=t["income"] - rate * roll["opening"],
                trailing_common=f["earnings"] - rate * roll["opening"],
                forward=a["total"]["residual"],
                annual=[
                    dict(
                        end=y["end"],
                        reported=y["income"] - rate * y["opening"],
                        common_basis=y["owner"] - rate * y["opening"],
                    )
                    for y in years
                ],
            )
        )
    return dict(
        version="annual-challenge-1",
        years=years,
        rates=rates,
        comparative=extra,
        roles=dict(proceeds=PROCEEDS, goodwill_added=ACQUIRED),
        trailing_capex=t["cash_capex"] / t["sales"],
        trailing_margin=t["operating"] / t["sales"],
        trailing_net_cash=t["cash_flow"] - t["cash_capex"] - roll["cash_distributions"],
        basis="Apply this cutoff's carry, tax and replacement per sales to prior operating results. Retrospective sensitivity only. Original income includes financing and investment effects. Both use opening parent book.",
    )


def interpret(r):
    c = r["challenge"]
    annual = c["years"]
    z = annual[-1]
    peak = max(annual, key=lambda y: y["goodwill_added"])
    a = c["rates"][1]
    first = annual[-4]
    t = r["interim"]["quarter"]["end"]
    sources = f"{first['end']} to {z['end']} fiscal statements and {t} interim roll"
    w = a["windows"][0]["common_basis"]
    points = {}
    if "market" in r:
        x = r["market"]["rows"][1]
        if "growth" in x:
            points["Price test"] = (
                f"At {x['rate']:.0%}, the ${x['dated']:.2f} anchor leaves a signed gap of ${x['gap']:+.2f} ({x['gap_fraction']:+.1%} of price). That requires {x['growth']:.2%} annual growth in residual earnings forever under this rule."
            )
        v = next((v for v in x.get("funding", []) if v["incremental"] == 0.2), {})
        if (
            v.get("required_return") is not None
            and w["incremental"] is not None
            and w["growth"] is not None
        ):
            met = w["growth"] >= x["growth"] and w["incremental"] >= v["required_return"]
            f = r["forecast"]
            margin = (v["next_earnings"] - f["replacement"]) / (1 - f["tax"]) / f["sales"] - f[
                "carry"
            ] / f["sales"]
            points["Evidence test"] = (
                f"{'Three-year results support the initial requirement' if met else 'Three-year results fall short on at least one measure'}. Three-year recast residual growth was {w['growth']:.2%}. The incremental earnings proxy was {w['incremental']:.2%} against {v['required_return']:.2%} needed if all forecast retention is invested. At an assumed 20% return the first investment would be USD {v['investment'] / 1e9:.2f}bn. Holding sales, carry, tax and replacement fixed would require {margin:.1%} operating margin in year two versus {c['trailing_margin']:.1%} trailing. These are conditional requirements."
            )
    points["Business evidence"] = (
        f"{sources}. Operating margin moved from {first['margin']:.1%} to {z['margin']:.1%}, sales per ending asset dollar from {first['turnover']:.2f} to {z['turnover']:.2f} and cash capital spending from {first['capex']:.1%} to {z['capex']:.1%} of sales. Trailing spending reached {c['trailing_capex']:.1%}. Operating cash after that spending and net share and dividend payments was USD {c['trailing_net_cash'] / 1e9:+.2f}bn before acquisitions and debt service. This cash measure differs from retained book earnings."
    )
    cloud = r["history"].get("cloud")
    if cloud:
        points["Demand and cost"] = (
            f"{z['end']} annual MD&A. Cloud revenue grew {cloud['growth']:.0%} while its gross margin fell to {cloud['gross_margin']:.0%}. Demand supports expansion. Pressure on unit economics challenges extrapolation. Segment economics can differ from consolidated margins."
        )
    points["Capital charge"] = (
        f"At {a['rate']:.0%}, residuals on the September trailing period were USD {a['trailing_reported'] / 1e9:.2f}bn reported and {a['trailing_common'] / 1e9:.2f}bn recast. Holding recast earnings level on the newer book gives USD {a['forward'] / 1e9:.2f}bn forward. A larger book needs higher earnings just to preserve the excess."
    )
    points["Comparability"] = (
        f"Acquired goodwill reached USD {peak['goodwill_added'] / 1e9:.2f}bn in the year ended {peak['end']} ({peak['acc']}). Purchased profits and investment gains can inflate apparent returns. Share changes and borrowing alter equity even without operating investment. At {t} the signed after-tax Q1 investment exclusion is USD {r['adjustment']['quarter']['values'][0][1] / 1e9:+.3f}bn. See the separate trailing sensitivity and its limits."
    )
    points["What would change the assessment"] = (
        "Near-term funding and sustained growth are separate questions. The record cannot establish indefinite excess returns. Look for incremental operating profit on the larger asset base, stable unit margins and cash coverage of spending and distributions. Lower utilization, rising depreciation or debt-funded payouts would weaken the case. Organic returns, future competition and exact investment lags remain uncertain."
    )
    return points
