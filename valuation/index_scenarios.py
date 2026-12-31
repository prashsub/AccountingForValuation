"""Opt-in sensitivities around the flat residual earnings benchmark, in USD per share."""
from dataclasses import asdict, dataclass
from statistics import median

from . import index_sustainability as history
from .index_claims import require


@dataclass(frozen=True)
class Policy:
    years: int = 5
    cap: float = .05
    margin: float = .20

    def __post_init__(self):
        require(type(self.years) is int and 2 <= self.years <= 10
                and 0 <= self.cap < .08 and 0 <= self.margin < 1, "invalid scenario assumptions")


def values(book, eps, rate, years, growth):
    """First residual is fixed. A flat perpetuity begins after the last explicit year."""
    residual = eps - rate * book
    flat = eps / rate
    fade = bounded = None
    if residual > 0:
        fade = book + sum(residual * (1 - i / years) / (1 + rate)**(i + 1)
                          for i in range(years))
        if growth is not None:
            require(0 <= growth < rate, "unsupported growth scenario")
            if growth == 0:
                return dict(flat=flat, fade=fade, bounded=flat)
            flows = [residual * (1 + growth)**i for i in range(years)]
            bounded = book + sum(x / (1 + rate)**i for i, x in enumerate(flows, 1))
            bounded += flows[-1] / rate / (1 + rate)**years
    return dict(flat=flat, fade=fade, bounded=bounded)


def annual_history(years, financial):
    if not history.index_model.usable(years):
        return [], {}
    ordered = list(reversed(years))
    annual = [history.annual_row(y, ordered[i-1] if i else None, {}, financial)
              for i, y in enumerate(ordered)]
    metrics = history.fundamentals(annual, financial)
    change = metrics["parent_equity_change"]
    incremental = (annual[-1]["net_income"] - annual[0]["net_income"]) / change if change > 0 else None
    summary = {k: metrics[k] for k in (
        "latest_roe", "median_roe", "observed_retention", "cash_status", "cash_conversion",
        "five_year_dividends", "five_year_income", "five_year_capex", "cash_after_capex")}
    if summary["cash_status"] != "available":
        summary["cash_conversion"] = None
    summary["incremental_return_proxy"] = incremental
    return annual, summary


def support(annual, n, cap, implied):
    """Compare annual per-share evidence directionally, never extend a sign crossing."""
    if (not annual or any(h["senior"] or h["parent_equity"] <= 0
                          or "subsequent split" in h["filing_flags"] for h in annual)
            or any(not h["share_scale_ok"] for h in annual)
            or any(not .75 < b["basic_shares"]/a["basic_shares"] < 1.25
                   for a, b in zip(annual, annual[1:]))):
        return {}
    series = [h[f"residual_per_share_{n}"] for h in annual[1:]]
    if any(x is None or x <= 0 for x in series):
        return {}
    changes = [b/a - 1 for a, b in zip(series, series[1:])]
    compound = (series[-1] / series[0])**(1/3) - 1
    pace = min(compound, median(changes))
    return dict(historical_growth=compound, median_growth=median(changes),
                increases=sum(x > 0 for x in changes), bounded_rate=min(cap, max(0, pace)),
                history_test=None if implied is None else
                "above observed pace" if implied > pace else "within observed pace")


def scenario(row, annual, metrics, n, policy):
    rate = n / 100
    b, eps, price = row.get("book_per_share"), row.get("eps"), row.get("close")
    anchor = row[f"anchor_{n}"]
    limit = (row["earnings_hold"] or row["book_hold"] or
             ("conditional ceiling" if row.get("interval_basis") else
              "historical exception" if row["quality"] == "historical exception" else
              "nonpositive residual" if anchor is not None and eps <= rate*b else ""))
    data = dict(cik=row["cik"], symbol=row["symbol"], as_of=row["as_of"], hurdle=n,
                price_session=row["price_session"], close=price, confidence=row["quality"],
                earnings_basis=row["earnings_basis"], eps=eps, book=b, scenario_hold=limit,
                implied_growth=row[f"growth_{n}"], growth_hold=row[f"hold_{n}"],
                premium_fraction=row[f"premium_fraction_{n}"], flat=row[f"capitalization_{n}"],
                **metrics, **asdict(policy))
    if anchor is not None and not limit:
        evidence = support(annual, n, policy.cap, data["implied_growth"])
        data.update(evidence)
        data.update(values(b, eps, rate, policy.years, evidence.get("bounded_rate")))
        data["bounded_hold"] = "" if evidence else "insufficient continuous positive residual history"
        data["range_low"] = data["fade"]
        data["range_high"] = data["bounded"] if evidence else data["flat"]
    if price:
        for k in ("fade", "flat", "bounded"):
            if data.get(k):
                data[k + "_margin"] = 1 - price / data[k]
    return data


def research(case):
    """Sort on a documented research tier and margins. No blended investment score."""
    if (case.get("fade_margin") is None or case["earnings_basis"] == "annual fallback"
            or case["flat_margin"] <= 0):
        return
    if case["fade_margin"] >= case["margin"]:
        return 1, "meets target after fade"
    if case["fade_margin"] >= 0:
        return 2, "below fade value, limited cushion"
    return 3, "below flat only, relies on persistence"


def analyze(inputs, rows, policy):
    scenarios, shortlist, history_rows = [], [], []
    for row in rows:
        if "REIT" in row["industry"].upper():
            continue
        cik = row["cik"]
        years = inputs[cik]["views"][row["as_of"]]["years"]
        annual, metrics = annual_history(years, row["sector"] == "Financials")
        for h in annual:
            history_rows.append(dict(cik=cik, as_of=row["as_of"], **{k: h[k] for k in (
                "start", "end", "accession", "filed", "roe", "parent_equity", "net_income",
                "basic_eps", "retention", "cash_conversion", "residual_per_share_8",
                "residual_per_share_10", "residual_per_share_12", "filing_flags", "senior")}))
        cases = {n: scenario(row, annual, metrics, n, policy) for n in history.RATES}
        scenarios.extend(cases.values())
        main = cases[10]
        tier = research(main)
        if tier:
            shortlist.append(dict(tier=tier[0], reason=tier[1], company=row["company"],
                                  sector=row["sector"], flat_margin_8=cases[8].get("flat_margin"),
                                  flat_margin_12=cases[12].get("flat_margin"),
                                  fade_margin_12=cases[12].get("fade_margin"), **main))
    mixed = len({case["price_session"] for case in shortlist}) > 1
    shortlist.sort(key=lambda r: (r["tier"], -r["fade_margin"], -r["flat_margin"], r["cik"]))
    return scenarios, [dict(rank=i, mixed_dates=mixed, **r) for i, r in enumerate(shortlist, 1)], history_rows
