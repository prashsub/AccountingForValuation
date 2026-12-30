"""Price-independent annual screens and a separate optional comparison."""

import math
import re
from collections import Counter
from fractions import Fraction

from .anchor import RATES
from .index_sources import day
from .model import implied, project

POLICY = "annual-screen-2"


def specialist(item):
    return item["sector"] == "Financials" or bool(
        re.search("REIT|Multi-Sector Holdings", item["industry"], re.I)
    )


def screen(item, years):
    base = dict(**item, policy=POLICY, confidence="unavailable", benchmarks=[], reason=None)
    if not years:
        return dict(base, reason="no comparable annual filing")
    current = years[0]
    base.update({k: current[k] for k in ("accession", "filed", "end")})
    if item["classes"] != 1:
        return dict(base, reason="multiple indexed classes")
    if specialist(item):
        return dict(base, reason="specialist")
    if current["flags"]:
        return dict(base, reason=", ".join(current["flags"]))
    v = current["values"]
    eps = v.get("basic_eps")
    if eps is None:
        return dict(base, reason="basic EPS " + current["missing"].get("basic_eps", "missing"))
    if eps <= 0:
        return dict(base, reason="nonpositive EPS")
    if current["missing"].get("common_income") not in (None, "absent"):
        return dict(base, reason="common income conflict")
    if "common_income" in v and v["common_income"] <= 0:
        return dict(base, reason="inconsistent common income")
    base.update(eps=eps, confidence="limited")
    base["benchmarks"] = [dict(rate=r, capitalization=eps / r) for r in RATES]
    # This indication is not conditional on sales, cash flow or an equity roll-forward.
    shares = v.get("closing_shares")
    equity = v.get("parent_equity")
    if not shares or shares < 0 or int(shares) != shares:
        return dict(base, reason="closing shares unresolved")
    if not equity or equity <= 0:
        return dict(base, reason="nonpositive or uncertain parent equity")
    if current["senior_evidence"] or any(
        (k in v and v[k] != 0) or (k not in v and current["missing"].get(k) != "absent")
        for k in ("preferred", "preferred_shares", "preferred_issued_shares", "preferred_dividends")
    ):
        return dict(base, reason="senior claims need review")
    proof = next((k for k in ("preferred_shares", "preferred", "preferred_issued_shares")
                  if v.get(k) == 0), None)
    if proof is None:
        return dict(base, reason="no affirmative preferred-equity evidence")
    if current["missing"].get("basic_shares") not in (None, "absent"):
        return dict(base, reason="conflicting share basis")
    if "basic_shares" in v and not 0.5 < v["basic_shares"] / shares < 2:
        return dict(base, reason="possible change of share basis")
    book = equity / shares
    base.update(book_proxy=book, parent_equity=equity, confidence="moderate",
                shares=shares, preferred_source=proof)
    for point in base["benchmarks"]:
        rate = point["rate"]
        # The distribution convention does not change a one-period level residual stream.
        p = project(book, [(eps, eps)], rate)
        point.update(residual=p.years[0].residual, anchor=p.value)
        if not math.isclose(p.value, point["capitalization"], rel_tol=1e-10, abs_tol=1e-8):
            raise ValueError("anchor identity failed")
    return base


def compare(result, quote, cutoff):
    """Never change the frozen screen. A supplied close needs a separate dated basis review."""
    if result.get("book_proxy") is None:
        return dict(reason="common book unavailable")
    if not quote:
        return dict(reason="no compatible quote")
    if any(result[k] != quote.get(k) for k in ("symbol", "cik", "accession")):
        return dict(reason="different issuer, listing or filing")
    if not (
        quote.get("basis") == "raw USD"
        and quote.get("same_claim") is True
        and quote.get("split_checked") is True
        and quote.get("events_checked") is True
        and quote.get("permitted") is True
        and isinstance(quote.get("source"), str) and quote["source"].strip()
    ):
        return dict(reason="unconfirmed claim, events, split basis or price rights")
    try:
        session = day(quote["session"])
        price = quote["close"]
        if type(price) not in (int, float) or not math.isfinite(price) or price <= 0:
            raise ValueError
        if session.weekday() >= 5 or not day(result["filed"]) < session <= cutoff:
            raise ValueError
    except (KeyError, ValueError, TypeError):
        return dict(reason="invalid date or raw close")
    eps, book = result["eps"], result["book_proxy"]
    points = []
    for point in result["benchmarks"]:
        r = point["rate"]
        premium = price - point["anchor"]
        row = dict(rate=r, premium=premium, fraction=premium / price)
        points.append(row)
        try:
            # Users attest absolute error bounds in USD/share for the two inputs.
            b, e = quote.get("book_error"), quote.get("eps_error")
            if not all(type(x) in (float, int) and math.isfinite(x) and x >= 0 for x in (b, e)):
                raise ValueError("missing precision bounds")
            # Form both comparisons from the original units, before float cancellation.
            p, rate, eb, ee, earnings, equity, shares = (
                Fraction(str(x)) for x in (price, r, b, e, eps, result["parent_equity"], result["shares"])
            )
            basis = equity / shares
            if abs(p - basis) <= eb + Fraction(1, 200) or abs(earnings - rate * basis) <= ee + rate * eb:
                raise ValueError("indeterminate at supplied precision")
            growth = implied(project(book, [(eps, eps)], r), price)
            if abs(book + point["residual"] / (r - growth) - price) > 0.01:
                raise ValueError("failed repricing")
            row["implied_residual_growth"] = growth
        except ValueError as exc:
            row["reason"] = str(exc)
    return dict(session=quote["session"], raw_close=price, source=quote["source"],
                book_age_days=(session - day(result["end"])).days, points=points)


def usable(years):
    """Five consecutive fiscal periods with the minimum EPS, income and balance evidence."""
    if len(years) != 5:
        return False
    for i, yr in enumerate(years):
        # Earlier years are historical by design. Split flags preclude per-share
        # comparisons but do not erase the historical reported observations.
        if set(yr["flags"]) - ({"stale", "subsequent split"} if i else set()):
            return False
        if not yr["start"] or not {"assets", "net_income", "parent_equity", "basic_eps"} <= yr["values"].keys():
            return False
        if i and (day(years[i - 1]["start"]) - day(yr["end"])).days != 1:
            return False
    return True


def score(rows, records):
    unique = {r["cik"]: r for r in rows}
    return dict(
        listings=len(rows), companies=len(unique),
        with_filing=sum(bool(x["years"]) for x in records.values()),
        current_annual=sum(bool(x["years"] and x["years"][0]["start"]) for x in records.values()),
        five_periods=sum(sum(bool(y["start"]) for y in x["years"]) == 5 for x in records.values()),
        five_years=sum(usable(x["years"]) for x in records.values()),
        earnings_screens=sum(bool(x["benchmarks"]) for x in unique.values()),
        book_screens=sum("book_proxy" in x for x in unique.values()),
        valid_growth_10=sum(
            any(p["rate"] == 0.10 and "implied_residual_growth" in p
                for p in x.get("market", {}).get("points", []))
            for x in unique.values()
        ),
        reasons=dict(Counter(r["reason"] for r in unique.values() if r["reason"])),
    )
