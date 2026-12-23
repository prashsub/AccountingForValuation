"""Opening balances, annual after-tax flows, positive obligations and costs."""

from math import isclose

from .model import numbers, per_share, project


def operations(
    oa,
    ol,
    debt,
    financial_assets,
    common,
    revenue,
    oi,
    nfe,
    hurdle,
    *,
    other=0.0,
    other_income=0.0,
    tolerance=0.0,
):
    numbers(
        oa,
        ol,
        debt,
        financial_assets,
        common,
        revenue,
        oi,
        nfe,
        hurdle,
        other,
        other_income,
        tolerance,
    )
    noa, nfo = oa - ol, debt - financial_assets
    if (
        min(oa, ol, debt, financial_assets, other, tolerance) < 0
        or min(noa, common, revenue, hurdle) <= 0
    ):
        raise ValueError("check operating capital, claim signs and sales")
    if not isclose(noa, common + nfo + other, abs_tol=tolerance, rel_tol=1e-12):
        raise ValueError("NOA financing bridge failed")
    rnoa, lev = oi / noa, nfo / common
    cost = nfe / nfo if nfo else None
    roe = (oi - nfe - other_income) / common
    spread_effect = lev * rnoa - nfe / common
    return dict(
        noa=noa,
        nfo=nfo,
        rnoa=rnoa,
        margin=oi / revenue,
        turnover=revenue / noa,
        borrowing_cost=cost,
        leverage=lev,
        roe=roe,
        financing_effect=spread_effect,
        other_effect=(rnoa * other - other_income) / common,
        residual=oi - hurdle * noa,
    )


def bridge(value, debt, assets, shares, other=0.0):
    numbers(value, debt, assets, other)
    if min(debt, assets, other) < 0:
        raise ValueError("supply positive claim magnitudes")
    return per_share(value - (debt - assets) - other, shares)


def operating_value(noa, path, hurdle, **tail):
    """(After-tax operating profit, net investment) -> residual and matched FCFF values."""
    return project(noa, [(oi, oi - invest) for oi, invest in path], hurdle, **tail)


def roll_forward(opening, income, oci, dividends, issues, buybacks, direct, closing, tolerance):
    numbers(opening, income, oci, dividends, issues, buybacks, direct, closing, tolerance)
    if min(dividends, issues, buybacks, tolerance) < 0:
        raise ValueError("check distribution and issuance signs")
    delta = opening + income + oci - dividends + issues - buybacks + direct - closing
    if abs(delta) > tolerance:
        raise ValueError("unreconciled common book changes")
    return delta
