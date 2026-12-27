"""Opt-in one-year arithmetic on the reporting date. No cutoff carry or price input."""

from datetime import date
from decimal import Decimal
from statistics import median

from .anchor import RATES, level
from .annual_notes import EPS, measure
from .assistance import draft, signed
from .component_bridge import Period
from .earnings_power import one_year
from .edgar import duration
from .financial_store import issue, require
from .onboarding import operating_gap
from .retirement_columns import MODE
from .statement_views import gaap, same_units

VERSION = "retirement-period-1"
LIMIT = "Reporting date only. Verify intervening shares, dividend entitlement, awards and financing before a dated valuation."
PARAMETERS = dict(
    carry="median of three signed annual amounts",
    tax="signed pooled annual tax",
    operations="repeat trailing year",
    settlement="offset annual net delivery at retirement debit per share, scale bundle once by sales",
    payout="repeat trailing declarations",
    continuation="level residual and one-year expiry",
    equity="no recurring acquired awards, other direct changes or OCI drift",
)


def declarations(inv, period):
    """Read as-filed per-share declarations for the full span and latest quarter."""
    begin = period["start"]
    end = period["source"]["end"]
    days = (date.fromisoformat(end) - date.fromisoformat(begin)).days + 1
    require(
        duration(begin, end) == "annual" or (duration(begin, end) == "ytd" and days > 200),
        "annual or nine months required",
    )
    rates = {}
    keys = []
    for n in inv["rows"]:
        if gaap(n["concept"]) != "CommonStockDividendsPerShareDeclared":
            continue
        c = inv["contexts"][n["context"]]
        if c["scope"] != "undimensioned" or c["end"] != end or not c["start"]:
            continue
        if c["start"] != begin and duration(c["start"], end) != "quarter":
            continue
        require(
            not n["reason"] and not n["nil"] and same_units(inv["units"][n["unit"]], measure(EPS)),
            "dividend basis",
        )
        value = Decimal(n["value"])
        require(value > 0 and rates.setdefault(c["start"], value) == value, "dividend conflict")
        keys.append(n["key"])
    require(begin in rates and len(rates) <= 2, "confirm quarterly declarations")
    return dict(
        span=str(rates.pop(begin)),
        quarter=str(next(iter(rates.values()))) if rates else None,
        keys=keys,
    )


def stable_declarations(dividends):
    current = dividends["current"]
    require(current["quarter"] is not None, "confirm quarterly declarations")
    quarter = Decimal(current["quarter"])
    fourth = Decimal(dividends["annual"]["span"]) - Decimal(dividends["prior"]["span"])
    require(
        quarter > 0 and Decimal(current["span"]) == 3 * quarter and fourth == quarter,
        "changed dividend rate",
    )


def review_inputs(db, statement):
    a = statement["accounts"]
    at = statement["identity"]["cutoff"]
    gains = {}
    dividends = {}
    for k in ("annual", "prior", "current"):
        p = a["periods"][k]
        uid = statement["observations"][k]
        inv = db.get(uid, at)["data"]["value"]
        dividends[k] = dict(declarations(inv, p), observation=uid)
        reader = Period(p, inv)
        gain = reader.pick("gain", "GainLossOnInvestments")
        gains[k] = dict(amount=gain, observation=uid, refs=reader.sources["gain"])
    stable_declarations(dividends)
    require(
        all(e["items"].split(",") == ["2.02", "9.01"] for e in a["events"].values()),
        "review other events",
    )
    return dict(dividends=dividends, gains=gains)


def calculate(statement, evidence, decision):
    a = statement["accounts"]
    periods = a["periods"]
    years = [periods[k]["values"] for k in ("oldest", "previous", "annual")]
    v = a["trailing"]
    closing = periods["current"]["values"]
    rolls = a["common_rolls"]
    require(
        all(
            not any(rolls[k]["residuals"].values())
            and statement["shares"][k]["counts"]["state"] == "confirmed"
            and periods[k]["values"]["shares"] == statement["shares"][k]["counts"]["outstanding"]
            for k in ("annual", "prior", "current")
        ),
        "unverified common roll",
    )
    require(
        all(y["pretax"] > 0 and y["sales"] > 0 for y in years)
        and v["sales"] > 0
        and v["pretax"] - v["tax"] == v["income"]
        and v["declared"] > 0,
        "operating basis",
    )
    annual = rolls["annual"]
    scale = v["sales"] / years[-1]["sales"]
    carry = median(y["pretax"] - y["operating"] for y in years)
    tax = sum(y["tax"] for y in years) / sum(y["pretax"] for y in years)
    require(0 <= tax < 1 and v["operating"] + carry > 0, "tax basis")
    delivered = annual["delivered"] - annual["withheld"]
    unit = annual["retirement"] / annual["retired"]
    require(delivered >= 0 and unit > 0, "replacement basis")
    settlement = dict(
        sales=years[-1]["sales"],
        credit=annual["credit"],
        proceeds=annual["proceeds"],
        withheld=annual["withholding"],
        net_delivery=delivered,
        unit_cost=unit,
        replacement=delivered * unit,
        carry=carry,
    )
    f = one_year(v, closing, settlement, tax, v["declared"], a["balance_date"])
    gains = evidence["gains"]
    marks = gains["annual"]["amount"] + gains["current"]["amount"] - gains["prior"]["amount"]
    current = rolls["current"]
    latest = current["retirement"] / current["retired"]
    f["alternatives"]["Trailing pretax less investment gains at pooled tax"] = (
        v["pretax"] - marks
    ) * (1 - tax) + f["replacement"]
    f["alternatives"]["Latest interim retirement unit cost"] = (
        f["earnings"] + delivered * (unit - latest) * scale
    )
    interim_delivery = current["delivered"] - current["withheld"]
    f["alternatives"]["Annualized interim net delivery and unit cost"] = (
        f["earnings"] + settlement["replacement"] * scale - interim_delivery * latest * 4 / 3
    )
    for k in ("current", "prior"):
        y = periods[k]["values"]
        f["alternatives"][k.title() + " interim operating margin"] = (
            v["sales"] * y["operating"] / y["sales"] + carry
        ) * (1 - tax) + f["replacement"]
    rows = []
    for rate in RATES:
        basis = level(f["opening"], f["earnings"], f["payout"], f["shares"], rate, 0)
        total = basis["total"]
        rows.append(
            dict(
                rate=rate,
                charge=total["charge"],
                residual=total["residual"],
                level=basis["per_share"]["anchor"],
                expiry=(f["opening"] + total["residual"] / (1 + rate)) / f["shares"],
            )
        )
    cash = v["cash_flow"] - v["cash_capex"]
    needs = f["payout"] + scale * (
        settlement["replacement"] + annual["withholding"] - annual["proceeds"]
    )
    return dict(
        schema=VERSION,
        identity=statement["identity"],
        period=a["balance_date"],
        decision=decision,
        evidence=evidence,
        reported=v["income"],
        forecast=f,
        rows=rows,
        spending=needs,
        cash_before_financing=cash,
        headroom_before_commitments=cash - needs,
        limitation=LIMIT,
    )


def elected(form):
    return (
        set(form) == {"scope", "approved", "reason", "exclusions", "parameters", "hurdles"}
        and form["approved"] is True
        and form["parameters"] == PARAMETERS
        and form["hurdles"] == list(RATES)
        and all(isinstance(form[k], str) and form[k].strip() for k in ("reason", "exclusions"))
    )


def freeze(db, row, key, statement, classification):
    """Retain a reviewed, non-priceable report with an immutable financial parent."""
    require(
        not {"market", "quote", "price", "estimate", "forecast", "anchors"} & statement.keys(),
        "unexpected market or model input",
    )
    a = statement["accounts"]
    identity = statement["identity"]
    at = row["cutoff"]
    require(
        statement["status"] == "reconciled"
        and not statement["issues"]
        and a["presentation"] == MODE
        and identity["cutoff"] == at
        and identity["symbol"] == row["input"]
        and not operating_gap(identity["listing"], classification),
        "common scope",
    )
    form = draft(
        db,
        row,
        "period",
        dict(financial=key, treatment=VERSION, period=a["balance_date"]),
        dict(reason="", exclusions="", parameters=PARAMETERS, hurdles=list(RATES)),
    )
    if form is None:
        return None
    require(elected(form), "explicit scenario required")
    decision = signed(form)

    def build(parents):
        (parent,) = parents
        require(
            parent["kind"] == "financial" and parent["data"]["value"] == statement,
            "financial parent",
        )
        return calculate(statement, review_inputs(db, statement), decision)

    ref, _ = db.derive("report", at, [key], VERSION, decision, build)
    return ref


def attach(db, row, item, statement, classification):
    key = item["financial"]
    item["issues"] = [issue("unsupported", LIMIT, [key])]
    try:
        ref = freeze(db, row, key, statement, classification)
    except (KeyError, IndexError, ValueError, TypeError, ArithmeticError, OSError) as exc:
        reason = "rights" if str(exc) == "rights" else "unsupported"
        detail = "Reopen the period election, financial inputs, financing and events."
        if str(exc) in (
            "changed dividend rate",
            "dividend conflict",
            "confirm quarterly declarations",
        ):
            detail = (
                "Recheck quarterly declarations. Repeating trailing distributions is unsupported."
            )
        item["issues"].append(issue(reason, detail, [key]))
    else:
        if ref:
            item["period_check"] = ref
