"""Level trailing common earnings at the balance date. No market or model imports."""

from datetime import date, timedelta
from decimal import Context, Decimal, InvalidOperation, localcontext
from math import isfinite

from .financial_store import require
from .method_contract import Method

REFERENCE = Method(
    "capitalization",
    "1",
    (
        "annual income",
        "current income",
        "prior income",
        "current confirmed outstanding common shares",
    ),
    ("basis", "rate", "shares", "period"),
    "Level nominal trailing common earnings, fully distributed annually",
)


def required_return(value):
    try:
        rate = Decimal(str(value))
        require(
            rate.is_finite() and rate > 0 and isfinite(float(rate)) and float(rate) > 0,
            "Use a finite positive annual required return.",
        )
    except (InvalidOperation, OverflowError) as e:
        raise ValueError("Use a finite positive annual required return.") from e
    return rate


def calculate(snapshot, policy):
    """Repeat the observed trailing numerator only under an explicit flat scenario."""
    require(
        not {"forecast", "price", "market", "quote", "anchors"} & snapshot.keys(),
        "Unsupported non-financial inputs.",
    )
    require(
        snapshot["schema"] == "statements-1"
        and snapshot["status"] == "reconciled"
        and not snapshot["issues"],
        "Reconcile the common claim first.",
    )
    require(snapshot["units"] == "USD, shares, USD/share in base units", "Unsupported units.")
    identity = snapshot["identity"]
    listing = identity["listing"]
    accounts = snapshot["accounts"]
    require(
        listing["instrument"] == "share"
        and listing["claim"] == "common"
        and identity["security"] == f"{identity['issuer']}:{listing['venue']}:share:common",
        "Verify common ownership.",
    )
    require(
        not accounts.get("share_disclosures")
        and not accounts.get("limitations")
        and not accounts.get("conflicts")
        and not accounts.get("rejected"),
        "Resolve financing, dilution or other statement restrictions.",
    )
    require(
        set(policy) == set(REFERENCE.parameters)
        and policy["basis"] == "repeat-trailing-common"
        and policy["shares"] == "current-outstanding"
        and policy["period"] == accounts["balance_date"],
        "Confirm the statement-date scenario.",
    )
    periods = accounts["periods"]
    flows = {}
    for k in ("annual", "current", "prior"):
        p = periods[k]
        v = p["values"]
        require(
            not set(p["conflicts"]).intersection(
                {
                    "income",
                    "profit",
                    "outside",
                    "allocated",
                    "preferred",
                    "preferred_dividends",
                    "preferred_outstanding",
                    "shares",
                    "participation",
                }
            )
            and v.get("preferred") == 0
            and "income" in v
            and ("allocated" not in v or v["allocated"] == v["income"])
            and not any(
                v.get(field)
                for field in ("preferred_dividends", "preferred_outstanding", "participation")
            ),
            "Verify preferred interests and earnings allocated to common for each period.",
        )
        flows[k] = v["income"]
    annual, current, prior = (periods[k] for k in ("annual", "current", "prior"))
    end = date.fromisoformat(current["source"]["end"])
    require(
        annual["span"] == "annual"
        and current["span"] == prior["span"]
        and prior["span"] in ("quarter", "ytd")
        and prior["start"] == annual["start"]
        and date.fromisoformat(annual["source"]["end"]) + timedelta(days=1)
        == date.fromisoformat(current["start"])
        and end.isoformat() == policy["period"] <= identity["cutoff"]
        and end == date.fromisoformat(prior["source"]["end"]).replace(year=end.year)
        and end.year == date.fromisoformat(prior["source"]["end"]).year + 1,
        "Require consecutive fiscal periods and matching interim boundaries.",
    )
    shares = current["values"]["shares"]
    counts = snapshot["shares"]["current"]["counts"]
    require(
        counts["state"] == "confirmed"
        and shares == counts["outstanding"]
        and type(shares) is int
        and shares > 0,
        "Verify outstanding common shares.",
    )
    with localcontext(Context(prec=48)):
        rate = required_return(policy["rate"])
        earnings = (
            Decimal(str(flows["annual"]))
            + Decimal(str(flows["current"]))
            - Decimal(str(flows["prior"]))
        )
        require(
            earnings.is_finite()
            and earnings > 0
            and earnings == Decimal(str(accounts["trailing"]["income"])),
            "Require positive reconciled trailing common earnings.",
        )
        total = earnings / rate
        value = total / shares
        require(
            all(isfinite(float(x)) and float(x) > 0 for x in (value, total, earnings)),
            "Result outside supported numeric range.",
        )
        return dict(
            schema="capitalization-1",
            identity=identity,
            period=policy["period"],
            start=(date.fromisoformat(prior["source"]["end"]) + timedelta(days=1)).isoformat(),
            flows=flows,
            earnings=float(earnings),
            rate=float(rate),
            shares=shares,
            total=float(total),
            per_share=float(value),
            limitation="Statement-date scenario only. Repeats trailing earnings without normalizing unusual items, subsequent financing or dilution. No dated price comparison or inverse.",
        )
