"""Reviewed separate par and capital columns. Historical common claim only."""

from datetime import date, timedelta

from .annual_notes import USD, X
from .claim_roll import AWARD, RETAINED, RETIRE, radius
from .financial_store import require
from .ledger_profiles import consistent
from .statement_views import gaap, same_units

MODE = "separate-retirement-1"
COMMON = "CommonStockMember"
APIC = "AdditionalPaidInCapitalMember"
OCI = "AccumulatedOtherComprehensiveIncomeMember"
COLUMNS = dict(common=COMMON, capital=APIC, retained=RETAINED, oci=OCI)
SHARES = "CommonStockSharesOutstanding"


def resolved(mapping):
    values = dict(mapping["reported"])
    for name in mapping["conflicts"]:
        require(name in ("retirement_value", "tax", "paid"), "unreviewed alternatives")
        values[name] = consistent(mapping["alternatives"][name])
    return values


def balances(reader):
    return dict(
        shares=reader.pick("shares", SHARES, COMMON, instant=True, shares=True),
        **{
            k: reader.pick("column_" + k, "StockholdersEquity", m, instant=True)
            for k, m in COLUMNS.items()
        },
    )


def ownership(reader, mapping, slot):
    v = resolved(mapping)
    require(
        not mapping["missing_groups"]
        and not any(
            v.get(k)
            for k in (
                "outside",
                "minority",
                "preferred",
                "preferred_outstanding",
                "preferred_dividends",
                "treasury",
                "treasury_shares",
            )
        ),
        "review other claims",
    )
    amounts = balances(reader)
    require(all(v[k] == amounts[k] for k in COLUMNS), "closing component")
    v["shares"] = amounts["shares"]
    if slot in ("annual", "current", "prior"):
        v["issued_value"] = reader.pick("issued_value", "ProceedsFromStockPlans")
    v["sales"] = reader.pick("sales", "Revenues")
    v["preferred"] = reader.pick("preferred", "PreferredStockValueOutstanding", instant=True)
    productive = reader.pick(
        "cash_capex", "PaymentsToAcquireProductiveAssets", optional=slot == "oldest"
    )
    if productive is not None:
        v["cash_capex"] = productive
    v["parent"] = v["assets"] - v["liabilities"]
    require(
        v["preferred"] == 0
        and v["assets"] == v["balance_total"]
        and v["parent"] == v["book"] == sum(v[k] for k in COLUMNS)
        and v["shares"] > 0
        and v.get("issued", v["shares"]) == v["shares"]
        and v["diluted"] >= v["basic"] > 0
        and v["pretax"] - v["tax"] == v["income"] == v.get("allocated", v["income"])
        and all(v[k] == x for k, x in mapping["reported"].items()),
        "single common ownership",
    )
    return v


def split(inv, begin, end, issuer):
    """Require a disclosed ratio for a recast. Never estimate it from share changes."""
    rows = []
    for n in inv["rows"]:
        if gaap(n["concept"]) != "StockholdersEquityNoteStockSplitConversionRatio1":
            continue
        c = inv["contexts"][n["context"]]
        if (
            c["scope"] != "undimensioned"
            or not c["start"]
            or not begin <= c["start"] <= c["end"] <= end
        ):
            continue
        require(
            c["entity"] == issuer
            and not n["nil"]
            and not n["sign"]
            and n["scale"] == "0"
            and n["decimals"] == "INF"
            and same_units(inv["units"][n["unit"]], [[X + "unit", X + "pure"]]),
            "split basis",
        )
        if n["format"] == "ixt-sec:numwordsen":
            words = "zero one two three four five six seven eight nine ten eleven twelve".split()
            ratio = words.index(n["raw"].strip().lower())
        else:
            require(not n["reason"] and str(n["value"]).isdigit(), "split precision")
            ratio = int(n["value"])
        require(ratio > 1, "forward split only")
        rows.append(dict(ratio=ratio, ordinal=n["ordinal"], key=n["key"]))
    require(len(rows) <= 1, "multiple split observations")
    return rows[0] if rows else None


def recast(before, opening, evidence, precision):
    if not evidence:
        require(all(before[k] == opening[k] for k in opening), "opening basis changed")
        return
    ratio = evidence["ratio"]
    require(
        abs(before["shares"] * ratio - opening["shares"]) <= radius(precision) * ratio
        and opening["common"] + opening["capital"] == before["common"] + before["capital"]
        and opening["oci"] == before["oci"]
        and opening["retained"] == before["retained"],
        "unsupported split recast",
    )


def additional_credit(reader, inv, key):
    """Only the exact approved APIC column and matching total, never a residual plug."""
    from .component_bridge import precise

    found = [n for n in inv["rows"] if n["key"] == key]
    require(len(found) == 1, "award reference")
    row = found[0]
    tag = gaap(row["concept"])
    require(
        tag is None or tag == "AdjustmentsToAdditionalPaidInCapitalMarkToMarket",
        "separate award caption required",
    )

    def matches(n):
        c = inv["contexts"][n["context"]]
        return (
            n["concept"] == row["concept"] and c["start"] == reader.begin and c["end"] == reader.end
        )

    rows = [n for n in inv["rows"] if matches(n)]
    require(
        len(rows) == 2
        and all(
            not n["nil"]
            and not n["reason"]
            and same_units(inv["units"][n["unit"]], [[X + "unit", USD]])
            for n in rows
        ),
        "award total",
    )
    ctx = inv["contexts"][row["context"]]
    (other,) = [n for n in rows if n != row]
    total = inv["contexts"][other["context"]]
    require(
        ctx["scope"] == "dimensional"
        and len(ctx["axes"]) == 1
        and [gaap(x) for x in ctx["axes"][0][1:]] == ["StatementEquityComponentsAxis", APIC]
        and total["scope"] == "undimensioned"
        and total["entity"] == ctx["entity"],
        "award column",
    )
    value = precise(rows)
    require(value > 0, "award sign")
    reader.sources["award_credit"] = [dict(key=n["key"], ordinal=n["ordinal"]) for n in rows]
    return {row["concept"]: value}


def movement(reader, mapping, inv, b, v, previous, evidence, award):
    first = (date.fromisoformat(reader.begin) - timedelta(days=1)).isoformat()
    require(first == previous["source"]["end"], "opening date")
    start = type(reader)(dict(mapping, source=dict(mapping["source"], end=first)), inv)
    opening = balances(start)
    recast(b, opening, evidence, previous["alternatives"]["shares"])
    pick = reader.pick

    def select(field, options, member, **kw):
        points = [
            x for tag in options if (x := pick(field, tag, member, optional=True, **kw)) is not None
        ]
        require(len(points) == 1, "ambiguous or missing " + field)
        return points[0]

    plans = ("EmployeeStockOwnershipPlan", "NewIssues")
    delivered = select(
        "delivered", ["StockIssuedDuringPeriodShares" + t for t in plans], COMMON, shares=True
    )
    proceeds = select("issuance", ["StockIssuedDuringPeriodValue" + t for t in plans], APIC)
    withheld = pick(
        "withheld", "SharesPaidForTaxWithholdingForShareBasedCompensation", COMMON, shares=True
    )
    debit = pick("withholding", "AdjustmentsRelatedToTaxWithholdingForShareBasedCompensation", APIC)
    retired = pick(
        "retired_count", "StockRepurchasedAndRetiredDuringPeriodShares", COMMON, shares=True
    )
    cost = pick("capital_debit", RETIRE, APIC)
    retained = pick("retained_debit", RETIRE, RETAINED)
    par = pick("par_debit", RETIRE, COMMON, optional=True)
    credit = pick("credit", AWARD, APIC)
    other_credits = additional_credit(reader, inv, award) if award is not None else {}
    income = pick("earned", "NetIncomeLoss", RETAINED)
    declared = pick("distributions", "DividendsCommonStockCash", RETAINED)
    other = select(
        "other",
        ["OtherComprehensiveIncomeLossNetOfTax" + s for s in ("", "PortionAttributableToParent")],
        OCI,
    )
    delta = v["shares"] - opening["shares"]
    require(
        delivered >= withheld >= 0
        and retired == v["retired_shares"] > 0
        and delta == delivered - withheld - retired
        and debit == v["withheld_cash"]
        and proceeds
        == pick("proceeds", "ProceedsFromStockPlans")
        == v.get("issued_value", proceeds)
        and declared == v["declared"]
        and income == v["income"]
        and other + income == v["comprehensive"]
        and cost + retained + sum(x for x in [par] if x is not None) == v["retirement_value"],
        "share, allocation or retirement movement",
    )
    flows = dict(
        capital=credit + proceeds - debit - cost + sum(other_credits.values()),
        retained=income - declared - retained,
        oci=other,
    )
    if par is not None:
        flows["common"] = -par
    else:
        require(opening["common"] == v["common"], "missing par change")
    residuals = {k: v[k] - opening[k] - x for k, x in flows.items()}
    residuals["total"] = v["book"] - b["book"] - sum(flows.values())
    require(not any(residuals.values()), "unexplained component movement")
    return dict(
        opening=opening["shares"],
        outstanding=v["shares"],
        net=delta,
        opening_columns=opening,
        opening_sources=start.sources,
        split=evidence,
        delivered=delivered,
        withheld=withheld,
        retired=retired,
        credit=credit,
        other_credits=other_credits,
        proceeds=proceeds,
        withholding=debit,
        retirement=v["retirement_value"],
        cash_buybacks=v["purchases"],
        declared=declared,
        cash_paid=v["paid"],
        flows=flows,
        residuals=residuals,
    )
