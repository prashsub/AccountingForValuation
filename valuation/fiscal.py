"""Opt-in fiscal-end research. Never enters the quote or dated screen interface."""

import hashlib
from decimal import Context, localcontext
from decimal import Decimal as D

from .annual_notes import primary_xml, text
from .bundles import check
from .common_book import ERRORS
from .common_forecast import forecast
from .coverage import pinned
from .history import digest
from .purchase import VALUES, operand
from .settlement import annual_settlement

METHOD = "annual-reinvestment-1"
# These are the only elections implemented here. Missing support means abstention.
ELECTIONS = {
    "participation": "same-common",
    "issuance": "recurring-employee-only",
    "awards": "offset-deliveries",
    "withholding": "separate-cash",
    "financing": "embedded-in-net-income",
    "capacity": "sufficient-across-horizon",
    "adjustment": "reported-anchor",
    "capital": "scale-direct-flows",
    "oci": "no-directional-drift",
    "distribution": "declared-fraction",
    "reinvestment": "incremental-return",
    "terminal": "expiry-fade-flat",
}


def treasury_flows(row):
    """Do not put aggregate acquisition or trust issuance into replacement."""
    from .annual_adapter import CAPITAL, COMP, TREASURY
    from .annual_anchor import BALANCE

    anchor = row["annual_anchor"]
    roll, shares = anchor["parent"], anchor["shares"]
    amounts = {}
    for item in roll["trace"]:
        tag = item["concept"].split("}")[-1]
        if item["axis"] in (CAPITAL, TREASURY) and tag != BALANCE:
            amounts.setdefault(tag, []).append(D(item["signed"]))
    check(
        "StockIssuedDuringPeriodValueAcquisitions" not in amounts,
        "Separate acquisition shares and consideration from recurring employee deliveries.",
    )
    program = "TreasuryStockValueAcquiredCostMethod"
    delivery = "ValueOfCommonSharesIssuedFromTreasuryStockForStockBasedCompensation"
    other = "StockholdersEquityOther"
    check(
        set(amounts) == {program, delivery, COMP, other},
        "Reconcile treasury deliveries, compensation, accelerated settlement and direct movements separately.",
    )
    check(sum(amounts[delivery]) > 0, "Verify recurring issuance proceeds after settlement.")
    return (
        dict(
            declared=roll["declared"],
            credit=str(sum(amounts[COMP])),
            other=str(sum(amounts[other])),
            proceeds=str(sum(amounts[delivery])),
            issued=shares["issued"],
            cover=shares["closing"],
            book=roll["closing"],
        ),
        int(shares["purchased"]),
        -int(sum(amounts[program])),
    )


def capital_flows(row, snapshot):
    parent = row["ownership"]
    equity, shares = parent["equity"], parent["shares"]
    parts = snapshot["evidence"]["roll"]["components"][
        "CommonStocksIncludingAdditionalPaidInCapital"
    ]
    flows = dict(
        declared=str(-int(equity["dividends"]["value"])),
        credit=parts[3]["value"],
        other=parts[4]["value"],
        proceeds=equity["issues"]["value"],
        issued=shares["issued_shares"]["value"],
        cover=shares["shares"]["value"],
        book=equity["book"]["value"],
    )
    check(
        D(flows["credit"]) + D(flows["other"]) == D(equity["direct"]["value"])
        and D(row["annual_input"]["basic_common"]) == D(equity["net"]["value"])
        and D(flows["proceeds"]) == D(parts[1]["value"]),
        "Check the signed annual bridge.",
    )
    return flows, -int(shares["repurchased_shares"]["value"]), -int(equity["buybacks"]["value"])


def inputs(row, raw):
    """Read the signed annual roll and settlement note independently of quarters."""
    a = row["annual_input"]
    snapshot = row["claim"]["snapshot"]
    ident = snapshot["identity"]
    check(
        a["participation"] is None
        and a["parent_roll"] == ident["parent"]
        and ident["primary"] == hashlib.sha256(raw).hexdigest(),
        "Resolve participation or source mismatch.",
    )
    x, retired, debit = (
        treasury_flows(row) if a["route"] == "portable" else capital_flows(row, snapshot)
    )
    terms = annual_settlement(raw, a["closing"], retired, debit)
    terms["schedule"] = digest(terms["schedule"])
    x.update(
        annual=a["basic_common"],
        unit_cost=terms["program_cost"],
        **{k: str(terms[k]) for k in ("vested", "espp", "withholding")},
    )
    return dict(flows=x, settlement=terms, annual=a["id"], method=METHOD)


def project_years(flows, policy):
    """Arithmetic only. No claim admission. All policies must be supplied explicitly."""
    with localcontext(Context(prec=50)):
        fields = {
            "annual",
            "book",
            "declared",
            "proceeds",
            "credit",
            "other",
            "issued",
            "cover",
            "unit_cost",
            "vested",
            "espp",
            "withholding",
        }
        check(
            set(flows) == fields and set(policy) == {"years", "fade", "rates", "increments"},
            "Unexpected fiscal inputs.",
        )
        x = {k: operand(v) for k, v in flows.items()}
        check(
            all(x[k] > 0 for k in fields - {"other"})
            and x["declared"] < x["annual"]
            and x["issued"] <= x["vested"] + x["espp"],
            "Annual flow or award basis.",
        )
        x.update(replacement=x["unit_cost"] * x["issued"])
        n, fade = policy["years"], policy["fade"]
        rates = [operand(r) for r in policy["rates"]]
        returns = [operand(r) for r in policy["increments"]]
        check(
            type(n) is int
            and type(fade) is int
            and 2 <= fade <= n <= 10
            and len(rates) == len(returns) == 3
            and 0 < rates[0] < rates[1] < rates[2] < 1
            and 0 < returns[0] <= returns[1] <= returns[2] < 1,
            "Supply annual horizons, returns and hurdles.",
        )
        paths = {}
        for name, increment, tail in zip(VALUES, returns, ("expiry", "fade", "flat"), strict=True):
            trials = []
            for rate in rates:
                case = forecast(x, x["annual"], rate, increment, n, tail, fade, None)
                check(
                    case["stub"] is None
                    and abs(D(case["value"]) - D(case["distribution_value"])) < D("0.01"),
                    "Dividend parity.",
                )
                trials.append(case)
            paths[name] = dict(trials[1], sensitivity={t["rate"]: t["value"] for t in trials})
        low, base, high = [D(paths[k]["value"]) for k in VALUES]
        check(0 < low <= base <= high, "Crossed fiscal range.")
        return paths


def approve(row, raw, basis, proposal):
    """Bind a human economic disposition to each observed source and policy."""
    a = row["annual_input"]
    claim = row["claim"]
    check(
        a["allocated"]
        and claim["closing"] == basis["flows"]["book"]
        and claim["opening"]
        and claim["coverage"]["cutoff"] == a["closing"]
        and claim["id"] == a["claim"]
        and claim["review"]
        and claim["version"] == "reported-common-2",
        "Verify both allocations and full rights coverage.",
    )
    check(
        set(proposal)
        == {
            "basis",
            "as_of",
            "available",
            "method",
            "decisions",
            "policy",
            "hurdle_basis",
            "uncertainty",
        }
        and proposal["basis"] == digest(basis)
        and proposal["as_of"] == a["closing"]
        and proposal["available"] == a["available"]
        and proposal["method"] == METHOD
        and set(proposal["decisions"]) == set(ELECTIONS),
        "Bind every election to the fiscal evidence.",
    )
    document = text(primary_xml(raw))
    capacity = proposal["decisions"]["capacity"]
    units = operand(capacity["shares"])
    check(
        units == int(units) and units >= D(basis["flows"]["vested"]) * proposal["policy"]["years"],
        "Verify usable award capacity over the stated horizon.",
    )
    for category, election in ELECTIONS.items():
        d = proposal["decisions"][category]
        check(
            d["election"] == election
            and d["status"] == "resolved"
            and d["rationale"].strip()
            and d["locator"].strip()
            and document.count(d["locator"]) == 1,
            f"Verify fiscal treatment and unique source for {category}.",
        )
    check(
        proposal["hurdle_basis"].strip() and proposal["uncertainty"].strip(),
        "Support hurdle and uncertainty.",
    )
    return project_years(basis["flows"], proposal["policy"])


def assess(row, raw, manifest):
    a = row["annual_input"]
    result = dict(
        method=METHOD,
        anchor=a["closing"],
        available=a["available"],
        annual=a["id"],
        status="withheld",
    )
    try:
        with localcontext(Context(prec=50)):
            basis = inputs(row, raw)
            result.update(basis=basis, key=digest(basis))
            check(a["allocated"], row["claim"]["reason"])
            check(manifest is not None, "Supply a dated annual economic review.")
            proposal = pinned(manifest)[result["key"]]
            paths = approve(row, raw, basis, proposal)
            result.update(paths=paths, review=proposal, status="conditional")
    except ERRORS as error:
        result["reason"] = (
            str(error)
            if type(error) is ValueError and str(error).endswith(".")
            else "Verify annual components, settlement notes, rights and policy receipts."
        )
        if not a["allocated"]:
            result["allocation_gap"] = row["claim"]["reason"]
    return dict(result, id=digest(result))


def lines(info):
    yield f"Fiscal end {info['anchor']} · filing available {info['available']}. Annual research only."
    if info["status"] != "conditional":
        yield info["reason"]
        if info.get("allocation_gap") and info["allocation_gap"] != info["reason"]:
            yield info["allocation_gap"]
        return
    for name in VALUES:
        case = info["paths"][name]
        yield f"{name} USD {D(case['value']):,.2f} per share · {case['terminal']} · hurdle {case['rate']} · incremental return {case['increment']}."
        yield "Hurdle sensitivity " + ", ".join(
            f"{r} / USD {D(v):,.2f}" for r, v in case["sensitivity"].items()
        )
        for y in case["years"]:
            yield f"Year {y['year']} · " + " · ".join(
                f"{k} {y[k]}"
                for k in (
                    "opening",
                    "earnings",
                    "owner_earnings",
                    "charge",
                    "residual",
                    "dividends",
                    "reinvested",
                    "closing",
                    "issued",
                    "retired",
                )
            )
    for name, d in info["review"]["decisions"].items():
        yield f"{name} · {d['election']} · {d['rationale']}"
    yield info["review"]["hurdle_basis"]
    yield info["review"]["uncertainty"]
