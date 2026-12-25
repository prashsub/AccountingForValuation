"""Versioned primary statement views. Preserve economic distinctions between equity columns."""

import re

from .annual_notes import SHARES, USD, X
from .edgar import duration

BALANCE = dict(
    combined_capital="CommonStocksIncludingAdditionalPaidInCapital",
    preferred_outstanding="PreferredStockSharesOutstanding",
    cash="CashAndCashEquivalentsAtCarryingValue",
    balance_total="LiabilitiesAndStockholdersEquity",
)
CASH = dict(
    investing="NetCashProvidedByUsedInInvestingActivities",
    financing="NetCashProvidedByUsedInFinancingActivities",
    issuance_cash="ProceedsFromIssuanceOfCommonStock",
    withheld_cash="PaymentsRelatedToTaxWithholdingForShareBasedCompensation",
)
MOVEMENTS = dict(
    compensation="ShareBasedCompensation",
    issued_new="StockIssuedDuringPeriodSharesNewIssues",
    repurchased="StockRepurchasedDuringPeriodShares",
    issued_value="StockIssuedDuringPeriodValueNewIssues",
    retirement_value="StockRepurchasedAndRetiredDuringPeriodValue",
    retired_shares="StockRepurchasedAndRetiredDuringPeriodShares",
    other_equity="StockholdersEquityOther",
    preferred_dividends="PreferredStockDividendsAndOtherAdjustments",
)
SHARE_FIELDS = {"issued_new", "repurchased", "retired_shares", "preferred_outstanding"}
YEAR = r"[0-9]{4}(?:-[0-9]{2}-[0-9]{2})?"
GAAP = re.compile(r"\{https?://fasb\.org/us-gaap/" + YEAR + r"\}([A-Za-z0-9_]+)")


def gaap(name):
    m = GAAP.fullmatch(name)
    return m[1] if m else None


def same_units(actual, expected):
    return bool(actual) and [list(v) for v in actual] == [list(v) for v in expected]


def classify(inv, doc, start, result):
    """Index selected groups and separate dimensional evidence without summing it."""
    from .refresh_facts import BALANCES

    cash = set(CASH) | {"cash_flow", "cash_capex", "paid", "purchases"}
    equity = set(MOVEMENTS) | {"credit", "declared", "retired", "count"}
    groups = dict(balance=[], earnings=[], cash=[], equity=[])
    for field in sorted(result["reported"]):
        if field in BALANCES or field in BALANCE:
            group = "balance"
        elif field in cash:
            group = "cash"
        elif field in equity:
            group = "equity"
        else:
            group = "earnings"
        groups[group].append(field)
    for rows in result["alternatives"].values():
        for item in rows:
            item["decimals"] = inv["rows"][item["ordinal"]]["decimals"]
    result["groups"] = groups
    result["missing_groups"] = [k for k, v in groups.items() if not v]
    extensions = []
    columns = []
    programs = []
    for r in inv["rows"]:
        c = inv["contexts"].get(r["context"], {})
        if (c.get("instant") or c.get("end")) != doc["end"] or c.get("start") not in (None, start):
            continue
        name = gaap(r["concept"])
        if not name:
            extensions.append(r["key"])
            continue
        if r["reason"] or c["scope"] != "dimensional" or len(c["axes"]) != 1:
            continue
        _, axis, member = c["axes"][0]
        if (
            c["start"] == start
            and name in ("StockRepurchasedDuringPeriodShares", "StockRepurchasedDuringPeriodValue")
            and re.fullmatch(
                r"\{https?://fasb\.org/srt/" + YEAR + r"\}ShareRepurchaseProgramAxis", axis
            )
            and same_units(
                inv["units"].get(r["unit"]),
                [[X + "unit", SHARES if name.endswith("Shares") else USD]],
            )
        ):
            programs.append(
                dict(
                    concept=name,
                    member=member,
                    key=r["key"],
                    ordinal=r["ordinal"],
                    value=r["value"],
                    decimals=r["decimals"],
                )
            )
        if not (
            gaap(axis) == "StatementEquityComponentsAxis"
            or re.fullmatch(
                r"\{https?://xbrl\.sec\.gov/srt/" + YEAR + r"\}StatementEquityComponentsAxis", axis
            )
        ):
            continue
        if not same_units(inv["units"].get(r["unit"]), [[X + "unit", USD]]):
            continue
        columns.append(
            dict(
                key=r["key"],
                ordinal=r["ordinal"],
                concept=name,
                member=member,
                context=r["context"],
                start=c["start"],
                value=r["value"],
            )
        )
    result.update(equity_columns=columns, unmapped_namespace=extensions, program_facts=programs)


def quarter_start(inv, end):
    """Only an unambiguous concurrent quarter of both profit and sales can stand on its own."""
    from .refresh_facts import FLOWS

    found = {}
    for r in inv["rows"]:
        name = gaap(r["concept"])
        if r["reason"] or name not in (FLOWS["sales"], FLOWS["income"]):
            continue
        c = inv["contexts"][r["context"]]
        if (
            c["scope"] == "undimensioned"
            and c["end"] == end
            and c["start"]
            and duration(c["start"], end) == "quarter"
            and same_units(inv["units"].get(r["unit"]), [[X + "unit", USD]])
        ):
            found.setdefault(c["start"], set()).add(name)
    if len(found) == 1 and len(next(iter(found.values()))) == 2:
        return next(iter(found))
    return None
