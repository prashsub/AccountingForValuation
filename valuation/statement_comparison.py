"""Compare private standardized observations with the original annual evidence.

Neither the file reader nor a matching label grants financial eligibility.
"""

import re
from collections import Counter, defaultdict
from datetime import date, timedelta
from decimal import Decimal as D

from .annual_adapter import DIRECT, MONEY, SHARES, USD
from .bundles import check
from .edgar import duration
from .field_audit import ANNUAL, CASH
from .history import digest
from .inline_inventory import key
from .observations import amount, exact_amounts
from .review import parse
from .standardized import READER

# Both native concept and normalized role are required. Parent book never
# substitutes for consolidated equity, or unrestricted cash for restricted cash.
TAGS = {
    **DIRECT,
    **{"cf_" + k: v for k, v in CASH.items()},
    "opening": "StockholdersEquity",
    "resources": "LiabilitiesAndStockholdersEquity",
    "gross": "ProfitLoss",
    "outside": "NetIncomeLossAttributableToNoncontrollingInterest",
    "gross_profit": "GrossProfit",
    "sales": "RevenueFromContractWithCustomerExcludingAssessedTax",
    "cost": "CostOfRevenue",
    "cash_change": "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect",
    "all_cash": "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents",
    "exchange_continuing": "EffectOfExchangeRateOnCashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents",
    "cost_goods": "CostOfGoodsAndServicesSold",
    "revenue": "Revenues",
    "exchange": "EffectOfExchangeRateOnCashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsIncludingDisposalGroupAndDiscontinuedOperations",
}
TAGS["opening_cash"] = TAGS["all_cash"]
LABELS = dict(
    assets="Assets",
    liabilities="Liabilities",
    resources="LiabilitiesAndEquity",
    net="NetIncome",
    basic="SharesAverage",
    diluted="SharesFullyDilutedAverage",
    operating="OperatingIncomeLoss",
    tax="IncomeTaxes",
    pretax="PretaxIncomeLoss",
    income="NetIncomeToCommonShareholders",
    gross="ProfitLoss",
    outside="MinorityInterestIncomeExpense",
    total_equity="AllEquityBalanceIncludingMinorityInterest",
    preferred="PreferredStock",
    debt="LongTermDebt",
    current="CurrentPortionOfLongTermDebt",
    investments="ShortTermInvestments",
    payable="DividendsPayable",
    gross_profit="GrossProfit",
    sales="Revenue",
    cost="CostOfGoodsAndServicesSold",
    cf_operating="NetCashFromOperatingActivities",
    cf_investing="NetCashFromInvestingActivities",
    cf_financing="NetCashFromFinancingActivities",
    cash_change="NetChangeInCash",
    all_cash="CashAndCashEquivalents",
    opening_cash="CashAndCashEquivalents",
    exchange="ForeignExchangeEffectOnCash",
    exchange_continuing="ForeignExchangeEffectOnCash",
    cost_goods="CostOfGoodsAndServicesSold",
    revenue="Revenue",
    comprehensive="ComprehensiveIncomeNet",
)
# Overbroad categories (e.g. AllEquityBalance) must retain native evidence.
BROAD = {"book", "opening", "cash"}
STOCK = set(MONEY) | {
    "opening",
    "shares",
    "opening_shares",
    "minority",
    "resources",
    "all_cash",
    "opening_cash",
}
FIELDS = sorted(set(ANNUAL) | set(TAGS))
COUNT = {"basic", "diluted", "issued_shares", "repurchased_shares", "shares", "opening_shares"}


def spec(field, start, end):
    if field in {"opening", "opening_shares", "opening_cash"}:
        end = (date.fromisoformat(start) - timedelta(days=1)).isoformat()
    return (
        None if field in STOCK else start,
        end,
        "shares" if field in COUNT else "ratio" if field == "split" else "USD",
    )


def match_cell(rows, field, start, end, unit):
    check(start is None or duration(start, end) == "annual", "Require an annual flow")
    found = set()
    ids = set()
    invalid = False
    with exact_amounts():
        for r in rows:
            if r["field"] != field or (r.get("start"), r["end"]) != (start, end):
                continue
            if r.get("scope") == "segment":
                continue
            if not (
                r.get("scope") == "entity"
                and r.get("basis") == "raw"
                and r.get("unit") == unit
                and type(r.get("scale")) is int
                and -12 <= r["scale"] <= 12
                and isinstance(r.get("refs"), list)
                and r["refs"]
                and all(isinstance(v, str) and v.strip() for v in r["refs"])
                and isinstance(r.get("value"), str)
                and re.fullmatch(r"-?[0-9]{1,24}(?:\.[0-9]{1,18})?", r["value"])
            ):
                invalid = True
                continue
            found.add(D(r["value"]).scaleb(r["scale"]))
            ids.update(r["refs"])
    if len(found) > 1:
        return dict(status="conflict", refs=sorted(ids))
    if invalid:
        return dict(status="rejected", refs=sorted(ids))
    if not found:
        return dict(status="missing")
    return dict(status="direct", value=amount(found.pop()), refs=sorted(ids))


def standard_rows(payload, *, strict=()):
    index = defaultdict(list)
    for field, tag in TAGS.items():
        index["us-gaap_" + tag].append(field)
    out = []
    for line in payload["lines"]:
        if line["dimension"]:
            continue
        for field in index[line["native"]]:
            if field in BROAD or not LABELS.get(field) or LABELS[field] != line["standard"]:
                continue
            role = line["statement"]
            if field.startswith("cf_") or field in {
                "cash_change",
                "all_cash",
                "opening_cash",
                "exchange",
                "exchange_continuing",
            }:
                if role != "CashFlowStatement":
                    continue
            elif field in STOCK:
                if role != "BalanceSheet":
                    continue
            elif role not in ("IncomeStatement", "ComprehensiveIncome"):
                continue
            for c in line["cells"]:
                period = c["period"].split("_")
                if len(period) == 2 and period[0] == "instant":
                    start, end = None, period[1]
                elif len(period) == 3 and period[0] == "duration":
                    start, end = period[1:]
                else:
                    continue
                if field in strict:
                    check(
                        type(c.get("sign")) is int
                        and c["sign"] == 1
                        and c.get("decimals") is not None,
                        "Verify native amount and presentation sign.",
                    )
                u = c["unit"]
                unit = (
                    "USD"
                    if u.get("numerator") == [USD]
                    else "shares"
                    if u.get("numerator") == [SHARES]
                    else None
                )
                refs = [
                    f"{role}/{line['role']}/{line['ordinal']}/{r['context']}/{r['id']}"
                    for r in c["refs"]
                    if r["context"]
                    and r["id"]
                    and re.fullmatch(r"https?://fasb.org/us-gaap/\d{4}", r["taxonomy"] or "")
                ]
                if len(refs) != len(c["refs"]) or u.get("denominator") != []:
                    refs = []
                out.append(
                    dict(
                        **(
                            dict(
                                decimals=c["decimals"],
                                sign=c["sign"],
                                concept=line["native"],
                                role=role,
                                label=line["standard"],
                            )
                            if field in strict
                            else {}
                        ),
                        field=field,
                        start=start,
                        end=end,
                        unit=unit,
                        scope="entity",
                        basis="raw",
                        scale=0,
                        refs=refs,
                        value=c["value"],
                    )
                )
    return out


def provider(folder, entry, seal, *, strict=()):
    source = key(entry)
    check(
        seal.get("metrics_allowed") is True and seal.get("local_only") is True, "Restricted export"
    )
    (report,) = entry["chain"]
    payload = parse((folder / (source + ".json")).read_text(encoding="utf8"))
    check(
        report["form"] == "10-K"
        and report["available"] <= entry["cutoff"]
        and digest(payload) == seal["items"][source]
        and payload["source"] == source
        and payload["version"] == seal["version"]
        and payload["local_only"] is True
        and payload["issuer"] == entry["cik"]
        and payload["cutoff"] == entry["cutoff"]
        and payload["available"] == report["available"]
        and payload["accession"] == report["acc"]
        and payload["end"] == report["end"],
        "Source access, lineage or revision mismatch",
    )
    if payload["version"] == READER:
        return standard_rows(payload, strict=strict)
    check(
        payload["version"] == "portable-1"
        and payload.get("provider")
        and payload.get("revision")
        and payload.get("metrics_allowed") is True,
        "Unverified local export",
    )
    for row in payload["rows"]:
        check(
            row.get("definition") == row["field"]
            and row["field"] in FIELDS
            and row.get("sign") == "native"
            and row.get("transformation"),
            "Missing native sign or lineage",
        )
    return payload["rows"]


def original(ledger, doc):
    records = []
    for field in FIELDS:
        start, end, unit = spec(field, ledger.start, ledger.end)
        cell = ledger.fields.get(field)
        if field not in ANNUAL:
            cell = ledger.read(TAGS[field], stock=end if field in STOCK else None)
        if field == "split" and doc["normalization"]["review"]:
            (split,) = [v for v in doc["facts"] if v["tag"] == "split"]
            records.append(
                dict(
                    field=field,
                    start=start,
                    end=end,
                    unit=unit,
                    scope="entity",
                    basis="raw",
                    scale=0,
                    refs=[split["context"]],
                    value=split["value"],
                )
            )
        if cell:
            records.append(
                dict(
                    field=field,
                    start=start,
                    end=end,
                    unit=unit,
                    scope="entity",
                    basis="raw",
                    scale=0,
                    refs=list(map(str, cell.ids)),
                    value=amount(cell.value),
                )
            )
    return records


def snapshot(rows, start, end):
    return {k: match_cell(rows, k, *spec(k, start, end)) for k in FIELDS}


EQUATIONS = {
    "balance": ("assets", "-resources"),
    "liabilities_and_equity": ("assets", "-liabilities", "-total_equity"),
    "parent": ("total_equity", "-minority", "-book"),
    "gross_margin": ("sales", "-cost", "-gross_profit"),
    "gross_goods": ("sales", "-cost_goods", "-gross_profit"),
    "total_margin": ("revenue", "-cost", "-gross_profit"),
    "total_goods": ("revenue", "-cost_goods", "-gross_profit"),
    "cash_activity_bridge": (
        "cf_operating",
        "cf_investing",
        "cf_financing",
        "exchange_continuing",
        "-cash_change",
    ),
    "tax": ("pretax", "-tax", "-gross"),
    "income": ("gross", "-outside", "-net"),
    "cash": ("opening_cash", "cash_change", "-all_cash"),
    "cash_activities": ("cf_operating", "cf_investing", "cf_financing", "exchange", "-cash_change"),
    "equity": ("opening", "net", "oci", "issues", "-buybacks", "-dividends", "direct", "-book"),
    "shares": ("opening_shares", "issued_shares", "-repurchased_shares", "-shares"),
}


def calculate(cells):
    with exact_amounts():
        values = {k: D(v["value"]) for k, v in cells.items() if "value" in v}
        ties = {}
        for k, terms in EQUATIONS.items():
            if all(t.lstrip("-") in values for t in terms):
                ties[k] = amount(
                    sum((-1 if t.startswith("-") else 1) * values[t.lstrip("-")] for t in terms)
                )
        metrics = {}
        if (
            ties.get("balance") == "0"
            and ("liabilities_and_equity" not in ties or ties["liabilities_and_equity"] == "0")
            and "liabilities" in values
        ):
            metrics["net_assets"] = amount(values["assets"] - values["liabilities"])
        cash_ties = [ties[k] for k in ("cash_activities", "cash_activity_bridge") if k in ties]
        if ties.get("cash") == "0" and cash_ties and set(cash_ties) == {"0"}:
            metrics["after_investing"] = amount(values["cf_operating"] + values["cf_investing"])
        if ties.get("equity") == "0":
            metrics["parent_change"] = amount(values["book"] - values["opening"])
        passed = [
            k for k in ("gross_margin", "gross_goods", "total_margin", "total_goods") if k in ties
        ]
        if passed and all(ties[k] == "0" for k in passed):
            sale, cost, _ = EQUATIONS[passed[0]]
            metrics["gross_profit"] = amount(values[sale] - values[cost[1:]])
        return dict(cells=cells, residuals=ties, metrics=metrics)


def compare(ledger, doc, upstream):
    a = snapshot(original(ledger, doc), ledger.start, ledger.end)
    b = snapshot(upstream, ledger.start, ledger.end)
    c = {}
    counter = Counter()
    for name, cell in ledger.fields.items():
        if name not in a or "value" not in a[name]:
            continue
        native = {ledger.refs[i]["row"]["concept"].split("}")[-1] for i in cell.ids}
        if cell.rule.split()[0] not in native:
            a[name]["status"] = "derived"
            a[name]["rule"] = cell.rule
            counter["derived_original"] += 1
    if "value" in a["split"]:
        a["split"]["status"] = "reviewed"
    for name, first in a.items():
        other = b[name]
        if "value" in other and first.get("value") == other["value"]:
            c[name] = dict(other, status="corroborated", original=first["refs"])
        elif "value" in other or other["status"] == "conflict":
            c[name] = dict(status="conflict" if "value" in first else "rejected")
            counter["disagree" if "value" in first else "unverified"] += 1
        elif "value" in first:
            counter["exception"] += 1
            if first["status"] == "derived":
                counter["derived_exception"] += 1
            if other["status"] == "rejected":
                counter["rejected_source"] += 1
            c[name] = dict(first, status="filing")
        else:
            c[name] = other
        counter[c[name]["status"]] += 1
    arms = {label: calculate(cells) for label, cells in zip("ABC", (a, b, c), strict=True)}
    check(
        all(arms["A"]["metrics"].get(k) == v for k, v in arms["C"]["metrics"].items()),
        "Substitution changed matched metric",
    )
    return dict(arms=arms, counts=counter)


def verified_export(path, manifest, entries):
    from .coverage import pinned

    seal = pinned(path)
    check(
        seal["version"] in (READER, "portable-1")
        and seal["local_only"] is True
        and seal["metrics_allowed"] is True
        and seal["population"] == manifest.stem
        and set(seal["items"]) == {key(e) for e in entries.values()},
        "Wrong statement scope or rights",
    )
    return seal


def summary(records, provider_id):
    out = Counter()
    for r in records:
        trial = r["trial"]
        if "gap" in trial:
            out["failed"] += 1
            continue
        out["compared"] += 1
        out.update(trial["counts"])
        for arm, result in trial["arms"].items():
            out[arm + "_matched"] += sum(v == "0" for v in result["residuals"].values())
            out[arm + "_failed"] += sum(v != "0" for v in result["residuals"].values())
            out[arm + "_metrics"] += len(result["metrics"])
    return dict(source=provider_id, requested=len(records) * len(FIELDS), counts=dict(out))


def explain(r):
    c = r["counts"]
    yield f"Normalized comparison · {c.get('compared', 0)} dates, {r['requested']} field slots, {c.get('failed', 0)} unavailable dates."
    yield f"Corroborated {c.get('corroborated', 0)} · filing exceptions {c.get('exception', 0)} · missing {c.get('missing', 0)} · disagreements {c.get('disagree', 0)}."
    for arm, name in zip("ABC", ("Original", "Standardized", "With filing evidence"), strict=True):
        yield f"{name} · {c.get(arm + '_matched', 0)} ties, {c.get(arm + '_failed', 0)} breaks, {c.get(arm + '_metrics', 0)} diagnostic results."
