"""Opt-in offline statement ingestion. This layer never approves a common claim."""
import hashlib
import re
from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal

from .annual_notes import primary_xml
from .bundles import index_members
from .edgar import available, duration, link
from .financial_platform import CORE, unit
from .financial_store import day, require
from .history import digest
from .inline_inventory import X
from .ledger_admission import _inline_cover, check_member
from .ledger_facts import _inventory
from .statement_audit import precision_bounds

VERSION = "filing-statements-1"
ROLES = {"10-K": {"10-K", "EX-13"}, "10-Q": {"10-Q"},
         "20-F": {"20-F"}, "6-K": {"EX-99.1"}}
US = {
    "sales": "Revenues", "operating": "OperatingIncomeLoss",
    "pretax": "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",
    "tax": "IncomeTaxExpenseBenefit", "income": "NetIncomeLoss",
    "basic": "WeightedAverageNumberOfSharesOutstandingBasic",
    "diluted": "WeightedAverageNumberOfDilutedSharesOutstanding", "eps": "EarningsPerShareBasic",
    "assets": "Assets", "liabilities": "Liabilities", "book": "StockholdersEquity",
    "cash": "CashAndCashEquivalentsAtCarryingValue", "shares": "CommonStockSharesOutstanding",
    "cash_flow": "NetCashProvidedByUsedInOperatingActivities",
    "investing": "NetCashProvidedByUsedInInvestingActivities",
    "financing": "NetCashProvidedByUsedInFinancingActivities",
    "cash_capex": "PaymentsToAcquirePropertyPlantAndEquipment",
    "total_equity": "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest",
    "minority": "MinorityInterest", "printed_total": "LiabilitiesAndStockholdersEquity",
}
IFRS = {
    "sales": "Revenue", "operating": "ProfitLossFromOperatingActivities",
    "pretax": "ProfitLossBeforeTax", "tax": "IncomeTaxExpenseContinuingOperations",
    "income": "ProfitLossAttributableToOwnersOfParent",
    "basic": "WeightedAverageShares", "diluted": "AdjustedWeightedAverageShares",
    "eps": "BasicEarningsLossPerShare", "assets": "Assets", "liabilities": "Liabilities",
    "book": "EquityAttributableToOwnersOfParent", "cash": "CashAndCashEquivalents",
    "shares": "NumberOfSharesOutstanding", "cash_flow": "CashFlowsFromUsedInOperatingActivities",
    "investing": "CashFlowsFromUsedInInvestingActivities",
    "financing": "CashFlowsFromUsedInFinancingActivities",
    "cash_capex": "PurchaseOfPropertyPlantAndEquipmentClassifiedAsInvestingActivities",
    "total_equity": "Equity", "minority": "NoncontrollingInterests",
    "printed_total": "EquityAndLiabilities", "profit": "ProfitLoss",
    "outside": "ProfitLossAttributableToNoncontrollingInterests",
}
INSTANT = {*CORE["balance"], "total_equity", "minority", "printed_total"}
USD = "{http://www.xbrl.org/2003/iso4217}USD"
SHARES = X + "shares"


def field_state(name, value, problem, reviewed):
    """A missing tag alone says nothing about the printed statement."""
    if problem == "absent":
        return "undisclosed" if name in reviewed else "missing"
    return problem or ("reported" if value is not None else "missing")


def _verify(spec, blobs, cutoff):
    e, cik, role = spec["report"], spec["cik"], spec["role"]
    form, name = e["form"], spec["member"]
    require(re.fullmatch(r"\d{10}", cik) and role in ROLES.get(form, ()), "unsupported filing")
    require(day(spec["start"]) <= day(e["end"]) <= day(e["filed"])
            and available(e["filed"], e["accepted"]) == e["available"] <= day(cutoff),
            "unavailable filing")
    span = duration(spec["start"], e["end"])
    require(span in (("annual",) if form in ("10-K", "20-F") else ("quarter", "ytd")),
            "unsupported statement period")
    require(e["url"] == link(cik, e["acc"]) and re.fullmatch(r"[\w.-]+\.html?", name)
            and (role.startswith("EX-") or name == e["primary"]), "filing path")
    files = {"index", "document"} | ({"cover"} if role == "EX-13" else set())
    require(set(blobs) == set(spec["hashes"]) == files, "incomplete filing package")
    for k, b in blobs.items():
        require(hashlib.sha256(b).hexdigest() == spec["hashes"][k]
                and b"<!ENTITY" not in b and b"\x00" not in b, "changed filing bytes")
    index, body = blobs["index"], blobs["document"]
    index_members(index, cik, e)
    base = e["url"].rsplit("/", 1)[0] + "/"
    check_member(index, base + name, body, role)
    cover = blobs.get("cover", body)
    if role == "EX-13":
        check_member(index, base + e["primary"], cover, form)
    _inline_cover(cover, e, cik)
    doc = primary_xml(body)
    resources = doc
    if role == "EX-13" and next(doc.iter(X + "context"), None) is None:
        require(next(doc.iter(X + "unit"), None) is None, "partial exhibit resources")
        resources = primary_xml(cover)
    source = dict(identity=dict(issuer=cik, accession=e["acc"]), sha256=spec["hashes"]["document"])
    inv = _inventory(doc, resources, source, True)
    require(all(x["context"] in inv["contexts"] and x["unit"] in inv["units"]
                for x in inv["rows"]), "unresolved document resources")
    return inv


def _unit(name):
    if name == "eps":
        return [(X + "unitDenominator", SHARES), (X + "unitNumerator", USD)]
    return [(X + "unit", SHARES if name in ("basic", "diluted", "shares") else USD)]


def _amount(name, hits):
    if not hits:
        return None, "absent"
    if any(x["reason"] or x["nil"] for x in hits):
        return None, "invalid observation"
    values = {Decimal(x["value"]) for x in hits}
    if len(values) == 1:
        return values.pop(), None
    # The same denominator can appear rounded on the face and in whole shares in a note.
    if (name in ("basic", "diluted")
            and len({(r["context"], r["concept"], r["unit"]) for r in hits}) == 1
            and all(r["decimals"] is not None for r in hits)):
        precise = {Decimal(x["value"]) for x in hits if x["decimals"] in ("0", "INF")}
        if len(precise) == 1 and precision_bounds(hits)["relation"] in ("exact point", "overlap"):
            return precise.pop(), "precision corroborated"
    return None, "conflict"


def _collect(spec, inv, foreign, review):
    tags = dict(IFRS if foreign else US)
    if review.get("cover_shares"):
        require(not foreign, "unsupported share override")
        tags["shares"] = "EntityCommonStockSharesOutstanding"
    by_tag = {v: k for k, v in tags.items()}
    hits = defaultdict(list)
    components = review.get("capex", {})
    require(isinstance(components, dict), "invalid capex components")
    for key, sign in components.items():
        match = re.fullmatch(r"\{https?://([\w.-]+)/[^{}]+\}(\w+)", key)
        require(match and type(sign) is int and sign in (-1, 1)
                and match[2] not in {*US.values(), *IFRS.values(), *by_tag}
                and not re.search(r"(?:^|\.)(?:ifrs|fasb|xbrl)\.org$|(?:^|\.)sec\.gov$",
                                  match[1].lower().rstrip(".")),
                "invalid capex extension")
    end = spec["report"]["end"]
    for row in inv["rows"]:
        concept = row["concept"]
        ns, tag = concept[1:].split("}", 1)
        name = by_tag.get(tag)
        if concept in components:
            name = concept
        elif name is None:
            continue
        elif foreign:
            if not re.fullmatch(r"https?://xbrl\.ifrs\.org/taxonomy/[\d-]+/ifrs-full", ns):
                continue
        elif tag == "EntityCommonStockSharesOutstanding":
            if not re.fullmatch(r"https?://xbrl\.sec\.gov/dei/[\d-]+", ns):
                continue
        elif not re.fullmatch(r"https?://fasb\.org/us-gaap/[\d-]+", ns):
            continue
        c = inv["contexts"][row["context"]]
        period = (end, None, None) if name in INSTANT else (None, spec["start"], end)
        if (c["instant"], c["start"], c["end"]) != period:
            continue
        if c["scope"] != "undimensioned":
            prefix = "{" + ns + "}"
            if not (foreign and name == "shares" and review.get("issued_capital")
                    and c["scope"] == "dimensional" and c["axes"] == [
                        (X + "segment", prefix + "ComponentsOfEquityAxis",
                         prefix + "IssuedCapitalMember")]):
                continue
        require(c["entity"] == spec["cik"] and c["scheme"] in
                ("http://www.sec.gov/CIK", "https://www.sec.gov/CIK"), "wrong entity")
        if inv["units"][row["unit"]] != _unit(name):
            row = dict(row, reason="wrong unit")
        hits[name].append(row)
    return hits


def read_period(spec, blobs, cutoff, review=None):
    """Return standardized history and field evidence, without inferring claim ownership."""
    from copy import deepcopy

    spec = deepcopy(spec)
    review = deepcopy(review or {})
    if review:
        require(set(review) <= {"binding", "reason", "undisclosed", "capex",
                                "issued_capital", "cover_shares"}
                and review.get("binding") == digest(spec) and review.get("reason", "").strip()
                and all(type(review[k]) is bool for k in ("cover_shares", "issued_capital")
                        if k in review), "stale or invalid review")
    require(not review.get("capex") or spec["report"]["form"] in ("20-F", "6-K"),
            "capex components require an IFRS filing")
    undisclosed = set(review.get("undisclosed", []))
    require(undisclosed <= {"operating"}, "unsupported subtotal")
    inv = _verify(spec, blobs, cutoff)
    e = spec["report"]
    foreign = e["form"] in ("20-F", "6-K")
    hits = _collect(spec, inv, foreign, review)
    require(set(hits) & INSTANT and set(hits) & set(CORE["income"]),
            "unverified reporting basis or period")
    values, lines, facts = {}, {}, {}
    # JSON object order cannot change evidence lists or their downstream period IDs.
    components = dict(sorted(review.get("capex", {}).items()))
    for name in (IFRS if foreign else US):
        rows = hits[name]
        value, problem = _amount(name, rows)
        if name == "cash_capex" and components:
            require(not rows, "competing capex total")
            parts = [_amount(k, hits[k])[0] for k in components]
            rows = [r for k in components for r in hits[k]]
            if None in parts:
                problem = "incomplete components"
            else:
                amounts = [v * sign for v, sign in zip(parts, components.values())]
                require(all(v >= 0 for v in amounts), "unexpected spending sign")
                value, problem = sum(amounts), "derived"
        require(name not in undisclosed or not rows, "review contradicts filed evidence")
        state = field_state(name, value, problem, undisclosed)
        values[name] = value
        for r in rows:
            facts[r["key"]] = dict(r, context_data=inv["contexts"][r["context"]],
                                   unit_data=inv["units"][r["unit"]])
        lines[name] = dict(measure=name, unit=unit(name), state=state,
                           standardized=None if value is None else format(value, "f"),
                           facts=[r["key"] for r in rows])
    checks = {}
    for label, names in {
        "balance": ("assets", "liabilities", "total_equity"),
        "attribution": ("total_equity", "book", "minority"),
        "profit": ("profit", "income", "outside"),
    }.items():
        a, b, c = (values.get(k) for k in names)
        checks[label] = None if None in (a, b, c) else format(a - b - c, "f")
    core = {name for names in CORE.values() for name in names}
    return dict(version=VERSION, cik=spec["cik"], start=spec["start"], end=e["end"],
                available=e["available"], form=e["form"], accession=e["acc"],
                basis="IFRS" if foreign else "US GAAP", source=spec, review=review,
                statements={s: [lines[k] for k in fields] for s, fields in CORE.items()},
                supplemental={k: v for k, v in lines.items() if k not in core},
                residuals=checks, facts=facts)


def check_periods(periods, cutoff):
    """A 6-K is only comparable if the actual fiscal periods are comparable."""
    require(set(periods) == {"annual", "current", "prior"}, "incomplete reporting window")
    a, c, p = (periods[k] for k in ("annual", "current", "prior"))
    require(len({(x["cik"], x["basis"]) for x in periods.values()}) == 1
            and len({x["accession"] for x in periods.values()}) == 3
            and all(x["available"] <= day(cutoff) for x in periods.values()), "mixed or late filings")
    annual, interim = ("20-F", "6-K") if a["basis"] == "IFRS" else ("10-K", "10-Q")
    require(a["form"] == annual and c["form"] == p["form"] == interim
            and p["start"] == a["start"] and p["end"] < a["end"]
            and date.fromisoformat(c["start"]) == date.fromisoformat(a["end"]) + timedelta(days=1)
            and duration(a["start"], a["end"]) == "annual", "fiscal split")

    def days(x):
        return (date.fromisoformat(x["end"]) - date.fromisoformat(x["start"])).days

    require(duration(c["start"], c["end"]) in ("quarter", "ytd")
            and duration(c["start"], c["end"]) == duration(p["start"], p["end"])
            and (days(c) == days(p) or
                 (c["end"][5:] == p["end"][5:] and abs(days(c) - days(p)) == 1)),
            "noncomparable interim")


def window(periods, cutoff):
    """Compute only additive flows. Never roll EPS, shares or balance sheet instants."""
    check_periods(periods, cutoff)
    flows = {}
    for measure in ("sales", "income", "cash_flow"):
        points = [next(r["standardized"] for lines in periods[k]["statements"].values()
                       for r in lines if r["measure"] == measure)
                  for k in ("annual", "current", "prior")]
        if None in points:
            flows[measure] = None
        else:
            a, c, p = map(Decimal, points)
            flows[measure] = format(a + c - p, "f")
    return dict(cutoff=cutoff, version=VERSION, cik=periods["annual"]["cik"],
                period_ids={k: digest(v) for k, v in periods.items()}, trailing=flows)
