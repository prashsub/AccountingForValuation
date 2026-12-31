"""Local statement projections over frozen Companyfacts members, independent of market prices."""
import json
import math
from collections import defaultdict
from .financial_platform import CORE, SCHEMA
from zipfile import ZipFile

from . import index_annual as annual
from . import index_valuation as iv
from .index_claims import require
from .index_income_checks import TAGS
from .index_screen import cached, digest
from .index_sources import day, encoded, members

VERSION = "bulk-financial-1"
EXTRA = {
    "total_equity": ("StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest",),
    "issued_shares": ("CommonStockSharesIssued",),
    "treasury_shares": ("TreasuryStockCommonShares",),
    "retained_earnings": ("RetainedEarningsAccumulatedDeficit",),
    "current_assets": ("AssetsCurrent",), "current_liabilities": ("LiabilitiesCurrent",),
    "receivables": ("AccountsReceivableNetCurrent",), "inventory": ("InventoryNet",),
    "goodwill": ("Goodwill",), "ppe": ("PropertyPlantAndEquipmentNet",),
    "investing": ("NetCashProvidedByUsedInInvestingActivities",),
    "financing": ("NetCashProvidedByUsedInFinancingActivities",),
    "buybacks": ("PaymentsForRepurchaseOfCommonStock",),
}
CASH = {"investing", "financing", "buybacks", "capex", "cash_flow", "dividends_paid"}
FIELDS = annual.FIELDS | EXTRA
FLOW = set(annual.DURATION) | CASH
TAGS_USED = ({tag for names in FIELDS.values() for tag in names} | set(TAGS) |
             set(iv.ALIASES.values()) | iv.financial.CAPITAL | iv.financial.VALUE |
             iv.recovery.SHARES | {"EntityCommonStockSharesOutstanding"})


def observations(archive, cache, fingerprints):
    """Read a member once for all cutoffs. No future fact is exposed by the dated projection."""
    with ZipFile(archive) as z:
        idx = members(z, fingerprints)
        for cik, key in fingerprints.items():
            def build():
                if not key:
                    return []
                raw = z.read(idx[f"CIK{cik}.json"])
                require(digest(raw) == key, "SEC member changed")
                doc = json.loads(raw)
                require(str(doc["cik"]).zfill(10) == cik, "wrong issuer")
                result = []
                for tax in ("us-gaap", "dei"):
                    for tag, concept in doc["facts"].get(tax, {}).items():
                        if tag not in TAGS_USED and not tag.startswith("StockholdersEquityNoteStockSplit"):
                            continue
                        for unit, points in concept["units"].items():
                            for i, p in enumerate(points):
                                if p["form"] in annual.ANNUALS | {"10-Q", "10-Q/A", "10-QT", "10-QT/A"}:
                                    result.append([tax, tag, unit, i, p["accn"], p["form"], p["filed"],
                                                   p.get("start"), p["end"], p["val"], p.get("fp")])
                return result

            identity = dict(version=VERSION, cik=cik, member=key, tags=sorted(TAGS_USED))
            yield cik, cached(cache, identity, build)[0]

NAMES = dict(revenue="sales", operating_income="operating", net_income="income",
             basic_shares="basic", diluted_shares="diluted", basic_eps="eps",
             closing_shares="shares", capex="cash_capex", parent_equity="parent")


def select(points, unit):
    if not points:
        return None, "absent"
    if any(p["unit"] != unit or type(p["value"]) not in (int, float)
           or not math.isfinite(p["value"]) for p in points):
        return None, "invalid unit or amount"
    if len({(p["start"], p["value"]) for p in points}) != 1:
        return None, "conflict"
    return points[0]["value"], "reported"


def slots(view):
    row = view["row"]
    for i, period in enumerate(view["years"]):
        yield ("annual" if not i else f"annual_{i}"), period["accession"], period["filed"], \
            period["start"], period["end"]
    if row.get("quarter_accession"):
        end = row.get("selected_quarter_end") or row["quarter_end"]
        yield "quarter", row["quarter_accession"], row["quarter_filed"], None, end
    if row.get("share_basis") == "cover proxy":
        yield "cover", row["book_accession"], row["earnings_filed"], None, row["share_date"]
    if row["earnings_basis"] == "TTM":
        yield "ytd", row["quarter_accession"], row["quarter_filed"], row["current_ytd_start"], row["earnings_end"]
        yield "comparative", row["quarter_accession"], row["quarter_filed"], \
            view["years"][0]["start"], row["prior_ytd_end"]


def index_points(points):
    indexed = defaultdict(list)
    for tax, tag, unit, i, acc, form, filed, start, end, value, fp in points:
        indexed[acc, filed, end].append(dict(taxonomy=tax, tag=tag, unit=unit, ordinal=i,
                                             start=start, value=value, form=form, fp=fp))
    return indexed


def snapshot(view, member, profiles, indexed):
    """Adapt the price-independent bulk selection to the existing financial-input contract."""
    row = view["row"]
    cik, stamp = row["cik"], row["as_of"]
    security = f"{cik}:{row['symbol']}"
    key = digest(encoded([VERSION, member, profiles, row]))
    periods, facts = {}, {}
    aliases = dict(s.split("=") for s in row.get("aliases_used", "").split(", ") if s)
    for slot, acc, filed, start, end in slots(view):
        require(filed < stamp and end <= filed, "unavailable filing")
        yearly = slot.startswith("annual")
        flow_only = slot in ("ytd", "comparative")
        selected = defaultdict(list)
        for p in indexed[acc, filed, end]:
            duration = p["start"]
            if slot == "cover":
                if duration or p["taxonomy"] != "dei" or p["tag"] != "EntityCommonStockSharesOutstanding":
                    continue
            elif yearly:
                if p["form"] != "10-K" or p["fp"] != "FY" or (duration and duration != start):
                    continue
            elif not p["form"].startswith("10-Q"):
                continue
            elif flow_only:
                if duration != start:
                    continue
            elif duration and not 70 <= (day(end) - day(duration)).days + 1 <= 105:
                continue
            fid = digest(encoded([member, p["taxonomy"], p["tag"], p["unit"], p["ordinal"]]))
            facts[fid] = dict(p, accession=acc, filed=filed, end=end)
            selected[p["tag"]].append(fid)
        sections = {name: [] for name in (*CORE, "equity")}
        fields = {"cover_shares": ("EntityCommonStockSharesOutstanding",)} if slot == "cover" else FIELDS
        for field, tags in fields.items():
            if flow_only and field not in FLOW:
                continue
            ids = [i for tag in tags for i in selected[tag] if bool(facts[i]["start"]) == (field in FLOW)]
            if not ids and field in aliases:
                ids = list(selected[aliases[field]])
            value, status = select([facts[i] for i in ids], annual.unit(field))
            if yearly and field in annual.FIELDS:
                number = view["years"][int(slot.split("_")[1]) if "_" in slot else 0]["values"].get(field)
                if number is None and field not in aliases and value is not None:
                    value, status = None, "annual selection withheld"
            section = "cash" if field in CASH else "income" if field in FLOW else "balance"
            name = NAMES.get(field, field)
            sections[section].append(dict(id=digest(encoded([key, slot, name])), measure=name,
                                          field=field, unit=annual.unit(field), facts=ids, reported=value,
                                          standardized=value, gap=None if value is not None else status))
        if slot == "quarter":
            starts = {facts[i]["start"] for lines in sections.values() for line in lines
                      for i in line["facts"] if facts[i]["start"]}
            start = starts.pop() if len(starts) == 1 else None
        periods[slot] = dict(start=start, end=end, available=filed, accession=acc,
                             statements=sections, version=VERSION)
    inputs = {k: row.get(k) for k in ("eps", "book_per_share", "shares", "earnings_hold",
                                       "book_hold", "earnings_basis", "earnings_accession",
                                       "earnings_end", "ttm_income", "rolling_average")}
    if not row.get("earnings_hold") and row.get("eps") is not None:
        reconcile(inputs, periods, row)
    return dict(schema=SCHEMA, version=VERSION, financial=key, cutoff=stamp,
                identity=dict(security=security, cik=cik, symbol=row["symbol"], cutoff=stamp),
                periods=periods, facts=facts, sources=dict(member=member, profiles=profiles),
                decisions=dict(aliases=aliases, profile=row.get("profile_id")),
                inputs=inputs)


def reconcile(inputs, periods, row):
    """Derive engine inputs from standardized values. Reject disagreement with the original bridge."""
    def measure(slot, field):
        lines = periods[slot]["statements"]
        value = next(x["standardized"] for group in lines.values() for x in group if x["field"] == field)
        require(value is not None, f"unavailable {slot} {field}")
        return value

    if row["earnings_basis"] == "TTM":
        def roll(field):
            return measure("annual", field) + measure("ytd", field) - measure("comparative", field)

        if row.get("ttm_income") is None:
            eps = roll("basic_eps")
        else:
            income = roll("common_income" if row["income_basis"] == "common" else "net_income")
            require(income == row["ttm_income"], "income bridge mismatch")
            eps = income / row["rolling_average"]
    else:
        eps = measure("annual", "basic_eps")
    require(math.isclose(eps, row["eps"], rel_tol=1e-12), "earnings mismatch")
    inputs["eps"] = eps
    if row.get("book_per_share") is not None:
        if row["share_basis"] == "cover proxy":
            require(measure("cover", "cover_shares") == row["shares"], "cover share mismatch")
        book = row["common_equity_proxy"] / row["shares"]
        require(math.isclose(book, row["book_per_share"], rel_tol=1e-12), "book mismatch")
        inputs["book_per_share"] = book
