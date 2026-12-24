"""Presentation evidence from the same verified primary as the numeric inventory."""

import hashlib
import re
from collections import defaultdict

from .bundles import check
from .history import digest

NET = "NetIncomeLoss"
COMMON = "NetIncomeLossAvailableToCommonStockholdersBasic"
PART = "UndistributedEarningsLossAllocatedToParticipatingSecuritiesBasic"
BASIC = "WeightedAverageNumberOfSharesOutstandingBasic"
DILUTED = "WeightedAverageNumberOfDilutedSharesOutstanding"
EPS = "EarningsPerShareBasic"
DEPS = "EarningsPerShareDiluted"
X = "{http://www.xbrl.org/2003/instance}"
USD = "{http://www.xbrl.org/2003/iso4217}USD"
SHARES = X + "shares"


def measure(name):
    if name in (EPS, DEPS):
        return [[X + "unitDenominator", SHARES], [X + "unitNumerator", USD]]
    return [[X + "unit", SHARES if name in (BASIC, DILUTED) else USD]]


def common_formula(numerator, basic, diluted):
    """Require an explicit common numerator referenced by the basic EPS formula."""
    return bool(
        re.search(
            r"\b(?:income|earnings) available (?:for|to) common (?:shareholders|stockholders)\s*\(a\)",
            numerator,
        )
        and re.match(r"^basic\s*\(a\s*/\s*b\)", basic)
        and re.match(r"^diluted\s*\(a\s*/\s*c\)", diluted)
    )


def primary_xml(raw):
    from lxml import etree as ET

    return ET.fromstring(raw, ET.XMLParser(no_network=True, resolve_entities=False, load_dtd=False))


def text(node):
    return " ".join(" ".join(node.itertext()).lower().split())


def eps_tables(raw, ledger):
    """Yield only exact annual cells with unique locators in a single EPS table."""
    doc = primary_xml(raw)
    sha = hashlib.sha256(raw).hexdigest()
    rows = defaultdict(list)
    for r in ledger.data["rows"]:
        if r["locator"]:
            rows[r["locator"]].append(r)
    for table in doc.xpath('//*[local-name()="table"]'):
        if table.xpath('.//*[local-name()="table"]'):
            continue
        found = defaultdict(list)
        for pos, tr in enumerate(table.xpath('.//*[local-name()="tr"]')):
            for node in tr.iter():
                rid = node.get("id")
                if not rid or len(rows.get(rid, ())) != 1:
                    continue
                row = rows[rid][0]
                name = row["concept"].split("}", 1)[1]
                if name not in (NET, COMMON, PART, BASIC, DILUTED, EPS, DEPS):
                    continue
                ctx = ledger.data["contexts"][row["context"]]
                valid = (
                    row["sha256"] == sha
                    and not row["reason"]
                    and not row["nil"]
                    and re.fullmatch(r"\{https?://fasb.org/us-gaap/\d{4}\}" + name, row["concept"])
                    and ctx["entity"] == ledger.cik
                    and ctx["scheme"] == "http://www.sec.gov/CIK"
                    and ctx["start"] == ledger.start
                    and ctx["end"] == ledger.end
                    and ctx["scope"] == "undimensioned"
                    and not ctx["axes"]
                    and ledger.data["units"].get(row["unit"]) == measure(name)
                    and node.get("contextRef") == row["context"]
                    and node.get("unitRef") == row["unit"]
                    and node.get("name", "").split(":")[-1] == name
                )
                if valid:
                    found[name].append((pos, text(tr), row))
        if all(len(found[k]) == 1 for k in (BASIC, DILUTED, EPS, DEPS)):
            yield found


def basic_role(raw, ledger):
    """Bind the numerator to its basic role, independently of face earnings."""
    hits = []
    for cells in eps_tables(raw, ledger):
        b, db, eps, deps = (cells[k][0] for k in (BASIC, DILUTED, EPS, DEPS))
        roles = dict(basic=b, diluted=db, basic_eps=eps, diluted_eps=deps)
        if len(cells[COMMON]) == 1 and len(cells[PART]) == 1:
            income, allocation = cells[COMMON][0], cells[PART][0]
            gross = [x for x in cells[NET] if x[0] < allocation[0]]
            if (
                len(gross) != 1
                or not allocation[0] < income[0] == b[0] == eps[0] < db[0] == deps[0]
                or "allocated to" not in allocation[1]
                or "common" not in income[1]
            ):
                continue
            roles.update(gross=gross[0], allocation=allocation, numerator=income)
        elif (
            not cells[COMMON]
            and not cells[PART]
            and len(cells[NET]) == 1
            and cells[NET][0][0] < b[0] < db[0] < eps[0] < deps[0]
            and "(b)" in b[1]
            and "(c)" in db[1]
            and common_formula(cells[NET][0][1], eps[1], deps[1])
        ):
            roles.update(numerator=cells[NET][0])
        else:
            continue
        hits.append(roles)
    if len(hits) != 1:
        return None
    roles = hits[0]
    refs = {}
    for key, (pos, label, row) in roles.items():
        check(row["ordinal"] not in [v["ordinal"] for v in refs.values()], "overlapping note roles")
        refs[key] = dict(
            row=row,
            context=ledger.data["contexts"][row["context"]],
            measure=ledger.data["units"][row["unit"]],
            ordinal=row["ordinal"],
            row_digest=digest([pos, label, row["locator"]]),
        )
    result = dict(
        version="basic-role-1",
        start=ledger.start,
        end=ledger.end,
        claim="common",
        roles=refs,
        assisted=True,
    )
    return dict(result, id=digest(result))
