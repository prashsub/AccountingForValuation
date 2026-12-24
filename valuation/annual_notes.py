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


def portable_roles(ledger, raw):
    """Read only affirmative basic numerator presentations in a single annual table."""
    fields = ledger.fields

    def bucket(tag):
        return ledger.buckets.get((tag, "", (ledger.start, ledger.end)), [])

    check(not bucket(PART), "Participating allocation requires the dedicated two-class review.")
    candidates = []
    for cells in eps_tables(raw, ledger):
        b, db, eps, deps = (cells[k][0] for k in (BASIC, DILUTED, EPS, DEPS))
        if len(cells[COMMON]) == 1 and not cells[NET]:
            num = cells[COMMON][0]
            if not (
                num[0] < b[0] < db[0] < eps[0] < deps[0]
                and "(a)" in num[1]
                and "common" in b[1]
                and "(b)" in b[1]
                and "(c)" in db[1]
                and "(a/b)" in eps[1].replace(" ", "")
                and "(a/c)" in deps[1].replace(" ", "")
            ):
                continue
            source = "income"
            rule = "basic common amount with explicit numerator and denominator formula"
        elif len(cells[NET]) == 1 and not bucket(COMMON):
            num = cells[NET][0]
            if not (
                num[0] < b[0] < eps[0] < db[0] < deps[0]
                and re.search(
                    r"\b(?:earnings|income) available (?:for|to) common (?:stockholders|shareholders)\b",
                    num[1],
                )
                and "basic" in num[1]
                and "common" in b[1]
                and "basic" in eps[1]
                and "diluted" in deps[1]
            ):
                continue
            source = "net"
            rule = "explicit earnings available to common in basic section"
        else:
            continue
        candidates.append((rule, source, num, b, db, eps))
    check(
        len(candidates) == 1,
        "Require one primary EPS note identifying the basic common numerator and denominator.",
    )
    rule, source, num, b, db, eps = candidates[0]
    for name, item in ((source, num), ("basic", b), ("diluted", db)):
        check(
            name in fields and item[2]["ordinal"] in fields[name].ids,
            "Reconcile the annual note to count and income observations.",
        )
    check(
        all(
            not v["nil"]
            and not v["reason"]
            and v["value"] == eps[2]["value"]
            and ledger.data["units"].get(v["unit"]) == measure(EPS)
            for v in bucket(EPS)
        ),
        "Conflicting annual EPS observations.",
    )
    gross = ledger.read("ProfitLoss")
    outside = ledger.read("NetIncomeLossAttributableToNoncontrollingInterest")
    check(
        gross and outside and "net" in fields and ledger.residuals.get("profit_attribution") == "0",
        "Reconcile consolidated profit through signed outside interests.",
    )
    return dict(
        rule=rule,
        source=source,
        gross=str(gross.value),
        outside=str(outside.value),
        common=num[2]["value"],
        parent=str(fields["net"].value),
        basic=b[2]["value"],
        diluted=db[2]["value"],
        eps=eps[2]["value"],
        decimals=int(eps[2]["decimals"]),
        refs=dict(
            gross=list(gross.ids),
            outside=list(outside.ids),
            parent=list(fields["net"].ids),
            note=[
                dict(ordinal=r["ordinal"], locator=r["locator"], line=digest([p, label]))
                for p, label, r in (num, b, db, eps)
            ],
        ),
    )
