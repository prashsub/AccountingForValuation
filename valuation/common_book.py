"""Opt-in reported common attribution, independent of the operating admission gate."""

import hashlib
import re
from datetime import date, datetime

from .annual_adapter import CAPITAL, COMP, RETAINED
from .annual_notes import primary_xml, text
from .bundles import check
from .coverage import pinned
from .history import digest
from .inline_inventory import member
from .ownership import describe

OCI = "AccumulatedOtherComprehensiveIncomeMember"
CATEGORIES = ("preferred", "redeemable", "outside", "participation", "conversion")
ERRORS = (ValueError, KeyError, IndexError, TypeError, AttributeError, ArithmeticError, OSError)


def link_for(expected, issuer, url):
    check(
        expected == url
        and re.fullmatch(
            r"https://www\.sec\.gov/Archives/edgar/data/" + str(int(issuer)) + r"/\d{18}/[\w.-]+",
            url,
        ),
        "unverified incorporation",
    )
    return url


def exhibit(tree, phrase, issuer):
    matches = []
    for tr in tree.xpath('//*[local-name()="tr"]'):
        line = text(tr)
        if phrase not in line:
            continue
        links = [n.get("href") for n in tr.iter() if n.get("href")]
        dates = re.findall(r"\b\d{1,2}/\d{1,2}/\d{4}\b", line)
        if len(links) == 1 and dates:
            link = link_for(links[0], issuer, links[0])
            matches.append(
                dict(
                    url=link,
                    filed=datetime.strptime(dates[-1], "%m/%d/%Y").date().isoformat(),
                    row=digest(line),
                )
            )
    (match,) = matches
    return match


def registered(tree, doc):
    rows = []
    for tr in tree.xpath('//*[local-name()="tr"]'):
        roles = {
            n.get("name", "").split(":")[-1]: text(n) for n in tr.iter() if n.get("contextRef")
        }
        title = roles.get("Security12bTitle", "")
        if "common stock" in title:
            rows.append((title, roles["TradingSymbol"], roles["SecurityExchangeName"]))
    ((title, symbol, venue),) = rows
    check(
        symbol == doc["symbol"].lower()
        and doc["security_id"].lower() == f"{doc['issuer']}:{venue}:common",
        "security",
    )
    return dict(title=title, symbol=symbol, venue=venue)


def movements(ledger, parent):
    from .earnings import COMPONENTS

    check(all(parent[k] for k in ("equity", "shares", "opening", "closing")), "incomplete rolls")
    f = ledger.fields
    retirement = "StockRepurchasedAndRetiredDuringPeriodValue"
    net = ledger.read("NetIncomeLoss", RETAINED)
    oci = ledger.read("OtherComprehensiveIncomeLossNetOfTaxPortionAttributableToParent", OCI)
    check(net.value == f["net"].value and oci.value == f["oci"].value, "gross or OCI")
    incremental = ledger.read(
        "IncrementalCommonSharesAttributableToShareBasedPaymentArrangements", shares=True
    )
    check(incremental.value + f["basic"].value == f["diluted"].value, "award tie")
    paths = (
        (
            CAPITAL,
            [
                (1, ledger.read("StockIssuedDuringPeriodValueNewIssues", CAPITAL)),
                (-1, ledger.read(retirement, CAPITAL)),
                (1, ledger.read(COMP, CAPITAL)),
                (-1, ledger.read("StockholdersEquityOther", CAPITAL)),
            ],
        ),
        (
            RETAINED,
            [
                (1, net),
                (-1, ledger.read("DividendsCommonStockCash", RETAINED)),
                (-1, ledger.read(retirement, RETAINED)),
            ],
        ),
        (OCI, [(1, oci)]),
    )
    result = {}
    for component, (axis, terms) in zip(COMPONENTS, paths, strict=True):
        start, end = [
            ledger.read("StockholdersEquity", axis, stock=t) for t in (ledger.open, ledger.end)
        ]
        check(
            str(start.value) == parent["opening"][component]["value"]
            and str(end.value) == parent["closing"][component]["value"],
            "statement columns",
        )
        check(start.value + sum(sign * c.value for sign, c in terms) == end.value, "component roll")
        result[component] = [describe(start), *[describe(c, s) for s, c in terms], describe(end)]
    refs = {}
    for row in [
        *result.values(),
        [describe(incremental)],
        parent["equity"].values(),
        parent["shares"].values(),
    ]:
        for term in row:
            for i in term["ordinals"]:
                r = ledger.refs[i]["row"]
                check(r["locator"] and r["decimals"] and r["unit"], "locator")
                refs[str(i)] = {
                    k: r[k] for k in ("locator", "context", "unit", "decimals", "scale", "concept")
                }
    return dict(components=result, refs=refs, incremental=describe(incremental))


def inspect(doc, ledger, raw, hist, parent):
    tree = primary_xml(raw)
    identity = dict(
        accession=doc["accession"],
        issuer=doc["issuer"],
        security=doc["security_id"],
        source=hist["source"],
        primary=hashlib.sha256(raw).hexdigest(),
        parent=parent["id"],
        eps=hist["role"],
        opening=ledger.open,
        closing=ledger.end,
        cutoff=doc["valid_from"],
        available=hist["available"],
        currency="USD",
        split=parent["references"]["last_split"],
    )
    if hist["allocation"]:
        return dict(
            identity=identity,
            reason="Competing allocation in the basic EPS note. Resolve dividend equivalents, vesting and settlement.",
        )
    try:
        evidence = dict(cover=registered(tree, doc), roll=movements(ledger, parent))
        links = {
            key: exhibit(tree, label, doc["issuer"])
            for key, label in (
                ("charter", "articles of incorporation"),
                ("description", "description of securities"),
            )
        }
        check(
            all(link["filed"] <= identity["available"] for link in links.values()),
            "future incorporation",
        )
        check(
            not (set(doc["normalization"]["issues"]) - {"note_less_declared", "payable"}),
            "disputed attribution",
        )
        return dict(identity=identity, evidence=evidence, links=links)
    except ERRORS:
        return dict(
            identity=identity,
            reason="Require the registered class, full movement schedule and incorporated instruments.",
        )


def scope_matches(record, identity):
    return (
        record["security"] == identity["security"]
        and record["through"] == identity["closing"]
        and date.fromisoformat(record["terms_from"]) <= date.fromisoformat(identity["opening"])
    )


def rights(folder, snapshot, exports=None):
    """A separately pinned human assessment with citations, never a generic class URL."""
    from .observations import instant

    key = digest(snapshot)
    record = pinned(folder)[key]
    folder = folder.parent
    check(record["snapshot"] == key and record["policy"] == "reported-common-1", "stale review")
    body = {k: v for k, v in record.items() if k != "id"}
    check(digest(body) == record["id"], "changed review")
    identity = snapshot["identity"]
    check(scope_matches(record, identity), "class date")
    review = record["amendments"]
    if isinstance(review, dict):
        # Reproduce the amendment search on the same submissions vintage.
        _, sub, ids = exports[identity["issuer"]]
        rows = sub["filings"]["recent"]
        events = [
            [day, rows["accessionNumber"][i], rows["items"][i]]
            for i, day in enumerate(rows["filingDate"])
            if identity["opening"] <= day <= identity["cutoff"]
            and rows["form"][i] in ("8-K", "8-K/A")
            and {"3.02", "3.03", "5.03"}.intersection(rows["items"][i].split(","))
        ]
        check(
            ids[1] == review["source"] and events == review["events"] and review["assessment"],
            "amendment review",
        )
    else:
        check(False, "require dated submissions review")
    documents = {}
    for name, link in snapshot["links"].items():
        receipt = record["documents"][name]
        link_for(link["url"], identity["issuer"], receipt["url"])
        instant(receipt["observed"])
        raw = member(folder, receipt)
        check(instant(receipt["observed"]) <= instant(record["observed"]), "review time")
        from lxml import html

        documents[name] = text(html.fromstring(raw, parser=html.HTMLParser(no_network=True)))
    check(set(record["dates"]) == {identity["opening"], identity["closing"]}, "review periods")
    for day in (identity["opening"], identity["closing"]):
        conclusions = record["dates"][day]
        check(set(conclusions) == set(CATEGORIES), "incomplete coverage")
        used = set()
        for category, finding in conclusions.items():
            check(category != "outside" or finding["scope"] == "outside parent", "parent scope")
            check(
                (
                    category == "outside"
                    or finding["scope"] in ("within common", "no separate reported allocation")
                )
                and finding["economic"]
                and finding["rationale"]
                and finding["citations"],
                "unresolved allocation",
            )
            for citation in finding["citations"]:
                used.add(citation["source"])
                passage = citation["passage"]
                check(
                    passage.strip() and documents[citation["source"]].count(passage) == 1,
                    "missing rights locator",
                )
        check(used == set(documents), "missing instrument")
    check(
        record["amendments"] and record["identity_basis"],
        "rights history",
    )
    return record


def attribute(doc, ledger, raw, hist, parent, folder, exports=None):
    snapshot = inspect(doc, ledger, raw, hist, parent)
    result = dict(
        version="reported-common-1",
        snapshot=snapshot,
        key=digest(snapshot),
        opening=None,
        closing=None,
        forecast_eligible=False,
        review=None,
        reason=snapshot.get(
            "reason", "Verify current incorporated rights and allocation at both balance dates."
        ),
    )
    if "links" in snapshot:
        try:
            record = rights(folder, snapshot, exports)
        except ERRORS:
            pass
        else:
            result.update(
                opening=parent["equity"]["opening"]["value"],
                closing=parent["equity"]["book"]["value"],
                review=record,
                reason="Reported allocation only. Review economic dilution, awards and distributions before forecasting.",
            )
    return dict(result, id=digest(result))


def lines(result):
    if result["closing"]:
        yield f"Reported common book in USD · {result['opening']} to {result['closing']}."
        yield result["review"]["identity_basis"]
        history = result["review"]["amendments"]
        yield history["assessment"] if isinstance(history, dict) else history
        for day, items in result["review"]["dates"].items():
            for category, finding in items.items():
                yield f"{day} · {category} · {finding['scope']}. {finding['rationale']} {finding['economic']}"
    else:
        yield "Reported common book withheld."
        if "evidence" in result["snapshot"]:
            yield "The class, three component rolls and award count tie. Obtain both incorporated documents and a dated allocation review."
    yield result["reason"]
    for link in result["snapshot"].get("links", {}).values():
        yield f"Incorporated {link['filed']} · {link['url']}"
