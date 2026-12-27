"""Rebuild two supported one-year research cases, then price both frozen claims."""

import re
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

from . import bulk_close, earnings_power, growth_changes, required_growth, sustainability
from .annual_checks import load_exports
from .annual_evidence import cover
from .annual_notes import primary_xml, text
from .annual_screen import read
from .assessment import load, store
from .coverage import index, pinned
from .edgar import available
from .event_evidence import Sources, effects
from .filing_history import Submissions, window
from .financial_inventory import index as run_index
from .financial_store import require
from .financing import carry
from .forecast_bridge import distribution, selected_events, shares
from .history import digest
from .inline_inventory import member
from .method_contract import Method
from .quarter_roles import primary
from .screen_context import observation

GROWTH = Method(
    "penman",
    "growth-1",
    ("filed common proxy", "dated one-year policy"),
    ("profile", "persistence"),
    "Assisted level residual earnings on the filed common proxy",
)


def same_primary(a, b):
    if a == b:
        return True
    # The host may rotate the path of the final empty script tag. No XML normalization.
    end = (
        rb'<script type="text/javascript"  src="(/[A-Za-z0-9_/-]+)"></script></body>\s*</html>\s*\Z'
    )
    x, y = re.search(end, a), re.search(end, b)
    return bool(x and y and a[: x.start(1)] == b[: y.start(1)] and a[x.end(1) :] == b[y.end(1) :])


def check_actions(rows):
    for row in rows:
        if row["form"].startswith("8-K"):
            tokens = {s.strip() for s in row["items"].split(",")}
            require(
                all(re.fullmatch(r"\d\.\d\d", s) for s in tokens)
                and not tokens.intersection({"3.01", "3.02", "3.03", "5.03", "4.02"}),
                "review class rights or restatement",
            )


def comparable(a, b):
    require(
        a["cutoff"] < b["cutoff"] and a["profile"]["security"] == b["profile"]["security"],
        "distinct chronological dates on one security required",
    )
    x, y = a["interim"], b["interim"]
    require(
        a["freeze"] != b["freeze"]
        and a["forecast"] != b["forecast"]
        and x["quarter"]["end"] == y["prior"]["end"]
        and a["forecast"]["end"] == y["quarter"]["end"]
        and x["stock"]["book"] == y["roll"]["opening"]
        and a["support"]["class_key"] == b["support"]["class_key"]
        and a["statement"]["identity"]["split"]
        == b["statement"]["identity"]["split"]
        <= x["prior"]["end"]
        and a["cutoff"] < b["history"]["interim"]["available"] <= b["cutoff"],
        "incomparable periods or rights",
    )
    old, new = x["quarter"]["flows"], y["prior"]["flows"]
    require(
        old.keys() == new.keys() and all(old[k] == new[k] for k in old if k != "note"),
        "review revised interim flows",
    )
    return dict(
        original_note=old["note"],
        repeated_note=new["note"],
        declaration=old["dividends"],
        note_revision=new["note"] - old["note"],
        basis="Equity declarations determine payout. The comparative note revision is separate. Do not deduct the payable again.",
    )


def catalog(db, root, config, plan, vintage, profile):
    """Recheck a separately observed receipt of the exact submission bytes."""
    issuer = profile["issuer"]
    (addr,) = plan["lookup"]
    rec = db.get(addr, vintage)
    meta = rec["data"]
    path = Path(config["submissions"])
    raw = db.raw(addr, vintage)
    require(
        raw == path.read_bytes()
        and rec["kind"] == "source"
        and meta["origin"] == "SEC-EDGAR"
        and meta["url"] == f"https://data.sec.gov/submissions/CIK{issuer}.json",
        "catalog vintage",
    )
    receipt = {k: meta[k] for k in ("url", "sha256", "observed")}
    pointer = store(root, "catalog", {issuer: dict(receipt, pages={})})
    sub = Submissions(raw, root / "catalog" / (pointer + ".json"))
    return sub, addr


def boundary_evidence(config, r, event, src, catalog_id, cover_id):
    """Inspect an explicitly scoped, unresolved quarter-end item without crediting a primary."""
    at = r["cutoff"]
    path = config.get("boundary", {}).get(at)
    require(path, "unreviewed intervening event")

    from lxml import html

    from .quarter_roles import day_label

    j = pinned(Path(path))
    record = src.rows[event["acc"]]
    p = r["profile"]
    quarter = r["interim"]["quarter"]
    proxy = src.sources["proxy"]
    require(
        j["schema"] == "boundary-event-1"
        and j["mode"] == "assisted"
        and j["security"] == p["security"]
        and j["cutoff"] == at
        and j["filing"] == record
        and j["freeze"] == digest(r)
        and j["catalog"] == catalog_id
        and j["cover"] == cover_id
        and j["quarter"] == p["quarter"]
        and j["eps"] == quarter["common"]["role"]
        and j["proxy"] == proxy["receipt"]["sha256"]
        and j["scope"].strip()
        and j["invalidate"].strip()
        and record["form"] == "8-K"
        and record["items"] == "5.02"
        and quarter["start"] <= record["reportDate"] < record["filingDate"] == quarter["end"]
        and event["day"] < proxy["day"] <= r["history"]["interim"]["available"] <= at,
        "unreviewed intervening event",
    )
    content = text(
        html.fromstring(
            member(src.folder, proxy["receipt"]), parser=html.HTMLParser(no_network=True)
        )
    )
    name = j["identifier"]
    count = j["deferred"]
    portion = j["partial"]
    require(
        j["director"].split()[-1] == name.split()[-1]
        and type(count) is int
        and type(portion) is int
        and 0 < portion <= count,
        "deferred shares",
    )
    lines = [
        j["director"]
        + " is not seeking re-election and his board service will end on the date of the annual meeting.",
        "accounts in the plan are distributed in shares of",
        "payments either in installments beginning on separation from board service or in a lump sum",
        name
        + f" elected to defer his cash and stock compensation. the compensation deferred converted into {portion:,} shares of our common stock.",
    ]
    heading = (
        "includes shares credited under the deferred compensation plan for non-employee directors that may be distributable within 60 days of "
        + day_label(quarter["end"])
        + ":"
    )
    require(
        lines[0] in content
        and all(content.count(x) == 1 for x in lines[1:] + [heading])
        and (name + f", {count:,}.") in content.split(heading)[1].split("(3)")[0],
        "deferred shares",
    )
    return dict(
        id=Path(path).stem,
        record=record,
        available=event["day"],
        proxy=proxy["acc"],
        deferred=count,
        period_credit=portion,
        citations=[digest(x) for x in lines + [heading]],
        scope=j["scope"],
        invalidate=j["invalidate"],
        primary_verified=False,
    )


def event_review(config, r, sub, registered, annual, catalog_id, cover_id):
    """Scope only the subsequent event checks. No certificate of earlier charter continuity."""
    path = Path(config["events"])
    at = r["cutoff"]
    p = r["profile"]
    issuer = p["issuer"]
    (entry,) = [
        x["event_review"]
        for x in pinned(path).values()
        if x["event_review"]["security"] == p["security"] and x["event_review"]["through"] == at
    ]
    require(entry["submissions"] == sub.sha and entry["status"] == "resolved", "event decision")
    period = r["anchors"]["at"]
    start = min(
        r["statement"]["identity"]["closing"],
        *(s["accepted"][:10] for s in entry["sources"].values()),
    )
    (terms,) = [
        x
        for x in pinned(Path(config["terms"])).values()
        if x["id"] == r["proxy"]["terms"]["review"]
    ]
    amendment = terms["amendments"]
    require(amendment["source"] == sub.sha and amendment["assessment"].strip(), "terms review")
    start = min([start] + [e[0] for e in amendment["events"]])
    full = window(sub, issuer, start, at, sub.sha)
    covered = window(sub, issuer, period, at, sub.sha)
    events = selected_events(covered, period)
    # A pre-annual bylaw item needs both a scoped human disposition and affirmative exhibit evidence.
    reviewed_links = []
    remaining = dict(full.rows)
    for filed, acc, items in amendment["events"]:
        action = remaining.pop(acc)
        require(
            action["filingDate"] == filed
            and action["form"] == "8-K"
            and action["items"] == items
            and {x.strip() for x in items.split(",")} == {"5.03", "9.01"}
            and available(filed, action["acceptanceDateTime"])
            <= r["statement"]["identity"]["available"],
            "unreviewed rights",
        )
        links = primary_xml(annual).xpath('//*[local-name()="a"]')
        (url,) = [
            n.get("href")
            for n in links
            if "/" + acc.replace("-", "") + "/" in n.get("href", "") and "bylaws" in text(n)
        ]
        require(
            any(
                n.get("href") == terms["documents"]["charter"]["url"]
                and "articles of incorporation" in text(n)
                for n in links
            ),
            "charter link",
        )
        reviewed_links.append(url)
    check_actions(remaining.values())
    require(
        [x["acc"] for x in events if x["form"].startswith("10-")] == [p["quarter"]],
        "intervening financials",
    )
    # Reuse the source verifier with a new bounded filing window. No old decision is reissued.
    src = SimpleNamespace(
        folder=path.parent,
        issuer=issuer,
        cutoff=at,
        rows=full.rows,
        decision=entry,
        sources=entry["sources"],
        used={},
        links={},
        snapshot=dict(
            identity=r["statement"]["identity"], cover=registered, period=period, events=events
        ),
    )
    src.read = Sources.read.__get__(src)
    reviewed = effects(src)
    require(
        digest(reviewed) == entry["terms_id"]
        and set(src.used) == set(src.sources)
        and entry["award_terms"] == reviewed["plan"]
        and entry["award_effect"] == "model-net-settlement",
        "event terms changed",
    )
    verified = {record["acc"] for record in src.used.values()}
    unresolved = None
    for event in events:
        if event["acc"] in verified or event["acc"] == p["quarter"]:
            continue
        if event["items"] == "5.02" and unresolved is None:
            unresolved = boundary_evidence(config, r, event, src, catalog_id, cover_id)
            continue
        tokens = {t.strip() for t in event["items"].split(",")}
        require(
            event["form"] == "8-K"
            and event["day"] == r["history"]["interim"]["available"]
            and "2.02" in tokens
            and tokens <= {"2.02", "7.01", "9.01"},
            "unreviewed intervening event",
        )
    result = dict(
        links=reviewed_links,
        unresolved=unresolved,
        amendment=amendment,
        reviewed=reviewed,
        events=events,
        window=full.proof,
        decision=digest(entry),
    )
    if "financing" in reviewed:
        terms = reviewed["financing"]
        f = r["forecast"]
        require(
            terms["equity"] == f["opening"] and period < terms["settled"] <= at,
            "financing date or book",
        )
        scenarios = {}
        for label, deploy in (("reserve", terms["short"]), ("idle", "0")):
            schedule = carry(
                terms,
                at,
                Decimal(str(f["tax"])),
                deployment=Decimal(deploy),
                reset=Decimal(terms["short"]),
            )
            stub = schedule["schedule"][0]
            scenarios[label] = dict(
                stub=stub,
                following=schedule["schedule"][1],
                following_effect=float(schedule["schedule"][1]["net"]) / f["shares"],
                deployment=deploy,
                reset=terms["short"],
                earnings_effect_per_share=float(stub["net"]) / f["shares"],
            )
        result["financing_stress"] = scenarios
    return result


def support(db, root, config, plan, vintage, r):
    p = r["profile"]
    issuer = p["issuer"]
    at = r["cutoff"]
    sub, lookup = catalog(db, root, config, plan, vintage, p)
    exports = load_exports([[Path(config[k]) for k in ("facts", "submissions")]])
    raw, tree, item, name = primary(Path(config["interim"]), issuer, exports, p["quarter"], at)
    doc = plan["cover"]
    require(
        doc["state"] == "verified"
        and doc["report"]["acc"] == p["quarter"]
        and doc["report"]["primary"] == name,
        "unverified cover",
    )
    key = doc["sources"][name]
    receipt = db.get(key, at)["data"]
    require(
        receipt["identity"]["issuer"] == issuer
        and receipt["identity"]["accession"] == p["quarter"]
        and receipt["url"] == item["receipt"]["url"]
        and same_primary(db.raw(key, at), raw),
        "cover mismatch",
    )
    manifest = Path(config["manifest"])
    (chain,) = index(pinned(manifest))[r["symbol"], at]["chain"]
    annual = member(manifest.parent, chain["files"][chain["primary"]])
    first, latest = cover(primary_xml(annual), p), cover(tree, p)

    def claim(ident):
        return [issuer, ident["venue"], ident["symbol"], ident["title"].replace(" ", "")]

    require(
        claim(first) == claim(latest)
        and p["security"].lower() == issuer + ":" + latest["venue"] + ":common"
        and not r["earnings"]["allocation"]
        and r["earnings"]["common"] == r["earnings"]["gross"]
        and r["proxy"]["terms"]["review"],
        "dated class",
    )
    for acc in (p["accession"], p["quarter"]):
        fact = window(sub, issuer, r["statement"]["identity"]["closing"], at, sub.sha).rows[acc]
        require(available(fact["filingDate"], fact["acceptanceDateTime"]) <= at, "cutoff")
    period = r["anchors"]["at"]
    payment = distribution(tree, period, at)
    div = r["interim"]["dividend"]
    require(
        payment["dates"] == [div[k] for k in ("declared", "record", "paid")]
        and float(payment["per_share"]) == div["dps"]
        and payment["note"] == r["interim"]["quarter"]["flows"]["note"],
        "distribution basis",
    )
    return dict(
        annual=first,
        quarter=latest,
        class_key=claim(latest),
        cover=key,
        receipt=receipt["sha256"],
        original=item["receipt"]["sha256"],
        catalog=lookup,
        intake=plan["status"],
        prior_gap=plan.get("gap"),
        entitlement=payment,
        later_count=shares(tree, issuer, period, r["history"]["interim"]["available"]),
        subsequent=event_review(config, r, sub, latest, annual, lookup, key),
    )


def freeze(db, folder, config, plan, vintage, symbol, at):
    # Build on the earlier assisted research profile. Do not turn an intake gap into an approval.
    require("market" not in config and "bulk_close" not in config, "keep prices separate")
    scoped = dict(
        config,
        profiles=[p for p in config["profiles"] if p["symbol"] == symbol and p["through"] == at],
        persistence={at: config["persistence"][at]},
    )
    require(len(scoped["profiles"]) == 1, "one dated profile required")
    report = earnings_power.build(scoped, symbol, at, "screening")
    require(
        report["status"] == "indicative" and not report["purchase_eligible"],
        "unsupported financial basis",
    )
    facts = support(db, folder, scoped, plan, vintage, report)
    financial = {
        k: report[k]
        for k in (
            "symbol",
            "cutoff",
            "currency",
            "claim",
            "earnings",
            "statement",
            "history",
            "interim",
            "adjustment",
            "proxy",
        )
    }
    stress = facts["subsequent"].pop("financing_stress", None)
    financial.update(schema="filed-common-1", support=facts)
    key = store(folder, "financial", financial)
    ident = dict(security=report["profile"]["security"], cutoff=at)
    # Keep the original freeze unchanged, including its historical method version.
    frozen = store(folder, "forward", report)
    output = dict(forecast=report["forecast"], anchors=report["anchors"], financing_stress=stress)
    scenario = dict(profile=digest(report["profile"]), persistence=scoped["persistence"][at])
    result = GROWTH.result(key, at, ident, scenario, record=frozen, output=output)
    result["input_schema"] = financial["schema"]
    binding = store(folder, "reviews", result)
    report.update(
        freeze=frozen, financial=key, binding=binding, support=facts, financing_stress=stress
    )
    count = report["forecast"]["shares"]
    scenarios = {"cover": facts["later_count"]["shares"]}
    gap = facts["subsequent"]["unresolved"]
    if gap:
        scenarios["deferred"] = count + gap["deferred"]
    report["share_tests"] = {
        name: [x["dated"] * (count / new_count - 1) for x in report["anchors"]["rows"]]
        for name, new_count in scenarios.items()
    }
    report["challenge"] = sustainability.assess(scoped, report)
    return report


def price(path, folder, config, r):
    at = r["cutoff"]
    security = r["profile"]["security"]
    result = load(folder, "reviews", r["binding"])
    frozen = load(folder, "forward", r["freeze"])
    require(
        result["record"] == r["freeze"]
        and result["financial"] == r["financial"]
        and result["security"] == security
        and result["cutoff"] == at
        and all(result["output"][k] == r[k] for k in ("forecast", "anchors", "financing_stress"))
        and all(frozen[k] == r[k] for k in frozen),
        "changed freeze",
    )
    require(
        load(folder, "financial", r["financial"])["support"] == r["support"], "changed evidence"
    )
    r["tier"] = "D"
    try:
        require(path, "no price file")
        config_price = read(path)
        o = config_price["bulk_close"]
        require(
            o["policy"] == bulk_close.POLICY
            and config_price["issuers"][r["profile"]["issuer"]]["price_allowed"] is True
            and config_price["issuers"][r["profile"]["issuer"]]["metrics_allowed"] is True,
            "permission",
        )
        root = Path(o["root"])
        pointer = load(root, "imports", o["index"])[security][at]
        receipt = load(root, "receipts", pointer)
        require(
            receipt["security"] == security and receipt["symbol"] == r["symbol"], "quote identity"
        )
        bulk_close.eligible_session(at, receipt["date"], r["history"]["interim"]["available"])
        q = bulk_close.resolve(receipt, o["grants"], policy=o["policy"])
        require(
            q["tier"] == "A" and q["entitlement"] == "unchanged",
            "review matched origins and payout",
        )
        original = observation(dict(config, market=config_price["market"]), r)
        require(
            original
            and all(
                original[k] == q[k]
                for k in ("basis", "close", "session", "last_split", "security_id", "currency")
            ),
            "price disagreement",
        )
        required_growth.match(
            {}, r, verified_quote=dict(q, source=pointer, corroboration=original["source"])
        )
        if "market" in r:
            r["tier"] = q["tier"]
    except (ValueError, KeyError, TypeError, OSError, ArithmeticError):
        r["warnings"].append(
            "Price withheld. Recheck the two origins, local grants, session and ex-payable basis."
        )
    r["reading"] = sustainability.interpret(r)


def pair(db, config, run, symbol, dates, output, prices):
    require(len(dates) == 2 and dates[0] < dates[1], "two increasing dates")
    _, vintage, entries = run_index(db, run)
    inputs = read(config["growth"])
    require(read(inputs["annual"])["metrics_allowed"] is True, "financial rights")
    rows = [freeze(db, output, inputs, entries[symbol, at][1], vintage, symbol, at) for at in dates]
    before, after = rows
    note = comparable(before, after)
    require(
        before["proxy"]["terms"]["references"]["charter"]["url"]
        == after["proxy"]["terms"]["references"]["charter"]["url"]
        and before["support"]["subsequent"]["links"] == after["support"]["subsequent"]["links"],
        "changed instrument references",
    )
    require(
        date.fromisoformat(before["forecast"]["start"])
        == date.fromisoformat(after["interim"]["prior"]["end"]) + timedelta(days=1),
        "overlap",
    )
    actual = after["interim"]["trailing"]
    outcomes = {
        k: dict(
            forecast=before["forecast"][k],
            actual=actual[k],
            variance=actual[k] - before["forecast"][k],
        )
        for k in ("sales", "operating")
    }
    for row in rows:
        price(prices, output, inputs, row)
    changes = growth_changes.changes(before, after)
    return dict(
        schema="paired-research-1",
        run=run,
        level="indicative",
        purchase_eligible=False,
        rows=rows,
        revision=note,
        realized=outcomes,
        changes=changes,
        counts=dict(reviews=len(rows), matches=sum("market" in x for x in rows)),
    )
