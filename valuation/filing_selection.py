"""Opt-in filing plan from issuer leads. A lead cannot authorize a security claim."""

import re
from collections import defaultdict

from .financial_store import day, require, scope
from .ledger_admission import DEI, XBRL
from .ledger_transform import choose


def select(reports, at):
    """Choose actual fiscal boundaries, keep events and revisions distinct from statements."""
    eligible, rejected, keys = [], {}, set()
    for r in reports:
        if day(r["available"]) > day(at):
            rejected[r["acc"]] = "after cutoff"
            continue
        if r["form"] in ("10-K", "10-Q"):
            key = (r["form"], day(r["end"]))
            require(key not in keys and key[1] <= at, "ambiguous statement period")
            keys.add(key)
        eligible.append(r)
    slots = choose(eligible)
    roles = {role: pair[0]["acc"] for role, pair in slots.items()}
    statements = [r for r in eligible if r["form"] in ("10-K", "10-Q")]
    latest = max(statements, key=lambda r: r["end"], default=None)
    missing = sorted({"annual", "previous", "oldest"} - roles.keys())
    if latest and latest["form"] == "10-Q":
        missing.extend(sorted({"current", "prior"} - roles.keys()))
    required = {acc: role for role, acc in roles.items()}
    if latest:
        required.setdefault(latest["acc"], "cover")
    for r in eligible:
        acc = r["acc"]
        if acc in required:
            continue
        if r["form"].endswith("/A"):
            required[acc] = "amendment review"
        elif latest and r["form"] == "8-K" and r["available"] >= latest["end"]:
            required[acc] = "subsequent event review"
        else:
            rejected[acc] = "outside statement slots or before latest period end"
    return dict(
        roles=roles,
        cover=latest and latest["acc"],
        required=required,
        missing=missing,
        rejected=rejected,
    )


def common_among_notes(root, namespaces, matches, cik, end):
    """Resolve only an explicit common class alongside distinctly named debt."""
    from .statement_views import gaap

    def qualified(text):
        prefix, sep, name = text.partition(":")
        require(sep and len(namespaces.get(prefix, ())) == 1, "unconfirmed symbol")
        return "{" + next(iter(namespaces[prefix])) + "}" + name

    member = "{http://xbrl.org/2006/xbrldi}explicitMember"
    require(len({v.get("SecurityExchangeName") for _, v in matches}) == 1, "unconfirmed symbol")
    common = []
    starts = set()
    for ref, v in matches:
        candidates = [c for c in root.iter(XBRL + "context") if c.get("id") == ref]
        require(ref and len(candidates) == 1, "unconfirmed symbol")
        c = candidates[0]
        ids = c.findall(f"{XBRL}entity/{XBRL}identifier")
        axes = c.findall(f"{XBRL}entity/{XBRL}segment/{member}")
        start = c.findtext(f"{XBRL}period/{XBRL}startDate")
        require(
            len(ids) == 1
            and (ids[0].text or "").strip() == cik
            and ids[0].get("scheme") in ("http://www.sec.gov/CIK", "https://www.sec.gov/CIK")
            and start
            and day(start) <= end
            and c.findtext(f"{XBRL}period/{XBRL}endDate") == end
            and c.find(XBRL + "scenario") is None
            and len(axes) == 1
            and len(c.findall(f"{XBRL}entity/{XBRL}segment/*")) == 1
            and gaap(qualified(axes[0].get("dimension", ""))) == "StatementClassOfStockAxis",
            "unconfirmed symbol",
        )
        starts.add(start)
        name = qualified((axes[0].text or "").strip())
        title = v.get("Security12bTitle", "")
        if gaap(name) == "CommonStockMember" and re.fullmatch(
            r"common stock(?:, \$[0-9.]+ par value per share)?", title, re.I
        ):
            common.append((ref, v))
        else:
            require(
                re.fullmatch(r"\d+(?:\.\d+)?% Notes due \d{4}", title, re.I)
                and re.fullmatch(r"Notes[A-Za-z0-9]+Due[A-Za-z0-9]+Member", name.split("}")[-1]),
                "unconfirmed symbol",
            )
    require(len(starts) == 1 and len(common) == 1, "unconfirmed symbol")
    return common


def cover_fields(raw, symbol, cik, end, at, source):
    """Join exchange, symbol and registered title in one issuer-period context."""
    from io import BytesIO
    from xml.etree import ElementTree as ET

    require(day(end) <= day(at) and source and b"<!ENTITY" not in raw, "listing evidence")
    parser = ET.iterparse(BytesIO(raw), events=("start-ns", "end"))
    namespaces = defaultdict(set)
    for event, value in parser:
        if event == "start-ns":
            prefix, uri = value
            namespaces[prefix].add(uri)
    root = parser.root
    fields = defaultdict(dict)
    for node in root.iter("{http://www.xbrl.org/2013/inlineXBRL}nonNumeric"):
        prefix, _, name = node.get("name", "").partition(":")
        if name not in ("TradingSymbol", "SecurityExchangeName", "Security12bTitle"):
            continue
        require(
            len(namespaces[prefix]) == 1
            and re.fullmatch(DEI, next(iter(namespaces[prefix])))
            and not node.get("continuedAt"),
            "cover field",
        )
        values = fields[node.get("contextRef")]
        value = " ".join("".join(node.itertext()).split())
        require(value and values.get(name, value) == value, "competing cover facts")
        values[name] = value
    matches = [
        (k, v) for k, v in fields.items() if v.get("TradingSymbol", "").upper() == symbol.upper()
    ]
    if len(matches) > 1:
        matches = common_among_notes(root, namespaces, matches, cik, end)
    require(len(matches) == 1, "unconfirmed symbol")
    ref, v = matches[0]
    contexts = [c for c in root.iter(XBRL + "context") if c.get("id") == ref]
    require(ref and len(contexts) == 1, "listing context")
    context = contexts[0]
    ids = context.findall(f"{XBRL}entity/{XBRL}identifier")
    require(
        len(ids) == 1
        and (ids[0].text or "").strip() == cik
        and ids[0].get("scheme") in ("http://www.sec.gov/CIK", "https://www.sec.gov/CIK")
        and context.findtext(f"{XBRL}period/{XBRL}endDate") == end,
        "different listing context",
    )
    require(v.get("Security12bTitle") and v.get("SecurityExchangeName"), "incomplete cover")
    return ref, v


def listing(raw, symbol, cik, end, at, source):
    ref, v = cover_fields(raw, symbol, cik, end, at, source)
    title = v["Security12bTitle"]
    exchange = v.get("SecurityExchangeName", "").casefold()
    venues = {
        "nyse": "NYSE",
        "new york stock exchange": "NYSE",
        "the new york stock exchange": "NYSE",
        "nasdaq": "Nasdaq",
        "the nasdaq stock market llc": "Nasdaq",
        "the nasdaq stock market": "Nasdaq",
        "the nasdaq global select market": "Nasdaq",
        "nasdaq global select market": "Nasdaq",
    }
    require(
        exchange in venues
        and re.search(r"\bcommon (stock|shares)\b", title, re.I)
        and not re.search(r"preferred|warrant|depositary|units?|rights?", title, re.I),
        "unsupported listing",
    )
    cls = re.search(r"\bclass\s+([a-z0-9-]+)", title, re.I)
    require(cls or not re.search(r"\b(class|series)\b", title, re.I), "ambiguous class")
    return dict(
        issuer=cik,
        venue=venues[exchange],
        instrument="share",
        title=title,
        context=ref,
        claim="class " + cls[1].upper() if cls else "common",
        reviewed=True,
        source=source,
        aliases=[symbol],
        since=at,
        through=at,
    )


def discover(intake, row, cfg):
    """Use a private symbol directory for lookup only. Admit the original before binding."""
    at, symbol = row["cutoff"], row["input"]
    candidates = {
        v["issuer"]
        for v in cfg["directory"]
        if symbol.upper() in {a.upper() for a in v["aliases"]}
        and day(v["since"]) <= at <= day(v["through"])
    }
    require(len(candidates) == 1, "alias")
    cik = candidates.pop()
    catalog = intake.catalog(cik, at, cfg["since"], cfg["vintage"])
    plan = select(catalog["reports"], at)
    row.update(selection=plan, catalog=catalog, candidate=cik)
    require(plan["cover"], "missing_original")
    # Until the cover checks pass, this manifest has no security and cannot feed accounts.
    preliminary = dict(
        catalog,
        identity=dict(issuer=cik, cutoff=at),
        reports=[r for r in catalog["reports"] if r["acc"] == plan["cover"]],
    )
    probe = intake._members(preliminary, [plan["cover"]])
    item = next(d for d in probe["documents"] if d["requested"])
    row["cover"] = item
    if item["state"] != "verified":
        row.update(status="withheld", gap=item["gap"])
        return
    r = item["report"]
    uid = item["sources"][r["primary"]]
    raw = intake.db.raw(uid, at)
    if "lookup" in row:
        ref, fields = cover_fields(raw, symbol, cik, r["end"], at, uid)
        row["verified_issuer"] = dict(issuer=cik, source=uid, context=ref, fields=fields)
    identity = listing(raw, symbol, cik, r["end"], at, uid)
    row["identity"] = identity
    lead = dict(catalog, identity=scope(identity, symbol, at))
    row["lead"] = lead
    full = cfg.get("depth", "statements")
    changes = [
        r["acc"]
        for r in catalog["reports"]
        if r["available"] >= item["report"]["available"]
        and r["form"].startswith("8-K")
        and {"3.01", "3.03"} & {i.strip() for i in r["items"].split(",")}
    ]
    if changes:
        row.pop("identity")
        row.pop("lead")
        row["changes"] = changes
        raise ValueError("alias")
    require(full in ("cover", "statements"), "depth")
    requested = list(plan["required"]) if full == "statements" else [plan["cover"]]
    manifest = intake.collect(lead, requested, components=cfg.get("components", False))
    row.update(manifest=manifest, status="inventoried")
