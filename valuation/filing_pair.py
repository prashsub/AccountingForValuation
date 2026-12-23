"""Offline Reading International pair check. Intentionally limited to these two filings."""

import hashlib
import re
import xml.etree.ElementTree as ET
from datetime import datetime
from decimal import Decimal
from io import BytesIO
from zoneinfo import ZoneInfo

from .edgar import available
from .history import digest
from .observations import Observation, Provenance, instant
from .selection import Request, select

FILES = (
    ("0000716634-24-000025", "10-Q", "2024-08-14", "rdi-20240630x10q"),
    ("0000716634-25-000004", "10-Q/A", "2025-03-31", "rdi-20240630x10qa"),
)
END = "2024-06-30"
CIK = "0000716634"
MEASURES = (("Liabilities", None), ("ProfitLoss", "2024-04-01"), ("ProfitLoss", "2024-01-01"))
PREVIOUS = (("srt:RestatementAxis", "srt:ScenarioPreviouslyReportedMember"),)
CHANGE = (("srt:RestatementAxis", "srt:RestatementAdjustmentMember"),)
IX = "{http://www.xbrl.org/2013/inlineXBRL}"
X = "{http://www.xbrl.org/2003/instance}"
MEMBER = "{http://xbrl.org/2006/xbrldi}explicitMember"
GAAP = "http://fasb.org/us-gaap/2024"
DEI = "http://xbrl.sec.gov/dei/2024"
LINK = "{http://www.xbrl.org/2003/linkbase}"


def require(ok, why):
    if not ok:
        raise ValueError(why)


def xml(data, *, facts=False):
    require(
        b"<!ENTITY" not in data and b"\0" not in data, "unsupported XML encoding or declaration"
    )
    expected = {
        "iso4217": "http://www.xbrl.org/2003/iso4217",
        "us-gaap": GAAP,
        "srt": "http://fasb.org/srt/2024",
        "dei": DEI,
    }
    try:
        it = ET.iterparse(BytesIO(data), events=("start-ns", "end"))
        seen = set()
        for event, item in it:
            if event == "start-ns" and item[0] in expected:
                require(item[1] == expected[item[0]], "unexpected taxonomy")
                seen.add(item[0])
        if facts:
            require(seen == expected.keys(), "missing required taxonomy or currency namespace")
        return it.root
    except ET.ParseError as exc:
        raise ValueError("invalid filing XML") from exc


def bundle(root, spec):
    acc, form, day, primary = spec
    directory = root / acc
    require(
        directory.resolve().parent == root.resolve() and directory.resolve().name == acc,
        "unexpected accession path",
    )
    index = acc + "-index.htm"
    schema = "rdi-20240630.xsd"
    links = {
        f"rdi-20240630_{kind[:3]}.xml": kind
        for kind in ("calculation", "definition", "label", "presentation")
    }
    expected = {index, schema, *links, primary + ".htm", primary + "_htm.xml"}
    receipts = {}
    data = {}
    try:
        for line in (directory / "receipts.txt").read_text(encoding="utf8").splitlines():
            name, sha, stamp = line.split()
            require(name in expected and name not in receipts, "unexpected receipt")
            path = directory / name
            require(
                path.resolve().parent == directory.resolve() and path.stat().st_size <= 35000000,
                "invalid bundle member",
            )
            data[name] = path.read_bytes()
            require(hashlib.sha256(data[name]).hexdigest() == sha, "member hash mismatch")
            receipts[name] = (sha, instant(stamp))
    except OSError as exc:
        raise ValueError("unavailable private bundle") from exc
    require(receipts.keys() == expected, "incomplete filing bundle")
    page = data[index].decode("utf8")
    require(
        f"SEC Accession No. {acc}" in re.sub(r"<[^>]+>", "", page)
        and f"Form {form}</strong>" in page,
        "wrong accession or form",
    )

    def meta(field):
        match = re.findall(re.escape(field) + r'</div>\s*<div class="info">([^<]+)</div>', page)
        require(len(match) == 1, "missing or ambiguous acceptance metadata")
        return match[0]

    require(
        meta("Filing Date") == day and meta("Period of Report") == END, "wrong filing or period"
    )
    accepted = datetime.strptime(meta("Accepted"), "%Y-%m-%d %H:%M:%S").replace(
        tzinfo=ZoneInfo("America/New_York")
    )
    require(accepted.date().isoformat() == day, "wrong acceptance day")
    base = "/Archives/edgar/data/716634/" + acc.replace("-", "") + "/"
    for name in expected - {index}:
        require(base + name + '"' in page, "member outside accession")
    xsd = xml(data[schema])
    require(
        xsd.tag == "{http://www.w3.org/2001/XMLSchema}schema"
        and xsd.get("targetNamespace") == "http://www.readingrdi.com/20240630",
        "wrong schema",
    )
    for name, kind in links.items():
        link = xml(data[name])
        require(
            link.tag == LINK + "linkbase" and link.find(LINK + kind + "Link") is not None,
            "wrong linkbase",
        )
    hashes = {k: v[0] for k, v in receipts.items()}
    observed = max(datetime.fromisoformat(v[1]) for v in receipts.values())
    require(observed >= accepted, "observation precedes filing")
    src = Provenance(
        "sec-inline-pair",
        acc,
        day,
        accepted.isoformat(),
        available(day, accepted.isoformat()),
        observed.isoformat(),
        "rdi-1",
        digest(hashes),
        1,
        "https://www.sec.gov" + base + primary + ".htm",
        form,
    )
    return src, data[primary + ".htm"], data[primary + "_htm.xml"]


def contexts(doc):
    result = {}
    for c in doc.iter(X + "context"):
        key = c.get("id")
        require(key and key not in result, "duplicate context")
        p = c.find(X + "period")
        require(p is not None, "missing period")
        start = p.findtext(X + "startDate")
        end = p.findtext(X + ("endDate" if start else "instant"))
        dimensions = []
        for container in [*c.iter(X + "segment"), *c.iter(X + "scenario")]:
            require(len(container) > 0, "unknown segment")
            for m in container:
                require(m.tag == MEMBER and m.get("dimension") and m.text, "unsupported dimension")
                dimensions.append((m.get("dimension"), m.text.strip()))
        result[key] = (
            c.findtext(X + "entity/" + X + "identifier"),
            start,
            end,
            tuple(sorted(dimensions)),
        )
    return result


def read_facts(data, src, inline):
    doc = xml(data, facts=True)
    ctx = contexts(doc)
    units = {}
    for u in doc.iter(X + "unit"):
        require(u.get("id") and u.get("id") not in units, "duplicate unit")
        units[u.get("id")] = u.findtext(X + "measure") if len(u) == 1 else None
    meta = {"DocumentType": src.form, "EntityCentralIndexKey": CIK, "DocumentPeriodEndDate": END}
    for k, expected in meta.items():
        nodes = (
            [x for x in doc.iter(IX + "nonNumeric") if x.get("name") == "dei:" + k]
            if inline
            else doc.findall("{" + DEI + "}" + k)
        )
        values = {" ".join("".join(x.itertext()).split()) for x in nodes}
        require(
            values == {expected}
            or (inline and k == "DocumentPeriodEndDate" and values == {"June 30, 2024"}),
            "inconsistent document identity",
        )
    result = {}
    columns = ((), PREVIOUS, CHANGE) if src.form == "10-Q/A" else ((),)
    prefix = "us-gaap:" if inline else "{" + GAAP + "}"
    for f in doc.iter(IX + "nonFraction") if inline else doc:
        name = f.get("name", "") if inline else f.tag
        if name not in (prefix + "Liabilities", prefix + "ProfitLoss"):
            continue
        concept = name.removeprefix(prefix)
        ref = f.get("contextRef")
        require(ref in ctx, "unknown context")
        issuer, start, end, dims = ctx[ref]
        if end != END or (concept, start) not in MEASURES or dims not in columns:
            continue
        require(issuer == CIK, "incorrect issuer")
        require(units.get(f.get("unitRef")) == "iso4217:USD", "require simple USD")
        text = "".join(f.itertext()).strip()
        if inline:
            require(
                f.get("scale") == "3"
                and f.get("sign") in (None, "-")
                and f.get("format") in (None, "ixt:numdotdecimal")
                and re.fullmatch(r"(\d+|\d{1,3}(,\d{3})+)", text),
                "unsupported inline number",
            )
            raw = Decimal(f.get("sign", "") + text.replace(",", ""))
        else:
            require(re.fullmatch(r"-?\d+(\.0+)?", text), "invalid extracted amount")
            raw = Decimal(text)
        row = Observation(
            src,
            CIK,
            None,
            GAAP,
            concept,
            concept,
            "USD",
            "USD",
            "consolidated",
            end,
            start,
            ref,
            dims,
            raw,
            3 if inline else 0,
        )
        key = concept, start, dims
        require(result.setdefault(key, row) == row, "conflicting filing facts or contexts")
    require(
        set(result) == {(k, s, d) for k, s in MEASURES for d in columns},
        "missing consolidated or restatement facts",
    )
    return result


def read_pair(root):
    rows = []
    for spec in FILES:
        src, inline, extracted = bundle(root, spec)
        primary = read_facts(inline, src, True)
        check = read_facts(extracted, src, False)
        for key, row in primary.items():
            require(
                (row.context, row.value) == (check[key].context, check[key].value),
                "inline and XML disagree",
            )
            rows.append(row)
    return tuple(rows)


def audit_pair(rows):
    def choose(day, dims=(), frozen=None, known=None):
        facts = []
        for i, (concept, start) in enumerate(MEASURES):
            query = Request(CIK, None, concept, END, start, dimensions=dims)
            facts.append(
                select(rows, query, day, known=known, frozen=frozen[i].id if frozen else None).fact
            )
        return facts

    def amounts(facts):
        require(all(facts), "missing eligible pair facts")
        return [int(f.value) for f in facts]

    require(not any(choose("2024-08-14")), "premature original")
    original = choose("2024-08-15")
    require(original == choose("2025-03-31"), "premature amendment")
    day = "2025-04-01"
    revised = choose(day)
    a, b = amounts(original), amounts(revised)
    require(
        all(f.source.accession == FILES[0][0] for f in original)
        and all(f.source.accession == FILES[1][0] for f in revised),
        "wrong vintage",
    )
    require(amounts(choose(day, PREVIOUS)) == a, "previously reported column differs")
    delta = amounts(choose(day, CHANGE))
    require(
        [x + y for x, y in zip(a, delta, strict=True)] == b, "adjustment column does not reconcile"
    )
    require(a[2] - a[1] == b[2] - b[1], "earlier quarter changed")
    frozen = choose(day, frozen=original)
    local = choose(day, known=original[0].source.observed)
    require(
        local == frozen == original and choose(day, known=revised[0].source.observed) == revised,
        "unreproducible local order",
    )
    return dict(
        original=a,
        amended=b,
        adjustments=delta,
        earlier_quarter=a[2] - a[1],
        frozen=amounts(frozen),
        late_local=amounts(local),
        common=None,
        reason="Consolidated ProfitLoss does not establish one common share class.",
    )
