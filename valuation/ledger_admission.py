"""Accession, primary cover and component checks used before publication and on reuse."""

import re
from datetime import datetime

from .bundles import check

# A filing can end with two inert XML comments outside the HTML root. They
# remain part of the indexed length. Never decode, execute or discard them.
XDX = (
    rb"\r?\n<!-- Field: Set; Name: xdx; ID: xdx_08B_extensions -->"
    rb"\r?\n<!-- [A-Za-z0-9+/]+=* -->\s*\Z"
)


def check_member(index, url, body, form=None):
    """Bind each response to its unique accession path, document type and listed length."""
    from urllib.parse import urlsplit

    path = re.escape(urlsplit(url).path.encode("ascii"))
    link = re.compile(rb'href="(?:/ix\?doc=)?' + path + rb'"')
    rows = [row for row in re.findall(rb"<tr\b[^>]*>(.*?)</tr>", index, re.S) if link.search(row)]
    check(len(rows) == 1, "ambiguous index member")
    columns = re.findall(rb"<td\b[^>]*>(.*?)</td>", rows[0], re.S)
    check(len(columns) >= 5 and columns[-1].strip().isdigit(), "missing member size")
    if form is not None:
        check(columns[-2].strip() == form.encode("ascii"), "wrong document type")
    else:
        suffixes = {
            ".xsd": "EX-101.SCH",
            "_pre.xml": "EX-101.PRE",
            "_def.xml": "EX-101.DEF",
            "_lab.xml": "EX-101.LAB",
            "_cal.xml": "EX-101.CAL",
            "_htm.xml": "XML",
            "_html.xml": "XML",
        }
        kind = next((value for suffix, value in suffixes.items() if url.endswith(suffix)), None)
        check(kind and columns[-2].strip() == kind.encode("ascii"), "unverified component role")
    size = int(columns[-1])
    if len(body) != size:
        check(form is not None, "wrong component length")
        # SEC delivery can append a single empty script just before the closing body.
        # Compare without it, preserving the received bytes for hashing and extraction.
        end = rb"</body>\s*</html>\s*\Z"
        if form in ("8-K", "8-K/A") and re.search(rb"</html>" + XDX, body):
            check(len(re.findall(rb"<script\b", body, re.I)) == 1, "unexpected delivery script")
            end = rb"</body>\s*</html>" + XDX
        if form.startswith("EX-") and body.startswith(b"<DOCUMENT>"):
            filename = re.escape(urlsplit(url).path.rsplit("/", 1)[1].encode("ascii"))
            header = (
                rb"<DOCUMENT>\r?\n<TYPE>"
                + re.escape(form.encode("ascii"))
                + rb"\r?\n<SEQUENCE>[0-9]+\r?\n<FILENAME>"
                + filename
                + rb"\r?\n(?:<DESCRIPTION>[^\r\n]*\r?\n)?<TEXT>\r?\n(?P<html><html>|<HTML>)"
            )
            envelope = re.match(header, body)
            check(
                envelope
                and body.count(b"<DOCUMENT>") == 1
                and body.count(b"</DOCUMENT>") == 1
                and len(re.findall(rb"<script\b", body, re.I)) == 1,
                "unexpected exhibit envelope",
            )
            closing = (
                rb"</BODY>\r?\n</HTML>" if envelope["html"] == b"<HTML>" else rb"</body></html>"
            )
            end = closing + rb"\r?\n</TEXT>\r?\n</DOCUMENT>\s*\Z"
        tail = re.search(
            rb'<script type="text/javascript"\s+src="/(?!/)[A-Za-z0-9_./-]+"></script>(?='
            + end
            + rb")",
            body,
        )
        check(tail is not None and len(body) - len(tail[0]) == size, "member length mismatch")


def validate_primary(raw, report, cik):
    """Verify original and amended inline covers before storing financial or event sources."""
    check(report["form"] in {"10-K", "10-Q", "8-K", "10-K/A", "10-Q/A", "8-K/A"},
          "incomplete or unsupported primary")
    return _inline_cover(raw, report, cik)


def _inline_cover(raw, report, cik):
    from html import unescape
    from io import BytesIO
    from xml.etree import ElementTree as ET

    check(
        b"\x00" not in raw
        and b"<!ENTITY" not in raw
        and (
            raw.rstrip().lower().endswith(b"</html>")
            or (report["form"] in ("8-K", "8-K/A") and re.search(rb"</html>" + XDX, raw))
        ),
        "incomplete or unsupported primary",
    )
    try:
        parser = ET.iterparse(BytesIO(raw), events=("start-ns", "end-ns", "end"))
        namespaces = {}
        bindings = []
        numeric_dates = set()
        for kind, value in parser:
            if kind == "start-ns":
                prefix, uri = value
                namespaces.setdefault(prefix, set()).add(uri)
                bindings.append(value)
            elif kind == "end-ns":
                bindings.pop()
            elif value.get("format", "").endswith(":date-month-day-year"):
                transform, _, local = value.get("format").partition(":")
                if (
                    transform
                    and local == "date-month-day-year"
                    and dict(bindings).get(transform)
                    == "http://www.xbrl.org/inlineXBRL/transformation/2020-02-12"
                ):
                    numeric_dates.add(value)
        root = parser.root
    except (ET.ParseError, LookupError) as exc:
        raise ValueError("invalid primary XML") from exc
    check(root.tag == "{http://www.w3.org/1999/xhtml}html", "primary must be inline HTML")
    x = XBRL
    ix = "{http://www.xbrl.org/2013/inlineXBRL}"
    contexts = {}
    for node in root.iter(x + "context"):
        key = node.get("id")
        check(key and key not in contexts, "duplicate context")
        contexts[key] = node
    end = report["end"]
    period = datetime.strptime(end, "%Y-%m-%d")
    # SEC covers use English month names regardless of the local machine's locale.
    months = (
        "january february march april may june july august september october november december"
    ).split()
    month = months[period.month - 1]
    dates = {end, f"{month} {period.day}, {period.year}", f"{month} {period.day:02}, {period.year}"}
    expected = {
        "EntityCentralIndexKey": {cik},
        "DocumentType": {report["form"]},
        "DocumentPeriodEndDate": dates,
    }
    found = set()
    for node in root.iter(ix + "nonNumeric"):
        prefix, _, name = node.get("name", "").partition(":")
        if name not in expected:
            continue
        uris = namespaces.get(prefix, set())
        check(len(uris) == 1 and re.fullmatch(DEI, next(iter(uris))), "unsupported cover namespace")
        context = contexts.get(node.get("contextRef"))
        check(context is not None, "missing cover context")
        ids = context.findall(f"{x}entity/{x}identifier")
        check(
            len(ids) == 1
            and ids[0].get("scheme") in {"http://www.sec.gov/CIK", "https://www.sec.gov/CIK"}
            and (ids[0].text or "").strip() == cik,
            "wrong cover issuer",
        )
        field = " ".join(unescape("".join(node.itertext())).split())
        if name == "DocumentPeriodEndDate" and field.isascii():
            field = field.lower()
            if "/" in field:
                check(
                    node in numeric_dates
                    and re.fullmatch(r"[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}", field)
                    and not node.get("continuedAt"),
                    "wrong primary",
                )
                field = datetime.strptime(field, "%m/%d/%Y").date().isoformat()
        check(field in expected[name], "wrong primary")
        found.add(name)
    check(found == expected.keys(), "missing cover")
    return (
        {v.get(HREF) for v in root.iter(LINK + "schemaRef") if v.get(HREF)},
        set().union(*namespaces.values()),
    )


LINK = "{http://www.xbrl.org/2003/linkbase}"
HREF = "{http://www.w3.org/1999/xlink}href"
XBRL = "{http://www.xbrl.org/2003/instance}"
DEI = r"https?://xbrl\.sec\.gov/dei/(?:2021q4|[0-9]{4}(?:-[0-9]{2}-[0-9]{2})?)"


def validate_component(raw, name, report, cik, cover):
    """Only bind supported XBRL components to an identified primary. No external loads."""
    from xml.etree import ElementTree as ET

    check(b"<!DOCTYPE" not in raw and b"<!ENTITY" not in raw and b"\0" not in raw, "invalid XML")
    try:
        root = ET.fromstring(raw)
    except (ET.ParseError, LookupError) as exc:
        raise ValueError("invalid component XML") from exc
    schemas, namespaces = cover
    check(schemas, "missing primary schema reference")
    if name.endswith(".xsd"):
        check(
            root.tag == "{http://www.w3.org/2001/XMLSchema}schema"
            and name in schemas
            and root.get("targetNamespace") in namespaces
            and len(root),
            "wrong filing schema",
        )
    elif name.endswith(("_htm.xml", "_html.xml")):
        check(
            root.tag == XBRL + "xbrl"
            and {v.get(HREF) for v in root.findall(LINK + "schemaRef")} == schemas,
            "wrong instance schema",
        )
        for concept, expected in (
            ("EntityCentralIndexKey", cik),
            ("DocumentType", report["form"]),
            ("DocumentPeriodEndDate", report["end"]),
        ):
            values = {
                (v.text or "").strip()
                for v in root
                if re.fullmatch(r"\{" + DEI + r"\}" + concept, v.tag)
            }
            check(values == {expected}, "wrong instance cover")
        ids = root.findall(f"{XBRL}context/{XBRL}entity/{XBRL}identifier")
        check(
            ids and all((node.text or "").strip() == cik for node in ids), "wrong instance issuer"
        )
    else:
        kinds = {
            "_pre.xml": "presentationLink",
            "_def.xml": "definitionLink",
            "_lab.xml": "labelLink",
            "_cal.xml": "calculationLink",
        }
        role = next((kind for suffix, kind in kinds.items() if name.endswith(suffix)), None)
        check(
            role and root.tag == LINK + "linkbase" and root.findall(LINK + role),
            "unsupported component or wrong role",
        )
        targets = {
            node.get(HREF, "").split("#", 1)[0] for node in root.iter() if HREF in node.attrib
        }
        local = {v for v in targets if v.endswith(".xsd") and "://" not in v}
        check(local and local <= schemas, "wrong filing linkbase")
