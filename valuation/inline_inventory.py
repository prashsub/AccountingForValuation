"""Private, offline numeric context inventory for a single captured SEC package.
Uses EdgarTools for transformations and the SEC instance for independent comparison.
"""

import hashlib
import json
from collections import defaultdict
from decimal import Decimal
from importlib.metadata import version

X = "{http://www.xbrl.org/2003/instance}"
IX = "{http://www.xbrl.org/2013/inlineXBRL}"
NIL = "{http://www.w3.org/2001/XMLSchema-instance}nil"
D = "{http://xbrl.org/2006/xbrldi}"


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def member(root, receipt):
    uid = hashlib.sha256(json.dumps(receipt["url"]).encode()).hexdigest()
    raw = (root / "objects" / uid / "raw").read_bytes()
    require(hashlib.sha256(raw).hexdigest() == receipt["sha256"], "altered source")
    require(b"<!ENTITY" not in raw and b"\x00" not in raw, "unsupported XML")
    return raw


def expanded(node, name):
    prefix, local = name.split(":", 1) if ":" in name else (None, name)
    return "{" + node.nsmap[prefix] + "}" + local


def contexts(tree):
    result = {}
    for c in tree.iter(X + "context"):
        key = c.get("id")
        require(key and key not in result, "ambiguous context")
        identifier = c.find(X + "entity/" + X + "identifier")
        p = c.find(X + "period")
        axes = []
        scope = "undimensioned"
        for box in [c.find(X + "entity/" + X + "segment"), c.find(X + "scenario")]:
            if box is None:
                continue
            scope = "dimensional"
            for el in box:
                if el.tag == D + "explicitMember":
                    axes.append(
                        (box.tag, expanded(el, el.get("dimension")), expanded(el, el.text.strip()))
                    )
                else:
                    scope = "unknown"
        result[key] = dict(
            entity=identifier.text,
            scheme=identifier.get("scheme"),
            start=p.findtext(X + "startDate"),
            end=p.findtext(X + "endDate"),
            instant=p.findtext(X + "instant"),
            axes=sorted(axes),
            scope=scope,
        )
    return result


def units(tree):
    result = {}
    for u in tree.iter(X + "unit"):
        key = u.get("id")
        require(key and key not in result, "ambiguous unit")
        result[key] = sorted(
            (n.getparent().tag, expanded(n, n.text.strip())) for n in u.iter(X + "measure")
        )
    return result


def inventory(root, report):
    from edgar.documents.inline_xbrl_set import parse_inline_xbrl_set
    from lxml import etree as ET

    require(version("edgartools") == "6.7.0", "verify optional reader version")
    require(version("lxml") == "6.2.1", "verify XML version")
    name = report["primary"]
    files = report["files"]
    raw = member(root, files[name])
    (instance,) = [n for n in files if n.endswith(("_htm.xml", "_html.xml"))]
    parser = ET.XMLParser(no_network=True, resolve_entities=False, load_dtd=False)
    ix = ET.fromstring(raw, parser)
    xml = ET.fromstring(member(root, files[instance]), parser)
    doc = parse_inline_xbrl_set({name: raw.decode("utf8")})[name]
    candidates = defaultdict(set)
    for f in doc.xbrl_facts:
        if f.unit_ref:
            candidates[(f.concept, f.context_ref, f.unit_ref)].add(
                None if f.is_nil else str(f.value)
            )
    ids, other = contexts(ix), contexts(xml)
    measure, other_measure = units(ix), units(xml)
    official = defaultdict(set)
    for n in xml:
        if n.get("unitRef"):
            official[(n.tag, n.get("contextRef"), n.get("unitRef"))].add(
                None if n.get(NIL) in ("true", "1") else Decimal(n.text)
            )
    rows = []
    seen = defaultdict(set)
    for n in ix.iter(IX + "nonFraction"):
        concept = n.get("name")
        cid = n.get("contextRef")
        uid = n.get("unitRef")
        key = (expanded(n, concept), cid, uid)
        source = official.get(key, set())
        values = candidates.get((concept, cid, uid), set())
        nil = n.get(NIL) in ("true", "1")
        value = None
        reason = None
        if not ids.get(cid) or ids[cid] != other.get(cid) or ids[cid]["scope"] == "unknown":
            reason = "context"
        elif not measure.get(uid) or measure[uid] != other_measure.get(uid):
            reason = "unit"
        elif len(source) > 1 or len(values) > 1:
            reason = "conflict"
        elif len(source) != 1 or len(values) != 1:
            reason = "unmatched"
        else:
            text = next(iter(values))
            try:
                number = Decimal(text) if text is not None else None
                require(number in source and (number is None) == nil, "mismatch")
                value = None if nil else str(number)
            except (ValueError, ArithmeticError):
                reason = "transform"
        row = dict(
            accession=report["acc"],
            sha256=files[name]["sha256"],
            locator=n.get("id"),
            ordinal=len(rows),
            concept=key[0],
            context=cid,
            unit=uid,
            raw="".join(n.itertext()).strip(),
            sign=n.get("sign"),
            scale=n.get("scale", "0"),
            decimals=n.get("decimals"),
            precision=n.get("precision"),
            format=n.get("format"),
            nil=nil,
            value=value,
            reason=reason,
        )
        rows.append(row)
        if not reason:
            group = (key[0], json.dumps(ids[cid], sort_keys=True), json.dumps(measure[uid]))
            seen[group].add(None if nil else Decimal(value))
            row["group"] = group
    for r in rows:
        if "group" in r and len(seen[r.pop("group")]) > 1:
            r.update(value=None, reason="conflict")
    return dict(
        schema="inventory-1", accession=report["acc"], contexts=ids, units=measure, rows=rows
    )


READER = "inline-1.edgartools-6.7.0.lxml-6.2.1"


def key(entry):
    """Bind the whole manifest row, including each member receipt and the cutoff."""
    return hashlib.sha256(
        json.dumps(entry, sort_keys=True, ensure_ascii=False).encode()
    ).hexdigest()


def address(entry):
    return key([entry["symbol"], entry["cutoff"]]) + ".link"


def save_link(output, entry, ids):
    source = key(entry)
    record = dict(source=source, reader=READER, accessions=entry["accessions"], inventories=ids)
    dest = output / address(entry)
    raw = json.dumps(record, sort_keys=True).encode()
    if not dest.exists():
        with dest.open("xb") as f:
            f.write(raw)
    require(dest.read_bytes() == raw, "inventory link mismatch")


def main(root, path, output):
    from collections import Counter

    reports = json.loads(path.read_bytes())
    if isinstance(reports, dict):
        reports = [dict(chain=[reports])]
    output.mkdir(exist_ok=True, parents=True)
    for entry in reports:
        ids = []
        for report in entry["chain"]:
            result = inventory(root, report)
            raw = json.dumps(result, sort_keys=True).encode()
            dest = output / (hashlib.sha256(raw).hexdigest() + ".json")
            if not dest.exists():
                with dest.open("xb") as f:
                    f.write(raw)
            require(dest.read_bytes() == raw, "inventory mismatch")
            ids.append(dest.stem)
            print(
                result["accession"],
                len(result["contexts"]),
                Counter(r["reason"] or "matched" for r in result["rows"]),
            )
        if entry.get("status") == "captured":
            save_link(output, entry, ids)
