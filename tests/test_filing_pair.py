"""Invented tiny disclosures for the two-accession harness. No filing text."""

import hashlib

import pytest

from valuation.filing_pair import FILES, audit_pair, read_pair

NS = '''xmlns:xbrli="http://www.xbrl.org/2003/instance" xmlns:ix="http://www.xbrl.org/2013/inlineXBRL"
xmlns:dei="http://xbrl.sec.gov/dei/2024" xmlns:us-gaap="http://fasb.org/us-gaap/2024"
xmlns:iso4217="http://www.xbrl.org/2003/iso4217" xmlns:demo="urn:example"
xmlns:xbrldi="http://xbrl.org/2006/xbrldi" xmlns:srt="http://fasb.org/srt/2024"'''


def doc(amend, inline):
    form = "10-Q/A" if amend else "10-Q"
    parts = ['<xbrli:unit id="d"><xbrli:measure>iso4217:USD</xbrli:measure></xbrli:unit>']
    for tag, value in [
        ("DocumentType", form),
        ("EntityCentralIndexKey", "0000716634"),
        ("DocumentPeriodEndDate", "2024-06-30"),
    ]:
        parts.append(
            f'<ix:nonNumeric name="dei:{tag}">{value}</ix:nonNumeric>'
            if inline
            else f"<dei:{tag}>{value}</dei:{tag}>"
        )
    for label, start, initial, delta in [
        ("l", None, 200, 1),
        ("q", "2024-04-01", -3, -1),
        ("y", "2024-01-01", -7, -1),
    ]:
        concept = "us-gaap:ProfitLoss" if start else "us-gaap:Liabilities"
        period = (
            f"<xbrli:startDate>{start}</xbrli:startDate><xbrli:endDate>2024-06-30</xbrli:endDate>"
            if start
            else "<xbrli:instant>2024-06-30</xbrli:instant>"
        )
        columns = [("", initial + delta if amend else initial), ("segment", 99)]
        if amend:
            columns.extend(
                [
                    ("ScenarioPreviouslyReportedMember", initial),
                    ("RestatementAdjustmentMember", delta),
                ]
            )
        for col, value in columns:
            axis = "demo:Area" if col == "segment" else "srt:RestatementAxis"
            member = "demo:East" if col == "segment" else "srt:" + col
            dim = (
                f'<xbrli:segment><xbrldi:explicitMember dimension="{axis}">{member}</xbrldi:explicitMember></xbrli:segment>'
                if col
                else ""
            )
            context = label + col
            parts.append(
                f'<xbrli:context id="{context}"><xbrli:entity><xbrli:identifier>0000716634</xbrli:identifier>{dim}</xbrli:entity><xbrli:period>{period}</xbrli:period></xbrli:context>'
            )
            ref = f'contextRef="{context}" unitRef="d"'
            sign = ' sign="-"' if value < 0 else ""
            parts.append(
                f'<ix:nonFraction name="{concept}" {ref} scale="3"{sign}>{abs(value)}</ix:nonFraction>'
                if inline
                else f"<{concept} {ref}>{value * 1000}</{concept}>"
            )
    parts.append('<demo:Liabilities contextRef="l" unitRef="d">888</demo:Liabilities>')
    tag = "html" if inline else "xbrli:xbrl"
    return f"<{tag} {NS}>" + "".join(parts) + f"</{tag}>"


def build(tmp_path, problem=None):
    for i, (acc, form, day, primary) in enumerate(FILES):
        directory = tmp_path / acc
        directory.mkdir()
        bodies = {
            primary + ".htm": doc(i, True),
            primary + "_htm.xml": doc(i, False),
            "rdi-20240630.xsd": '<schema xmlns="http://www.w3.org/2001/XMLSchema" targetNamespace="http://www.readingrdi.com/20240630"/>',
        }
        for kind in ("calculation", "definition", "label", "presentation"):
            bodies[f"rdi-20240630_{kind[:3]}.xml"] = (
                f'<linkbase xmlns="http://www.xbrl.org/2003/linkbase"><{kind}Link/></linkbase>'
            )
        index = f"<strong><acronym>SEC</acronym> Accession <acronym>No.</acronym></strong> {acc}<strong>Form {form}</strong>"
        for k, v in [
            ("Filing Date", day),
            ("Accepted", day + " 15:10:00"),
            ("Period of Report", "2024-06-30"),
        ]:
            index += f'<div class="infoHead">{k}</div><div class="info">{v}</div>'
        index += "".join(
            f'<a href="/Archives/edgar/data/716634/{acc.replace("-", "")}/{name}">file</a>'
            for name in bodies
        )
        bodies[acc + "-index.htm"] = index
        receipts = []
        for name, body in bodies.items():
            if i and problem:
                body = problem(name, body)
            if body is None:
                continue
            b = body.encode()
            (directory / name).write_bytes(b)
            receipts.append(f"{name} {hashlib.sha256(b).hexdigest()} {day}T22:00:00+00:00")
        (directory / "receipts.txt").write_text("\n".join(receipts))


def test_pair_lineage_and_vintages(tmp_path):
    build(tmp_path)
    rows = read_pair(tmp_path)
    assert len(rows) == 12
    report = audit_pair(rows)
    assert report["original"] == [200000, -3000, -7000]
    assert report["amended"] == [201000, -4000, -8000]
    assert report["adjustments"] == [1000, -1000, -1000]
    assert report["earlier_quarter"] == -4000
    assert report["frozen"] == report["late_local"] == report["original"]
    assert report["common"] is None and report["reason"]
    assert all(f.scale == 3 and f.source.accepted.endswith("+00:00") for f in rows)
    assert rows[0].source.payload_id != rows[-1].source.payload_id
    path = tmp_path / FILES[0][0] / "rdi-20240630_lab.xml"
    path.write_bytes(path.read_bytes() + b" ")
    with pytest.raises(ValueError, match="hash"):
        read_pair(tmp_path)


@pytest.mark.parametrize(
    "problem",
    [
        lambda n, b: None if n.endswith("_pre.xml") else b,
        lambda n, b: b.replace("2024-06-30", "2024-05-30"),
        lambda n, b: b.replace("0000716634-25-000004", "wrong"),
        lambda n, b: b.replace('sign="-"', "") if n.endswith(".htm") else b,
        lambda n, b: b.replace("iso4217:USD", "iso4217:EUR"),
        lambda n, b: b.replace("2024-04-01", "2024-04-03"),
        lambda n, b: b.replace('scale="3"', 'scale="0"'),
        lambda n, b: b.replace('contextRef="l"', 'contextRef="lsegment"'),
        lambda n, b: b.replace(
            "</xbrli:xbrl>",
            '<us-gaap:Liabilities contextRef="l" unitRef="d">201001</us-gaap:Liabilities></xbrli:xbrl>',
        ),
        lambda n, b: b.replace("0000716634</xbrli:identifier>", "0000000001</xbrli:identifier>"),
    ],
)
def test_pair_rejection(tmp_path, problem):
    build(tmp_path, problem)
    with pytest.raises(ValueError):
        read_pair(tmp_path)


def test_optional_reader_requires_both_views_and_exact_context(tmp_path):
    from pathlib import Path
    from runpy import run_path

    compare = run_path(str(Path(__file__).parents[1] / "examples/edgar_pair.py"))["compare"]
    build(tmp_path)
    rows = read_pair(tmp_path)
    views = {
        kind: [
            dict(
                accession=r.source.accession,
                context=r.context,
                concept="us-gaap:" + r.concept,
                entity=r.issuer,
                start=r.start,
                end=r.end,
                dimensions=dict(r.dimensions),
                unit="USD",
                value=str(r.value),
                scale=scale,
            )
            for r in rows
        ]
        for kind, scale in (("inline", 3), ("instance", 0))
    }
    assert compare(rows, views) == audit_pair(rows)
    for kind in views:
        facts = views[kind]
        last = facts.pop()
        with pytest.raises(ValueError, match="missing"):
            compare(rows, views)
        facts.append(last)
        for change in (
            dict(value="0"),
            dict(dimensions={}),
            dict(unit="EUR"),
            dict(scale=1),
            dict(start="2023-01-01"),
        ):
            facts.append(last | change)
            with pytest.raises(ValueError, match="disagreement"):
                compare(rows, views)
            facts.pop()
