import json
import runpy
from dataclasses import replace
from decimal import Decimal

import pytest

from valuation import edgar
from valuation.history import connect
from valuation.providers import company_facts, fixture
from valuation.selection import Request, select


def test_provider_contract(tmp_path):
    feed = runpy.run_path("tests/test_edgar.py")
    cik = feed["CIK"]
    _, raw = feed["feed"](tmp_path, True)
    units = raw["facts"]["us-gaap"]["Assets"]["units"]
    units["EUR"] = [dict(r, val=50) for r in units["USD"]]
    raw["facts"]["custom"] = {"Assets": {"units": {"USD": [dict(r, val=99) for r in units["USD"]]}}}
    (tmp_path / f"{cik}-facts.json").write_text(json.dumps(raw))
    with connect(tmp_path) as db:
        docs, _ = edgar.ingest(db, cik, tmp_path, True, "")
    direct = [
        company_facts(doc, "common")
        for doc in docs.values()
        if doc["metadata"]["end"] == "2024-12-31"
    ]
    doc = docs[feed["ACC"]]
    with pytest.raises(ValueError, match="dimensional"):
        company_facts(
            dict(doc, facts=[dict(doc["facts"][0], dimensions={"Region": "East"})]), "common"
        )
    records = [r for pack in direct for r in pack.rows]
    alternate = []
    for doc in docs.values():
        m = doc["metadata"]
        if m["end"] != "2024-12-31":
            continue
        total = 215 if m["form"] == "10-K" else 220
        payload = dict(
            issuer=cik,
            accession=m["acc"],
            form=m["form"],
            filed=m["filed"],
            observed=doc["retrieved"],
            sequence=1,
            claim="common",
            facts=[
                dict(tag="Assets", unit="USD", end=m["end"], value=total),
                dict(
                    tag="Assets", unit="USD", end=m["end"], value=40, dimensions={"Region": "East"}
                ),
                dict(tag="Assets", unit="EUR", end=m["end"], value=50),
                dict(tag="Assets", unit="USD", end=m["end"], value=99, taxonomy="custom"),
                dict(tag="Unmapped", unit="USD", end=m["end"], value=1),
            ],
        )
        pack = fixture(payload)
        assert pack.rejected == ((3, "extension"), (4, "unmapped concept"))
        alternate.extend(pack.rows)
    req = Request(cik, "common", "assets", "2024-12-31", scope="issuer-wide", dimensions=None)
    for date, expected in [
        ("2025-02-11", None),
        ("2025-02-12", 215),
        ("2025-05-01", 215),
        ("2025-05-02", 220),
    ]:
        a = select(records, req, date)
        b = select(alternate, req, date)
        assert a.status == b.status
        if expected is None:
            assert a.status == "missing"
            continue
        assert a.fact.id != b.fact.id and a.fact.economic_id == b.fact.economic_id
        assert a.fact.value == b.fact.value == Decimal(expected)
        assert a.fact.source.accession == b.fact.source.accession
        assert a.fact.source.available == b.fact.source.available
        assert a.fact.source.observed == b.fact.source.observed
        assert a.fact.end == b.fact.end and a.fact.unit == b.fact.unit == "USD"
        assert {"dimensions", "unit"} <= set(dict(b.audit).values())
    for rows in [records, alternate]:
        assert (
            select(rows, replace(req, scope="consolidated", dimensions=()), "2025-05-02").status
            == "unsupported"
        )
    assert (
        select([r for r in alternate if r.dimensions or r.unit != "USD"], req, "2025-05-02").status
        == "unsupported"
    )
    assert select(records, replace(req, field="custom"), "2025-05-02").status == "missing"
