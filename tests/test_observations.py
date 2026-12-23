import runpy
from dataclasses import replace
from decimal import Decimal

import pytest

from valuation import edgar
from valuation.history import connect


def test_direct_observations(tmp_path):
    fixture = runpy.run_path("tests/test_edgar.py")
    fixture["feed"](tmp_path)
    with connect(tmp_path) as db:
        docs, _ = edgar.ingest(db, fixture["CIK"], tmp_path, True, "")
    doc = docs[fixture["ACC"]]
    records = edgar.observations(doc, claim="common")
    assert len(records) == 5
    assert records == edgar.observations(dict(doc, facts=doc["facts"][::-1]), claim="common")
    assets = next(x for x in records if x.field == "assets")
    assert assets.value == Decimal("215") and assets.unit == assets.currency == "USD"
    assert assets.source.accession == fixture["ACC"]
    assert assets.source.payload_id == doc["payload_id"]
    assert assets.source.observed == doc["retrieved"]
    assert assets.start is None and assets.context is None and assets.dimensions is None
    assert assets.source.available == "2025-02-12"
    assert assets.source.accepted is None


def test_context_scale_and_absence():
    from valuation.observations import Observation, Provenance

    src = Provenance(
        "fixture",
        "A",
        "2025-01-03",
        None,
        "2025-01-04",
        "2025-01-06T00:00:00Z",
        "v1",
        "payload",
        1,
        "synthetic",
    )
    x = Observation(
        src,
        "I",
        "common",
        "local",
        "Revenue",
        "revenue",
        "USD",
        "USD",
        "consolidated",
        "2024-12-31",
        "2024-01-01",
        "ctx",
        (("Zone", "E"), ("Type", "A")),
        Decimal("1.2000"),
        3,
    )
    assert x.value == Decimal("1200")
    assert replace(x, dimensions=x.dimensions[::-1], raw=Decimal("1.2")).id == x.id
    scaled = replace(x, raw=Decimal(1200), scale=0)
    assert scaled.economic_id == x.economic_id and scaled.id != x.id
    for variant in [
        replace(x, context="different"),
        replace(x, unit="shares"),
        replace(x, dimensions=()),
        replace(x, dimensions=None),
        replace(x, scale=0),
        replace(x, claim="preferred"),
    ]:
        assert variant.id != x.id
    assert replace(x, raw=None).value is None
    assert replace(x, raw=None).id != replace(x, raw=Decimal(0)).id
    with pytest.raises(ValueError):
        replace(x, raw=Decimal("NaN"))
    with pytest.raises(ValueError):
        replace(x, dimensions=(("Zone", "E"), ("Zone", "N")))
