"""Structural regressions. No fabricated statement amounts."""

import json
import subprocess
import sys

import pytest

from valuation.financial_store import Archive


def test_reader_recovers_partial_versions_without_provider_or_method(tmp_path):
    from valuation.financial_platform import statements

    db = Archive(tmp_path, tmp_path / "rights")
    db.rights.write_text(
        json.dumps({"public": dict(local=True, derived=True, terms="https://www.sec.gov/")})
    )
    at = "2025-12-19"
    source = db.retain(
        "public", "https://www.sec.gov/", b"original", at, at + "T11:00:00+00:00", {}
    )
    obs = db.put("observation", at, [source], {"value": {"rows": []}}, "reader-1")

    def create(version):
        body = dict(
            schema="statements-1",
            status="partial",
            identity={"cutoff": at},
            accounts={"periods": {}},
            decisions=[],
            issues=[],
            units="USD",
            mapping_ids={},
            observations={"annual": obs},
        )
        return db.put("financial", at, [obs], {"value": body}, version)

    first = create("period-1")
    before = statements(db, first, at)
    assert before["status"] == "partial" and not before["levels"]["L2"]
    assert not before["levels"]["L1"]
    assert statements(db, create("period-2"), at)["financial"] != first
    assert statements(db, first, at) == before
    with pytest.raises(ValueError):
        statements(db, first, "2025-12-18")
    grant = db.rights.read_bytes()
    db.rights.write_text("{}")
    with pytest.raises(ValueError, match="rights"):
        statements(db, first, at)
    db.rights.write_bytes(grant)
    assert statements(db, first, at) == before


def test_reader_import_boundary():
    subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
import valuation.financial_platform
for mod in sys.modules:
    if mod.startswith("valuation."):
        assert mod.split(".")[1] in {"financial_platform","financial_store","financial_reader","history"},mod
""",
        ],
        check=True,
    )


def test_inventory_preserves_alias_and_exclusion_denominator():
    from valuation.financial_inventory import requests

    day = "2025-12-19"
    original = dict(
        schema="request-list-1",
        rows=[
            dict(symbol="original", alias="resolved", cutoff=day, excluded=[]),
            dict(symbol="unresolved", alias="unresolved", cutoff=day, excluded=["specialist"]),
        ],
    )
    pairs = {("resolved", day)}
    assert requests(original, pairs) == original["rows"]
    with pytest.raises(ValueError):
        requests(original, pairs | {("unresolved", day)})
    with pytest.raises(ValueError):
        requests(original, pairs | {("missing", day)})
    original["rows"].append(original["rows"][0])
    with pytest.raises(ValueError):
        requests(original, pairs)


def test_method_refusal_cannot_contain_valuation():
    from valuation.method_contract import Method

    m = Method("unavailable", "1", (), (), "none")
    refusal = m.result(None, "2025-12-19", None, None, reason="no financial")
    assert not refusal["eligible"] and not refusal["level"] and not refusal["record"]
    with pytest.raises(ValueError):
        m.result(None, "2025-12-19", None, None, reason="missing", output={"status": "accepted"})


def test_report_is_escaped_and_immutable(tmp_path):
    from valuation.platform_report import export

    value = dict(schema="financial-review-1", rows=[], counts={}, label="</script>")
    uid = export(tmp_path, value)
    path = tmp_path / uid
    assert json.loads((path / "review.json").read_bytes()) == value
    assert "\\u003c/script>" in (path / "review.html").read_text(encoding="utf8")
    assert export(tmp_path, value) == uid
    (path / "review.html").write_text("changed")
    with pytest.raises(ValueError):
        export(tmp_path, value)
