"""A response with an invalid filing cover is never an admitted original."""

import json

import pytest

from valuation.financial_store import Archive
from valuation.ledger_intake import Intake


def test_failed_admission_reopens_only_under_current_grant(tmp_path):
    rights = tmp_path / "rights.json"
    grant = json.dumps({"SEC-EDGAR": dict(local=True, derived=True, terms="https://www.sec.gov/")})
    rights.write_text(grant)
    archive = Archive(tmp_path, rights)
    request = "https://www.sec.gov/Archives/edgar/data/1/000000000125000001/report.htm"
    identity = dict(role="primary", accession="0000000001-25-000001", available="2025-12-19")

    def refuse(data):
        assert data == b"<html/>"
        raise ValueError("missing cover")

    calls = []

    def get(url):
        calls.append(url)
        return b"<html/>"

    def load(requester, check=refuse, item=identity):
        return Intake(archive, requester).source(request, item, "2025-12-19", check)

    for t in (get, None, get):
        with pytest.raises(ValueError, match="missing cover"):
            load(t)
    assert calls == [request]
    assert not list((tmp_path / "index").glob("*"))
    assert not list((tmp_path / "record").glob("*"))
    with pytest.raises(ValueError, match="integrity"):
        load(None, item=dict(identity, accession="0000000001-25-000002"))
    rights.write_text("{}")
    with pytest.raises(ValueError, match="rights"):
        load(None)
    rights.write_text(grant)

    # A corrected validator can admit the very same bytes, never an edited copy.
    def corrected(data):
        assert data == b"<html/>"

    key, body = load(None, corrected)
    assert archive.raw(key, "2025-12-19") == body
    assert load(None, corrected) == (key, body)
    assert calls == [request]
