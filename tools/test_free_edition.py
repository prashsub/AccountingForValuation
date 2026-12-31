import hashlib
import io
import json
from pathlib import Path
import runpy
from unittest.mock import patch
from zipfile import ZipFile

import duckdb
import pytest

kit = runpy.run_path(str(Path(__file__).with_name("free_edition.py")))


def definitions(source):
    scope = {}
    exec(source.split("# COMMAND ----------")[1], scope)
    return scope


def test_kit_matches_public_fixture_and_rejects_modified_inputs(tmp_path):
    root = kit["ROOT"]
    wheel = tmp_path / "accounting_for_valuation-test.whl"
    with ZipFile(wheel, "w") as archive:
        for path in (root / "valuation").glob("*.py"):
            archive.write(path, "valuation/" + path.name)
    out = tmp_path / "probe"
    spec = kit["build_kit"](wheel, out)
    ns = definitions((out / "AFV-Checks.py").read_text(encoding="utf8"))
    assert ns["SPEC"] == spec
    assert spec["expected"] == [["2025-12-30", 2], ["2025-12-31", 5]]
    assert len(spec["rows"]) == 16
    incoming = out / "incoming"
    assert set(spec["hashes"]) == {wheel.name, "periodic.json", "cases.parquet"}
    for key in spec["hashes"]:
        ns["validated"](incoming, key)
    with duckdb.connect() as db:
        rows = db.read_parquet(str(incoming / "cases.parquet")).order("as_of, issuer").fetchall()
        assert list(map(list, rows)) == spec["rows"]
    with pytest.raises(FileExistsError):
        kit["build_kit"](wheel, out)
    (incoming / "periodic.json").write_bytes(b"changed")
    with pytest.raises(ValueError, match="transfer"):
        ns["validated"](incoming, "periodic.json")
    with ZipFile(wheel, "a") as archive:
        archive.writestr("other.txt", "excluded")
    with pytest.raises(ValueError, match="unexpected"):
        kit["verify_wheel"](wheel)


def test_status_is_local_and_never_echoes_error_text(capsys):
    ns = definitions(kit["TEMPLATE"].read_text())
    assert not ns["check"]("capability", lambda: ns["expect"](False, "redacted"))
    assert "redacted" not in capsys.readouterr().out
    assert ns["results"]["capability"] == ("failed", "ValueError")
    ns["SPEC"] = {"run": "abc"}
    assert ns["names"]("workspace")[0] == "`workspace`.afv_check_abc"
    for bad in ["hive_metastore", "samples", "workspace;foo", "a.b", "a`b"]:
        with pytest.raises(ValueError):
            ns["names"](bad)


def test_download_rejects_redirect_truncation_and_oversize(tmp_path):
    ns = definitions(kit["TEMPLATE"].read_text())
    for i, (status, length, body) in enumerate([(302, 2, b"ok"), (200, 2, b"x"), (200, -1, b"long")]):
        response = io.BytesIO(body)
        response.status = status
        response.geturl = lambda: "https://example.org/"
        response.headers = {"Content-Length": str(length)}
        with patch("urllib.request.build_opener") as factory, pytest.raises(ValueError):
            factory.return_value.open.return_value = response
            ns["download"]("https://example.org/", "test", tmp_path / str(i), 2)


def test_sec_and_roster_validate_content():
    ns = definitions(kit["TEMPLATE"].read_text())
    with pytest.raises(ValueError):
        ns["sec_document"](json.dumps(dict(cik=123, facts={})))
    ns["sec_document"](json.dumps({"cik": 320193, "facts": {"us-gaap": {"x": 1}}}))
    raw = b"test"
    ns["SPEC"] = {"urls": {"Roster": "fixture"}, "blob": hashlib.sha1(
        b"blob 4\0" + raw, usedforsecurity=False).hexdigest()}
    ns["download"] = lambda url, agent, path, limit: path.write_bytes(raw)
    assert ns["probe"]("Roster") == {"bytes": 4}
    ns["SPEC"]["blob"] = "bad"
    with pytest.raises(ValueError):
        ns["probe"]("Roster")
