import json
import shutil
from dataclasses import replace
from datetime import date
from types import SimpleNamespace

import duckdb
import pytest

from valuation import history, review
from valuation.cli import read
from valuation.manifests import inspect_run, migrate_copy, verify
from valuation.screen import DEFAULT, screen


def database(folder, code=None):
    with duckdb.connect(str(folder / "history.duckdb")) as db:
        db.execute("create table runs(id varchar primary key,body varchar)")
        prior = None
        for prices in ("prices", "moved"):
            item = read("examples/watchlist.csv")[0]
            row = screen(item, read(f"examples/{prices}.csv"), date(2025, 12, 31), DEFAULT)
            prior = history._prepare(row, code or history.revision(), prior)
            db.execute("insert into runs values(?,?)", [prior["id"], history.encode(prior)])
    return prior["id"]


def test_legacy_migration_rollback(tmp_path):
    uid = database(tmp_path)
    path = tmp_path / "history.duckdb"
    original = path.read_bytes()
    m = inspect_run(tmp_path, "duckdb", uid)
    assert m.source_schema == 0 and m.schema == 1
    assert verify(tmp_path, m, strict=True)["quote"]["close"] == 155
    side = tmp_path / "copy.json"
    assert migrate_copy(tmp_path, m, side) == m
    assert migrate_copy(tmp_path, m, side) == m
    assert path.read_bytes() == original
    side.unlink()
    assert inspect_run(tmp_path, "duckdb", uid) == m
    assert path.read_bytes() == original
    with pytest.raises(ValueError, match="schema"):
        verify(tmp_path, replace(m, schema=2))
    with pytest.raises(ValueError, match="manifest"):
        verify(tmp_path, replace(m, body_id="bad"))
    with duckdb.connect(str(path)) as db:
        row = json.loads(db.execute("select body from runs where id=?", [uid]).fetchone()[0])
        row["status"] = "wrong"
        db.execute("update runs set body=? where id=?", [json.dumps(row), uid])
    with pytest.raises(ValueError, match="digest"):
        inspect_run(tmp_path, "duckdb", uid)


def test_inspect_previous_code(tmp_path):
    uid = database(tmp_path, "different")
    m = inspect_run(tmp_path, "duckdb", uid)
    assert verify(tmp_path, m)["code"] == "different"
    with pytest.raises(ValueError, match="code"):
        verify(tmp_path, m, strict=True)
    side = tmp_path / "unrelated"
    side.write_text("reserved")
    with pytest.raises(ValueError):
        migrate_copy(tmp_path, m, side)
    assert side.read_text() == "reserved"


def test_file_store_manifest(tmp_path):
    for choice in ("initial", "exclude"):
        review.review(
            SimpleNamespace(
                command="scan",
                watchlist="examples/review.csv",
                prices="examples/prices.csv",
                decisions=f"examples/{choice}.json",
                config=None,
                as_of=None,
            ),
            tmp_path,
        )
    folder = tmp_path / "assessments"
    uid = (folder / "latest").read_text()
    clone = tmp_path / "copy"
    shutil.copytree(folder, clone / "assessments")
    m = inspect_run(clone, "review", uid)
    assert m.source_schema == 1 and m.prior
    assert verify(clone, m, strict=True)["rows"][0]["inputs"]["e2"] == 14
    assert (folder / "latest").read_text() == uid
    path = clone / "assessments" / (uid + ".json")
    data = json.loads(path.read_text(encoding="utf8"))
    data["manifest"]["schema"] = 42
    bad = history.digest(data)
    path.with_name(bad + ".json").write_text(history.encode(data), encoding="utf8")
    with pytest.raises(ValueError, match="unsupported"):
        inspect_run(clone, "review", bad)
    path.write_text("{}", encoding="utf8")
    with pytest.raises(ValueError, match="digest"):
        verify(clone, m)


def test_legacy_unhashed_labels_need_strict_replay(tmp_path):
    uid = database(tmp_path)
    saved = inspect_run(tmp_path, "duckdb", uid)
    with duckdb.connect(str(tmp_path / "history.duckdb")) as db:
        body = json.loads(db.execute("select body from runs where id=?", [uid]).fetchone()[0])
        body["changes"] = ["unsupported description"]
        db.execute("update runs set body=? where id=?", [json.dumps(body), uid])
    with pytest.raises(ValueError, match="manifest"):
        verify(tmp_path, saved)
    with pytest.raises(ValueError, match="strict"):
        verify(tmp_path, inspect_run(tmp_path, "duckdb", uid), strict=True)
