"""Synthetic upgrade, failure and replay boundaries for SEC observations and assessments."""

import copy
import csv
import json
import runpy
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

from valuation import edgar, review
from valuation.cli import run
from valuation.history import connect, digest, encode, last_failure, previous
from valuation.sec import analyze

fixtures = runpy.run_path("tests/test_edgar.py")
feed, CIK, ACC, ISSUER = (fixtures[k] for k in ("feed", "CIK", "ACC", "ISSUER"))


def table(db, name):
    return db.execute(f"SELECT * FROM {name} ORDER BY ALL").fetchall()


def test_tied_selections_idempotent_and_quarantined(tmp_path, monkeypatch):
    class Fixed(datetime):
        @classmethod
        def now(cls, tz):
            return cls(2025, 9, 1, tzinfo=tz)

    monkeypatch.setattr(edgar, "datetime", Fixed)
    sub, facts = feed(tmp_path)
    path = tmp_path / f"{CIK}-submissions.json"
    with connect(tmp_path) as db:
        for sic in ("3000", "6000", "3000"):
            sub["sic"] = sic
            path.write_text(json.dumps(sub))
            docs, state = edgar.ingest(db, CIK, tmp_path, True, "")
            assert docs[ACC]["sic"] == sic and state == "updated"
        rows = table(db, "filing_selections")
        assert len(rows) == 12 and len(table(db, "filings")) == 8
        assert len({r[4] for r in rows}) == 1
        assert edgar.ingest(db, CIK, tmp_path, True, "") == (docs, "unchanged")
        assert docs[ACC]["selection_seq"] == 3
        for item in facts["facts"]["us-gaap"]["Assets"]["units"]["USD"]:
            if item["accn"] == ACC:
                item["val"] += 1
        (tmp_path / f"{CIK}-facts.json").write_text(json.dumps(facts))
        with pytest.raises(ValueError, match="changed facts"):
            edgar.ingest(db, CIK, tmp_path, True, "")
        assert table(db, "filing_selections") == rows
    with connect(tmp_path) as db:
        assert edgar.ingest(db, CIK, tmp_path / "empty", True, "")[0] == docs


def test_selection_insert_failure_rolls_back_payload(tmp_path):
    sub, _ = feed(tmp_path)
    with connect(tmp_path) as db:
        edgar.ingest(db, CIK, tmp_path, True, "")
        before = table(db, "filings"), table(db, "filing_selections")
        db.execute("CREATE UNIQUE INDEX inject_failure ON filing_selections(cik,acc)")
        sub["sic"] = "6000"
        (tmp_path / f"{CIK}-submissions.json").write_text(json.dumps(sub))
        with pytest.raises(duckdb.ConstraintException):
            edgar.ingest(db, CIK, tmp_path, True, "")
        assert (table(db, "filings"), table(db, "filing_selections")) == before


def test_old_payloads_are_not_fictional_selections(tmp_path):
    feed(tmp_path)
    with connect(tmp_path / "original") as db:
        edgar.ingest(db, CIK, tmp_path, True, "")
        payloads = table(db, "filings")
    with connect(tmp_path / "upgrade") as db:
        db.execute("""CREATE TABLE filings (cik VARCHAR,acc VARCHAR,version VARCHAR,
          stamp VARCHAR,body VARCHAR,PRIMARY KEY(cik,acc,version))""")
        db.executemany("INSERT INTO filings VALUES (?,?,?,?,?)", payloads)
        docs, _ = edgar.ingest(db, CIK, tmp_path / "none", True, "")
        assert docs[ACC]["legacy_order_unknown"] and docs[ACC]["selection_seq"] is None
        assert table(db, "filing_selections") == []
        row = dict(inputs={}, warnings=[])
        analyze(row, docs, ISSUER, "2025-04-01")
        assert "order unknown" in row["warnings"][0]
        observed, _ = edgar.ingest(db, CIK, tmp_path, True, "")
        assert observed[ACC]["selection_seq"] == 1
        assert table(db, "filings") == payloads
        assert len(table(db, "filing_selections")) == 4


@pytest.mark.parametrize("form", ["10-K/A", "10-Q/A"])
def test_bounded_amendment_retry_and_force(tmp_path, monkeypatch, form):
    sub, full = feed(tmp_path, amend=True)
    recent = sub["filings"]["recent"]
    recent["form"][-1] = form
    acc = recent["accessionNumber"][-1]
    delayed = copy.deepcopy(full)
    for tag in delayed["facts"]["us-gaap"].values():
        for series in tag["units"].values():
            series[:] = [f for f in series if f["accn"] != acc]
    for tag in full["facts"]["us-gaap"].values():
        for series in tag["units"].values():
            for f in series:
                if f["accn"] == acc:
                    f["form"] = form
    calls = []

    def download(url, agent):
        if "submissions" in url:
            return sub
        calls.append(url)
        return delayed

    monkeypatch.setattr(edgar, "download", download)
    with connect(tmp_path) as db:
        for attempt in (1, 2, 3):
            docs, _ = edgar.ingest(db, CIK, tmp_path, False, "")
            assert docs[acc]["amendment_checks"] == attempt
            assert docs[acc]["amendment_state"] == ("pending" if attempt < 3 else "unresolved")
        moves = dict(oci=0, dividends=10, issues=0, buybacks=0, direct=0)
        issuer = dict(ISSUER, stable=True, reviewed_through=ACC, bridges={k: moves for k in docs})
        prior = dict(inputs={}, warnings=[])
        analyze(prior, docs, issuer, "2025-05-01")
        assert acc not in encode(prior)
        assert prior["annual"][-1]["acc"] == ACC
        row = dict(inputs={}, warnings=[])
        if form == "10-K/A":
            with pytest.raises(ValueError, match="missing assets"):
                analyze(row, docs, issuer, "2025-05-02")
        else:
            analyze(row, docs, issuer, "2025-05-02")
        assert "unresolved" in encode(row) and "scenario" not in row
    with connect(tmp_path) as db:
        delayed.update(full)
        assert edgar.ingest(db, CIK, tmp_path, False, "")[1] == "unchanged"
        assert len(calls) == 3
        docs, _ = edgar.ingest(db, CIK, tmp_path, False, "", force=True)
        assert len(docs[acc]["facts"]) == 5 and "amendment_state" not in docs[acc]
        assert edgar.ingest(db, CIK, tmp_path, False, "")[1] == "unchanged"
        assert len(calls) == 4
        earlier = dict(inputs={}, warnings=[])
        analyze(earlier, docs, issuer, "2025-05-01")
        assert earlier == prior


def current(folder, stem="watchlist"):
    return [(folder / (stem + ext)).read_bytes() for ext in (".json", ".html")]


def command(folder, **params):
    return SimpleNamespace(
        **(
            dict(
                command="scan",
                config=None,
                as_of=None,
                watchlist="examples/watchlist.csv",
                prices="examples/prices.csv",
                offline=True,
                decisions=None,
                out=folder,
                security=None,
            )
            | params
        )
    )


def test_scan_rejection_preserves_batch_and_report(tmp_path):
    args = command(tmp_path)
    run(args)
    originals = current(tmp_path)
    with connect(tmp_path) as db:
        before = table(db, "latest")
    watch = tmp_path / "new.csv"
    watch.write_text(Path(args.watchlist).read_text().replace("DEMO", "NEW"))
    args.watchlist = watch
    args.config = tmp_path / "settings.toml"
    args.config.write_text('cutoff = "2025-12-30"')
    with pytest.raises(ValueError, match="--as-of"):
        run(args)
    args.as_of = "2025-12-30"
    run(args)
    assert current(tmp_path) == originals
    assert json.loads((tmp_path / "replay.json").read_text(encoding="utf8"))[0]["security"] == "NEW"
    with connect(tmp_path) as db:
        assert table(db, "latest") == before and previous(db, "NEW") is None


def issuer(sym, cik, day, excluded=True):
    return f"""
[[issuers]]
security="{sym}"
cik="{cik}"
class="common"
study_date="{day}"
""" + ('industry="bank"\nexclusion="Funding review"\n' if excluded else 'industry="operating"\n')


@pytest.mark.parametrize("sym,cik", [("TEST", "0000000002"), ("RENAMED", CIK)])
def test_refresh_preflights_effective_dates_and_aliases(tmp_path, sym, cik):
    cfg = tmp_path / "settings.toml"
    args = command(tmp_path, command="refresh", config=cfg)
    header = 'cutoff="2025-12-31"\n'
    cfg.write_text(header + issuer("TEST", CIK, "2025-12-31"))
    run(args)
    with connect(tmp_path) as db:
        before = table(db, "latest")
        assert previous(db, "TEST") == previous(db, CIK + "/common")
    run(args)
    originals = current(tmp_path)
    cfg.write_text(
        header + issuer("NEW", "0000000001", "2025-12-31") + issuer(sym, cik, "2025-12-30")
    )
    with pytest.raises(ValueError, match="--as-of"):
        run(args)
    with connect(tmp_path) as db:
        assert table(db, "latest") == before and len(table(db, "runs")) == 1
    args.as_of = "2025-12-30"
    run(args)
    with connect(tmp_path) as db:
        assert table(db, "latest") == before
    assert current(tmp_path) == originals


def test_failed_refresh_visible_without_replacing_success(tmp_path, capsys):
    cfg = tmp_path / "settings.toml"
    args = command(tmp_path, command="refresh", config=cfg)
    header = 'cutoff="2025-12-31"\nimports="missing"\n'
    healthy = header + issuer("TEST", CIK, "2025-12-31")
    cfg.write_text(healthy)
    run(args)
    before = current(tmp_path)
    cfg.write_text(
        header
        + issuer("OTHER", "0000000002", "2025-12-31")
        + issuer("TEST", CIK, "2025-12-31", False)
    )
    assert run(args) == 2
    assert current(tmp_path) == before
    assert json.loads(current(tmp_path, "failed")[0])[1]["failed"]
    with connect(tmp_path) as db:
        assert previous(db, "OTHER") is None
        assert "failed" not in previous(db, "TEST")
        assert last_failure(db, "TEST") == last_failure(db, CIK + "/common")
    capsys.readouterr()
    run(command(tmp_path, command="explain", security="TEST"))
    assert json.loads(capsys.readouterr().out)["failed"]
    cfg.write_text(healthy)
    run(args)
    with connect(tmp_path) as db:
        assert not table(db, "last_failure")
        assert len(table(db, "runs")) == 2


def decision_args(tmp_path):
    return command(tmp_path, watchlist=tmp_path / "watch.csv", decisions="examples/exclude.json")


def write_watch(args, *rows):
    with args.watchlist.open("w", encoding="utf8", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def source():
    with Path("examples/review.csv").open() as f:
        return next(csv.DictReader(f))


def test_source_disappears_returns_and_reverses(tmp_path):
    args = decision_args(tmp_path)
    item = source()
    other = dict(item, security="OTHER", source_id="U1")
    write_watch(args, item, other)
    run(args)
    original = json.loads(current(tmp_path, "review")[0])
    store = tmp_path / "assessments"
    first = original["run_id"]
    write_watch(args, dict(other, source_id="U2", book="125"))
    run(args)
    last = (store / "latest").read_text()
    before = current(tmp_path, "review")
    for key, value in [
        ("unit", "EUR/share"),
        ("claim_date", "2024-12-31"),
        ("e1", "17"),
        ("e1", "unavailable"),
        ("book", "100.00000000000000001"),
        ("d2", "5"),
        ("diluted_shares", "1041"),
        ("other_claim", ""),
    ]:
        write_watch(args, dict(item, **{key: value}))
        with pytest.raises(ValueError, match="evidence|source amount"):
            run(args)
    args.as_of = "2025-12-31"
    with pytest.raises(ValueError, match="evidence"):
        run(args)
    assert not (tmp_path / "historical.json").exists()
    args.as_of = None
    assert (store / "latest").read_text() == last and current(tmp_path, "review") == before
    same = dict(
        reversed(
            list(
                dict(
                    item, e1="15.000", e2="1.6e1", other_claim="-0", ending_shares="1000.00"
                ).items()
            )
        )
    )
    write_watch(args, other, same)
    run(args)
    restored = json.loads(current(tmp_path, "review")[0])["rows"][1]
    assert restored["input_id"] == original["rows"][0]["input_id"]
    assert restored["decisions"][0]["source_fingerprint"] == restored["source_fingerprint"]
    args.decisions = "examples/reverse.json"
    run(args)
    assert json.loads(current(tmp_path, "review")[0])["rows"][1]["inputs"]["e2"] == 16
    run(command(tmp_path, command="replay", security=first, watchlist=None, prices=None))
    assert json.loads(current(tmp_path, "stored-" + first)[0]) == original


def test_inspect_old_snapshot_but_disallow_execution(tmp_path):
    args = decision_args(tmp_path)
    write_watch(args, source())
    run(args)
    store = tmp_path / "assessments"
    old = json.loads(current(tmp_path, "review")[0])
    old.pop("run_id")
    old["manifest"].pop("source_bindings")
    old["rows"][0].pop("source_fingerprint")
    old["rows"][0]["reference_state"].pop("source_fingerprint")
    old["rows"][0]["decisions"][0].pop("source_fingerprint")
    old["manifest"]["code"] = "old-code"
    old["manifest"]["package_version"] = "0.1.1.dev0"
    old_id = digest(old)
    (store / (old_id + ".json")).write_text(encode(old), encoding="utf8")
    assert review.read_snapshot(store, old_id) == old
    with pytest.raises(ValueError, match="mismatch"):
        review.load_run(store, old_id)
    (store / "latest").write_text(old_id)
    before = current(tmp_path, "review")
    with pytest.raises(ValueError, match="mismatch"):
        run(args)
    assert current(tmp_path, "review") == before
    assert (store / "latest").read_text() == old_id
