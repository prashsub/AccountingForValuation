"""Prepare approved financial inputs and optionally execute a personal Free Edition pilot."""
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import uuid
import zipfile

import duckdb
from valuation import coverage_delta
from valuation.index_claims import require
from valuation.index_sources import encoded, sha
import pilot_job as job
import replay_platform as replay
from run_free_edition import client

ROOT = Path(__file__).resolve().parent
VOLUME = "/Volumes/workspace/afv_quarterly_research/incoming"
EXTRA = {
    "dim_statement_document": "document_id cik accession form basis member document_role filed available fiscal_start period_end provenance",
    "fact_document_line": "document_id measure unit start_date amount state evidence",
    "fact_unified_statement": "unified_id financial_id line_id document_id slot start_date end_date measure unit amount state",
    "fact_book_review": "financial_id filing_id slot policy original_hold approach senior_tags cover_date cover_count shares share_basis equity ceiling book upper_book hold",
}


def prepare(folder, dest):
    meta = coverage_delta.verify(folder)
    check = replay.verify(folder)
    require(check["issuers"] == 500, "wrong population")
    spec = dict(periods=check["periods"], tables={})
    dest.mkdir(parents=True)
    with duckdb.connect() as db:
        replay.attach(db, folder / "parquet", meta["tables"], ["fact_snapshot", "dim_source"])
        require(not db.execute("""SELECT 1 FROM fact_snapshot s LEFT JOIN dim_source d USING(source_id)
                    WHERE d.source_type IS DISTINCT FROM 'SEC Companyfacts' LIMIT 1""").fetchone(),
                "unsupported financial source")
        for name in job.INPUTS:
            path = folder / "parquet" / (name + ".parquet")
            cols = (EXTRA[name].split() if name in EXTRA else
                    [k for k, _ in job.local_star.columns(name)])
            require(db.read_parquet(str(path)).columns == cols, "unexpected transfer columns")
            spec["tables"][name] = dict(meta["tables"][name], columns=cols)
            shutil.copyfile(path, dest / path.name)
    (dest / "inputs.json").write_bytes(encoded(spec))
    expected = dict(count=check["rows"], fingerprint=check["fingerprint"],
                    issuers=500, periods=check["periods"], release=job.key(spec))
    job.match(expected, job.calculate(dest, spec))
    # The local proof is never an upload candidate.
    (dest / "fact_valuation.parquet").unlink()
    return spec, expected


def bundle(folder, token, release, wheel):
    folder.mkdir()
    for script in ("pilot_job.py", "replay_platform.py"):
        shutil.copyfile(ROOT / script, folder / script)
    task = dict(task_key="quarterly", environment_key="research",
                spark_python_task=dict(python_file="./pilot_job.py", parameters=[token, release]))
    env = dict(environment_key="research", spec=dict(environment_version="4",
               dependencies=[VOLUME + "/" + token + "/" + wheel.name, "duckdb>=1.2,<3", "tzdata>=2025.1"]))
    spec = dict(name="AFV quarterly research", max_concurrent_runs=1,
                tasks=[task], environments=[env], timeout_seconds=1800)
    config = dict(bundle=dict(name="afv_quarterly_pilot"),
                  resources=dict(jobs=dict(quarterly=spec)))
    (folder / "databricks.yml").write_text(json.dumps(config, indent=2), encoding="utf8")


def live(call, folder, token, wheel, spec, expected, email):
    me = call("current-user", "me", data=True)
    require(me.get("userName", "").casefold() == email.casefold() and me.get("id"), "wrong user")
    call("bundle", "validate")
    schema = job.SCHEMA.split(".")[1]
    schemas = call("schemas", "list", "workspace", data=True)
    existing = next((s for s in (schemas or []) if s["name"] == schema), None)
    if existing:
        require(existing["owner"].casefold() == email.casefold() and
                existing.get("comment") == "AFV private research", "unrecognized schema")
    else:
        call("schemas", "create", schema, "workspace", "--comment", "AFV private research", data=True)
    volumes = call("volumes", "list", "workspace", schema, data=True)
    if not any(v["name"] == "incoming" for v in (volumes or [])):
        call("volumes", "create", "workspace", schema, "incoming", "MANAGED", data=True)
    remote = "dbfs:" + VOLUME + "/" + token
    call("fs", "mkdir", remote)
    stage = folder / "stage"
    for path in [wheel, stage / "inputs.json", *(stage / (n + ".parquet") for n in job.INPUTS)]:
        call("fs", "cp", str(path.resolve()), remote + "/" + path.name)
    call("bundle", "deploy")
    info = call("bundle", "summary", data=True)
    jid = str(int(info["resources"]["jobs"]["quarterly"]["id"]))
    call("bundle", "run", "quarterly")
    runs = call("jobs", "list-runs", "--job-id", jid, "--limit", "1", data=True)
    run, = (runs["runs"] if isinstance(runs, dict) else runs)
    require(str(run["job_id"]) == jid and run["state"]["result_state"] == "SUCCESS", "job failed")
    result = folder / "verified.json"
    call("fs", "cp", remote + "/verified.json", str(result))
    counts = {name: table["rows"] for name, table in spec["tables"].items()}
    counts["fact_valuation"] = expected["count"]
    job.match(dict(expected, token=token, counts=counts), json.loads(result.read_bytes()))
    receipt = dict(job=jid, run=run["run_id"], **expected)
    (folder / "parity.json").write_bytes(encoded(receipt))
    # Only the nonce-specific stage created above is removed. Delta history stays.
    require(re.fullmatch("[0-9a-f]{32}", token), "invalid run folder")
    call("fs", "rm", remote, "--recursive")
    (folder / "complete.json").write_bytes(encoded(dict(receipt, cleaned=True)))
    print(json.dumps(receipt))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--release", type=Path, required=True)
    p.add_argument("--wheel", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--free-workspace")
    p.add_argument("--profile", default="AFV_FREE")
    args = p.parse_args()
    wheel = args.wheel.resolve()
    require(re.fullmatch(r"accounting_for_valuation-[a-zA-Z0-9.]+-py3-none-any\.whl", wheel.name),
            "expected AFV wheel")
    import valuation
    installed = Path(valuation.__file__).parent.parent
    with zipfile.ZipFile(wheel) as z:
        names = z.namelist()
        require(all(re.fullmatch(r"valuation/[\w/]+\.py|valuation/examples/(prices|watchlist)\.csv|accounting_for_valuation-[\w.]+\.dist-info/[\w./-]+", n)
                    and ".." not in n for n in names), "unexpected wheel contents")
        for name in names:
            if name.startswith("valuation/"):
                require(z.read(name) == (installed / name).read_bytes(), "different local package")
    token = uuid.uuid4().hex
    folder = args.out.resolve() / token
    spec, expected = prepare(args.release, folder / "stage")
    bundle(folder / "bundle", token, expected["release"], wheel)
    (folder / "local.json").write_bytes(encoded(expected))
    print("Local price-free replay", token, expected, flush=True)
    if args.free_workspace:
        require(os.environ.get("AFV_PILOT_OWNER"), "set expected personal workspace identity")
        call = client(folder / "bundle", args.free_workspace, args.profile, {})
        live(call, folder, token, wheel, spec, expected, os.environ["AFV_PILOT_OWNER"])


if __name__ == "__main__":
    main()
