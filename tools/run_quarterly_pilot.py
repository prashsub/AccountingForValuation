"""Prepare approved financial inputs and optionally execute a personal Free Edition pilot."""
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import tempfile
import time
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


SCRIPTS = ("pilot_job.py", "replay_platform.py")


def stage_path(token):
    require(re.fullmatch("[0-9a-f]{32}", token), "invalid run folder")
    return "dbfs:" + VOLUME + "/" + token


def wheel_path(wheel):
    return f"{VOLUME}/artifacts/{sha(wheel)}/{wheel.name}"


def bundle(folder, token, release, wheel):
    root = folder.resolve()
    require(not any((p / ".git").exists() for p in (root, *root.parents)),
            "generate the bundle outside any Git worktree")
    folder.mkdir()
    for script in SCRIPTS:
        shutil.copyfile(ROOT / script, folder / script)
    task = dict(task_key="quarterly", environment_key="research",
                spark_python_task=dict(python_file="./pilot_job.py", parameters=[token, release]))
    env = dict(environment_key="research", spec=dict(environment_version="4",
               dependencies=[wheel_path(wheel), "duckdb>=1.2,<3", "tzdata>=2025.1"]))
    spec = dict(name="AFV quarterly research", max_concurrent_runs=1,
                tasks=[task], environments=[env], timeout_seconds=1800)
    config = dict(bundle=dict(name="afv_quarterly_pilot"), sync=dict(include=list(SCRIPTS)),
                  resources=dict(jobs=dict(quarterly=spec)))
    (folder / "databricks.yml").write_text(json.dumps(config, indent=2), encoding="utf8")


def identity(call, email):
    me = call("current-user", "me", data=True)
    require(email and me.get("userName", "").casefold() == email.casefold() and me.get("id"),
            "wrong workspace identity")


def check_deployment(call, folder, jid, email, token, release, artifact):
    info = call("jobs", "get", jid, data=True)
    settings = info["settings"]
    owner = email.casefold()
    run_as = settings.get("run_as") or {}
    identities = [name for name in (info.get("run_as_user_name"), run_as.get("user_name")) if name]
    require(str(info["job_id"]) == jid and identities and not run_as.get("service_principal_name")
            and all(name.casefold() == owner for name in identities), "unverified run identity")
    task, = settings["tasks"]
    env, = settings["environments"]
    command = task["spark_python_task"]
    require(task["task_key"] == "quarterly" and task["environment_key"] == env["environment_key"]
            and command["parameters"] == [token, release]
            and command.get("source", "WORKSPACE") == "WORKSPACE" and not settings.get("git_source")
            and sorted(env["spec"]["dependencies"]) == sorted([artifact, "duckdb>=1.2,<3", "tzdata>=2025.1"]),
            "different deployed job or dependency")
    path = command["python_file"].removeprefix("/Workspace")
    parent = path.rsplit("/", 1)[0]
    require(path.casefold() == f"/users/{owner}/.bundle/afv_quarterly_pilot/default/files/pilot_job.py",
            "unexpected workspace script path")
    for script in SCRIPTS:
        destination = folder / ("readback-" + script)
        call("workspace", "export", parent + "/" + script, "--format", "AUTO",
             "--file", str(destination))
        require(destination.read_bytes() == (ROOT / script).read_bytes(),
                "workspace script mismatch: " + script)


def upload_wheel(call, wheel, folder):
    target = "dbfs:" + wheel_path(wheel)
    call("fs", "mkdir", target.rsplit("/", 1)[0])
    # cp without --overwrite leaves any previously published object untouched.
    call("fs", "cp", str(wheel.resolve()), target)
    readback = folder / "wheel-readback.whl"
    call("fs", "cp", target, str(readback))
    require(sha(readback) == sha(wheel), "wheel readback mismatch")


def journal(folder, **fields):
    with (folder / "events.jsonl").open("a", encoding="utf8") as f:
        print(json.dumps(fields, sort_keys=True), file=f, flush=True)
        os.fsync(f.fileno())
    print(fields["step"], folder.name, flush=True)


def remove_stage(call, token, wheel_name=None):
    remote = stage_path(token)
    allowed = {n + ".parquet" for n in job.INPUTS} | {"inputs.json", "fact_valuation.parquet",
                                                        "verified.json"}
    if wheel_name:
        allowed.add(wheel_name)
    entries = call("fs", "ls", remote, data=True) or []
    require(all(item["name"] in allowed and item["is_directory"] is False for item in entries),
            "unexpected staging content, preserving run")
    for item in entries:
        call("fs", "rm", remote + "/" + item["name"])
    call("fs", "rm", remote)


def recover(call, root, token, proof, wheel, email):
    """Explicit cleanup only. A matching successful retry must already exist."""
    stage_path(token)
    stage_path(proof)
    require(token != proof, "expected a different verified retry")
    old, new = root / token, root / proof
    require(not (old / "complete.json").exists(), "already cleaned")
    receipt = json.loads((new / "complete.json").read_bytes())
    prior = json.loads((old / "local.json").read_bytes())
    require(receipt["cleaned"] is True and receipt["token"] == proof and
            all(receipt[k] == v for k, v in prior.items()) and prior["issuers"] == 500,
            "different release or unsuccessful retry")
    identity(call, email)
    jid = receipt["job"]
    run = call("jobs", "get-run", str(receipt["run"]), data=True)
    require(str(run["job_id"]) == jid and run["run_id"] == receipt["run"]
            and run["state"]["result_state"] == "SUCCESS",
            "missing workspace confirmation")
    legacy = old / "bundle/.databricks/bundle/default/resources.json"
    if legacy.exists():
        item = json.loads(legacy.read_bytes())["state"]["resources.jobs.quarterly"]
        cmd = item["state"]["tasks"][0]["spark_python_task"]
        require(str(item["__id__"]) == jid and cmd["parameters"] == [token, prior["release"]],
                "old deployment mismatch")
    else:
        events = [json.loads(line) for line in (old / "events.jsonl").read_text().splitlines()]
        require(any(e.get("job") == jid and e["step"] == "stage_created" for e in events),
                "no matching stage record")
    remote = stage_path(token)
    check = old / ("remote-" + uuid.uuid4().hex + ".json")
    call("fs", "cp", remote + "/inputs.json", str(check))
    require(sha(check) == prior["release"] == sha(old / "stage/inputs.json"), "foreign stage")
    active = call("jobs", "list-runs", "--job-id", jid, "--active-only", data=True)
    require(active in ([], None, {"runs": []}), "job still active or status unknown")
    remove_stage(call, token, wheel.name if legacy.exists() else None)
    journal(old, step="recovered", proof=proof)


def run_job(call, folder, jid, token):
    submitted = call("jobs", "run-now", jid, "--idempotency-token", token, "--no-wait", data=True)
    rid = str(int(submitted["run_id"]))
    journal(folder, step="submitted", job=jid, run=rid)
    deadline = time.monotonic() + 2100
    previous = None
    while time.monotonic() < deadline:
        run = call("jobs", "get-run", rid, data=True)
        require(str(run["job_id"]) == jid and str(run["run_id"]) == rid, "run identity mismatch")
        state = run["state"]
        status = state.get("life_cycle_state")
        if previous != status:
            print("Run", rid, status, flush=True)
            previous = status
        if state.get("result_state") or status in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}:
            require(state.get("result_state") == "SUCCESS", "run " + rid + " failed: " +
                    str(state.get("state_message", status)))
            return run["run_id"]
        time.sleep(12)
    raise TimeoutError("Check job run " + rid + " before retrying")


def live(call, folder, token, wheel, spec, expected, email):
    remote = stage_path(token)
    identity(call, email)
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
    upload_wheel(call, wheel, folder)
    call("bundle", "deploy")
    summary = call("bundle", "summary", data=True)
    jid = str(int(summary["resources"]["jobs"]["quarterly"]["id"]))
    check_deployment(call, folder, jid, email, token, expected["release"], wheel_path(wheel))
    journal(folder, step="scripts_verified", job=jid, wheel=sha(wheel))
    stage = folder / "stage"
    job.check_names(spec["tables"])
    require(sha(stage / "inputs.json") == expected["release"], "changed transfer manifest")
    call("fs", "mkdir", remote)
    journal(folder, step="stage_created", job=jid)
    call("fs", "cp", str(stage / "inputs.json"), remote + "/inputs.json")
    for name in job.INPUTS:
        path = stage / (name + ".parquet")
        require(sha(path) == spec["tables"][name]["sha256"], "changed input " + name)
        call("fs", "cp", str(path), remote + "/" + path.name)
    rid = run_job(call, folder, jid, token)
    result = folder / "verified.json"
    call("fs", "cp", remote + "/verified.json", str(result))
    counts = {name: table["rows"] for name, table in spec["tables"].items()}
    counts["fact_valuation"] = expected["count"]
    job.match(dict(expected, token=token, counts=counts), json.loads(result.read_bytes()))
    receipt = dict(job=jid, run=rid, token=token, **expected)
    (folder / "parity.json").write_bytes(encoded(receipt))
    journal(folder, step="parity_verified", job=jid, run=rid)
    remove_stage(call, token)
    (folder / "complete.json").write_bytes(encoded(dict(receipt, cleaned=True)))
    journal(folder, step="complete", job=jid, run=rid)
    print(json.dumps(receipt))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--release", type=Path, required=True)
    p.add_argument("--wheel", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--free-workspace")
    p.add_argument("--profile", default="AFV_FREE")
    p.add_argument("--cleanup-failed", nargs=2, metavar=("FAILED_TOKEN", "VERIFIED_TOKEN"))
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
    owner = os.environ.get("AFV_PILOT_OWNER")
    if args.free_workspace:
        require(owner, "set expected personal workspace identity")
    if args.cleanup_failed:
        require(args.free_workspace, "cleanup requires the personal profile and a verified retry")
        call = client(args.out.resolve(), args.free_workspace, args.profile, {})
        recover(call, args.out.resolve(), *args.cleanup_failed, wheel, owner)
        return
    token = uuid.uuid4().hex
    folder = args.out.resolve() / token
    print("Pilot evidence:", folder, flush=True)
    spec, expected = prepare(args.release, folder / "stage")
    (folder / "local.json").write_bytes(encoded(expected))
    print("Local price-free replay", token, expected, flush=True)
    with tempfile.TemporaryDirectory(prefix="afv-quarterly-") as temp:
        work = Path(temp) / "bundle"
        bundle(work, token, expected["release"], wheel)
        shutil.copyfile(work / "databricks.yml", folder / "deployed-config.json")
        if args.free_workspace:
            call = client(work, args.free_workspace, args.profile, {})
            try:
                live(call, folder, token, wheel, spec, expected, owner)
            except Exception as exc:
                journal(folder, step="stopped", error=type(exc).__name__)
                raise


if __name__ == "__main__":
    main()
