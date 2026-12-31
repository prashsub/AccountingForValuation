"""Compare an installed AFV wheel with a disposable Free Edition bundle job."""
import argparse
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import re
import subprocess
import uuid

from valuation import staging
from valuation.periodic import compare_dates

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
FIXTURE = EXAMPLES / "periodic.json"
FIXTURE_SHA = "549d6f86479208f8afbaafa9b4a0719ad5b588460c1762932c6475922f22486a"


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def baseline(wheel, out):
    dist = importlib.metadata.distribution("accounting-for-valuation")
    origin = json.loads(dist.read_text("direct_url.json") or "{}")
    installed = origin.get("archive_info", {}).get("hashes", {}).get("sha256")
    if sha(wheel) != installed or Path(staging.__file__).resolve() != Path(
        dist.locate_file("valuation/staging.py")
    ).resolve():
        raise ValueError("use an isolated environment installed from this wheel")
    fixture = out / "periodic.json"
    fixture.write_bytes(FIXTURE.read_bytes().replace(b"\r\n", b"\n"))
    if sha(fixture) != FIXTURE_SHA:
        raise ValueError("unexpected public fixture")
    expected = compare_dates(json.loads(fixture.read_bytes()))
    for _ in range(2):
        uid = staging.stage(fixture, out / "local")
        if staging.read(out / "local", uid) != expected:
            raise ValueError("local wheel mismatch")
    return expected


def manifest(folder, name):
    spec = json.loads((EXAMPLES / "serverless/databricks.yml").read_bytes())
    spec["bundle"]["name"] = name
    job = spec["resources"]["jobs"]["offline_parity"]
    job["name"] = name
    job["timeout_seconds"] = 1200
    folder.mkdir()
    (folder / "databricks.yml").write_text(json.dumps(spec, indent=2), encoding="utf8")


def client(folder, host, profile, variables):
    if not re.fullmatch(r"https://dbc-[a-z0-9-]+\.cloud\.databricks\.com", host):
        raise ValueError("expected personal Free Edition AWS workspace URL")
    if not re.fullmatch(r"[A-Za-z0-9_-]+", profile):
        raise ValueError("invalid profile")
    env = {k: v for k, v in os.environ.items()
           if not k.upper().startswith(("DATABRICKS_", "BUNDLE_VAR_"))
           or k.upper() == "DATABRICKS_CONFIG_FILE"}
    env.update(DATABRICKS_HOST=host, DATABRICKS_AUTH_TYPE="databricks-cli",
               DATABRICKS_AITOOLS_AUTO_INSTALL="false")
    env.update({"BUNDLE_VAR_" + k: v for k, v in variables.items()})

    def call(*args, data=False):
        cmd = ["databricks", *args, "--profile", profile]
        if data:
            cmd.extend(["--output", "json"])
        result = subprocess.run(cmd, cwd=folder, env=env, check=True, timeout=1800,
                                stdout=subprocess.PIPE if data else None)
        if data:
            return json.loads(result.stdout)

    return call


def verify_result(call, remote, folder, expected):
    uid = expected["id"]
    dest = folder / uid
    dest.mkdir(parents=True)
    for key in ("result.json", "complete"):
        call("fs", "cp", f"{remote}/results/{uid}/{key}", str(dest / key))
    if staging.read(folder, uid) != expected:
        raise ValueError("remote valuation mismatch")


def experiment(call, out, catalog, name, wheel, expected, record, cleanup):
    schema = f"{catalog}.{name}"
    volume = schema + ".incoming"
    remote = "dbfs:/Volumes/" + volume.replace(".", "/")
    if not call("current-user", "me", data=True).get("id"):
        raise ValueError("missing workspace identity")
    record("identity")
    call("bundle", "validate")
    record("validated")
    call("schemas", "create", name, catalog, data=True)
    record("schema_created", schema=schema)
    call("volumes", "create", catalog, name, "incoming", "MANAGED", data=True)
    record("volume_created")
    for path in (out / "periodic.json", wheel):
        target = remote + "/" + path.name
        check = out / ("download-" + path.name)
        call("fs", "cp", str(path), target)
        call("fs", "cp", target, str(check))
        if sha(check) != sha(path):
            raise ValueError("transfer mismatch")
    record("uploads_verified")
    call("bundle", "deploy")
    record("deployed")
    summary = call("bundle", "summary", data=True)
    job = str(int(summary["resources"]["jobs"]["offline_parity"]["id"]))
    record("running", job=job)
    call("bundle", "run", "offline_parity")
    runs = call("jobs", "list-runs", "--job-id", job, "--limit", "1", data=True)
    if isinstance(runs, dict):
        runs = runs["runs"]
    run, = runs
    if str(run["job_id"]) != job or run["state"]["result_state"] != "SUCCESS":
        raise ValueError("job did not succeed")
    record("job_succeeded", job=job, run=run["run_id"], duration_ms=run.get("run_duration"))
    verify_result(call, remote, out / "remote", expected)
    record("parity", comparison=expected["id"])
    if cleanup:
        call("bundle", "destroy", "--auto-approve")
        record("bundle_destroyed")
        call("volumes", "delete", volume)
        record("volume_deleted")
        call("schemas", "delete", schema)
        record("schema_deleted")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheel", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--free-workspace")
    parser.add_argument("--profile")
    parser.add_argument("--catalog")
    parser.add_argument("--cleanup", action="store_true")
    args = parser.parse_args()
    if args.free_workspace:
        if not args.profile or not re.fullmatch("[a-zA-Z][a-zA-Z0-9_]*", args.catalog or ""):
            parser.error("provide an OAuth profile and writable catalog")
    elif args.profile or args.catalog or args.cleanup:
        parser.error("workspace flags require --free-workspace")
    wheel, out = args.wheel.resolve(), args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)

    def record(step, **fields):
        line = json.dumps(dict(step=step, **fields))
        with (out / "events.jsonl").open("a", encoding="utf8") as log:
            print(line, file=log)
        print(line, flush=True)

    name = "afv_trial_" + uuid.uuid4().hex[:16]
    try:
        expected = baseline(wheel, out)
        record("local", comparison=expected["id"], wheel=sha(wheel), fixture=FIXTURE_SHA)
        if not args.free_workspace:
            return
        folder = out / "bundle"
        manifest(folder, name)
        variables = dict(catalog=args.catalog, schema=name, volume="incoming",
                         input_file="periodic.json", output_dir="results",
                         wheel_path=f"/Volumes/{args.catalog}/{name}/incoming/{wheel.name}",
                         environment_version="4")
        (out / "variables.json").write_text(json.dumps(variables), encoding="utf8")
        record("trial", name=name, environment="4")
        call = client(folder, args.free_workspace, args.profile, variables)
        experiment(call, out, args.catalog, name, wheel, expected, record, args.cleanup)
    except Exception as exc:
        record("failed", error=type(exc).__name__)
        raise


if __name__ == "__main__":
    main()
