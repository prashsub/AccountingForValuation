import json
from pathlib import Path

import pytest

import run_quarterly_pilot as runner


TOKEN = "a" * 32
RELEASE = "b" * 64
OWNER = "owner@example.invalid"


def test_isolated_bundle_never_deploys_below_ignored_private_directory(tmp_path):
    parent = tmp_path / "repo"
    parent.mkdir()
    (parent / ".git").mkdir()
    (parent / ".gitignore").write_text("private/\n")
    wheel = tmp_path / "library.whl"
    wheel.write_bytes(b"sample")
    with pytest.raises(ValueError):
        runner.bundle(parent / "private", TOKEN, RELEASE, wheel)
    folder = tmp_path / "clean"
    runner.bundle(folder, TOKEN, RELEASE, wheel)
    assert {p.name for p in folder.iterdir()} == {*runner.SCRIPTS, "databricks.yml"}
    config = json.loads((folder / "databricks.yml").read_bytes())
    assert config["sync"]["include"] == list(runner.SCRIPTS)
    spec = config["resources"]["jobs"]["quarterly"]
    assert "permissions" not in spec and "run_as" not in spec
    dependency = spec["environments"][0]["spec"]["dependencies"][0]
    assert TOKEN not in dependency and runner.sha(wheel) in dependency


def test_export_checks_job_identity_and_both_files(tmp_path):
    fail = {"user": OWNER}
    exports = []

    def call(*argv, data=False):
        if argv[:2] == ("jobs", "get"):
            return dict(job_id=1, run_as_user_name=fail["user"], settings=dict(
                tasks=[dict(task_key="quarterly", environment_key="research", spark_python_task=dict(
                    python_file="/Workspace/Users/" + OWNER + "/.bundle/afv_quarterly_pilot/default/files/pilot_job.py",
                    parameters=[TOKEN, RELEASE]))],
                environments=[dict(environment_key="research", spec=dict(
                    dependencies=["artifact", "duckdb>=1.2,<3", "tzdata>=2025.1"]))]))
        assert argv[:2] == ("workspace", "export")
        name = argv[2].split("/")[-1]
        exports.append(name)
        if name == fail.get("missing"):
            raise FileNotFoundError(name)
        raw = (runner.ROOT / name).read_bytes()
        Path(argv[-1]).write_bytes(raw if name != fail.get("changed") else b"stale")

    def check():
        runner.check_deployment(call, tmp_path, "1", OWNER, TOKEN, RELEASE, "artifact")

    check()
    assert exports == list(runner.SCRIPTS)
    fail["missing"] = "pilot_job.py"
    with pytest.raises(FileNotFoundError):
        check()
    fail.pop("missing")
    fail["changed"] = "replay_platform.py"
    with pytest.raises(ValueError, match="mismatch"):
        check()
    fail["user"] = "someone-else@example.invalid"
    with pytest.raises(ValueError, match="identity"):
        check()


def test_recovery_never_removes_unknown_files_or_wheel(tmp_path):
    calls = []
    entries = [{"name": "inputs.json", "is_directory": False}]

    def call(*argv, data=False):
        if argv[:2] == ("fs", "ls"):
            return entries
        calls.append(argv)

    for token in ("", "../artifacts", TOKEN + "/..", "f" * 64):
        with pytest.raises(ValueError):
            runner.remove_stage(call, token)
    entries.append(dict(name="unexpected", is_directory=False))
    with pytest.raises(ValueError):
        runner.remove_stage(call, TOKEN)
    assert not calls
    entries.pop()
    runner.remove_stage(call, TOKEN)
    root = runner.stage_path(TOKEN)
    assert calls == [("fs", "rm", root + "/inputs.json"), ("fs", "rm", root)]
    with pytest.raises(ValueError):
        runner.recover(call, tmp_path, TOKEN, TOKEN, tmp_path / "wheel.whl", OWNER)


def test_run_cannot_be_substituted_by_latest_success(tmp_path):
    def call(*argv, data=False):
        if argv[:2] == ("jobs", "run-now"):
            assert argv[argv.index("--idempotency-token") + 1] == TOKEN
            return {"run_id": 11}
        assert argv == ("jobs", "get-run", "11")
        return dict(run_id=12, job_id=1, state={"result_state": "SUCCESS"})
    with pytest.raises(ValueError, match="identity"):
        runner.run_job(call, tmp_path, "1", TOKEN)


def test_live_requires_readback_before_first_financial_copy(tmp_path):
    stage = tmp_path / "stage"
    stage.mkdir()
    wheel = tmp_path / "example.whl"
    wheel.write_bytes(b"test")
    artifact = runner.wheel_path(wheel)
    spec = {"tables": {}}
    for name in runner.job.INPUTS:
        path = stage / (name + ".parquet")
        path.write_bytes(name.encode())
        spec["tables"][name] = {"rows": 0, "sha256": runner.sha(path)}
    (stage / "inputs.json").write_bytes(runner.encoded(spec))
    release = runner.job.key(spec)
    expected = dict(count=0, issuers=500, release=release)
    counts = dict.fromkeys((*runner.job.INPUTS, "fact_valuation"), 0)
    remote = runner.stage_path(TOKEN)
    files = {}
    exports = []
    missing = True

    def call(*args, data=False):
        action = args[:2]
        if action == ("current-user", "me"):
            return {"userName": OWNER, "id": "1"}
        if action == ("schemas", "list"):
            return [dict(owner=OWNER, name=runner.job.SCHEMA.split(".")[1], comment="AFV private research")]
        if action == ("volumes", "list"):
            return [dict(name="incoming")]
        if action == ("bundle", "summary"):
            return {"resources": {"jobs": {"quarterly": {"id": 1}}}}
        if action in [("bundle", "deploy"), ("bundle", "validate"), ("fs", "mkdir")]:
            return
        if action == ("jobs", "get"):
            return dict(job_id=1, run_as_user_name=OWNER, settings=dict(
                tasks=[dict(task_key="quarterly", environment_key="research", spark_python_task=dict(
                    python_file="/Workspace/Users/" + OWNER + "/.bundle/afv_quarterly_pilot/default/files/pilot_job.py",
                    parameters=[TOKEN, release]))], environments=[dict(environment_key="research",
                    spec=dict(dependencies=[artifact, "duckdb>=1.2,<3", "tzdata>=2025.1"]))]))
        if action == ("workspace", "export"):
            if missing:
                raise FileNotFoundError
            script = args[2].split("/")[-1]
            exports.append(script)
            Path(args[-1]).write_bytes((runner.ROOT / script).read_bytes())
        elif action == ("fs", "cp"):
            src, dst = args[2:]
            if src.startswith("dbfs:"):
                Path(dst).write_bytes(files[src])
            else:
                assert dst == "dbfs:" + artifact or exports == list(runner.SCRIPTS)
                files.setdefault(dst, Path(src).read_bytes())
        elif action == ("jobs", "run-now"):
            assert len(files) == 2 + len(runner.job.INPUTS)
            files[remote + "/verified.json"] = runner.encoded(dict(expected, counts=counts, token=TOKEN))
            return {"run_id": 22}
        elif action == ("jobs", "get-run"):
            return dict(job_id=1, run_id=22, state={"result_state": "SUCCESS"})
        elif action == ("fs", "ls"):
            return [dict(name=k.split("/")[-1], is_directory=False) for k in files if k.startswith(remote + "/")]
        elif action == ("fs", "rm"):
            assert (tmp_path / "parity.json").exists()
            if args[2] != remote:
                del files[args[2]]
        else:
            pytest.fail(str(args))

    with pytest.raises(FileNotFoundError):
        runner.live(call, tmp_path, TOKEN, wheel, spec, expected, OWNER)
    assert files == {"dbfs:" + artifact: b"test"}
    missing = False
    runner.live(call, tmp_path, TOKEN, wheel, spec, expected, OWNER)
    assert files == {"dbfs:" + artifact: b"test"}
    assert json.loads((tmp_path / "complete.json").read_bytes())["run"] == 22


def test_cleanup_requires_same_release_and_idle_job(tmp_path):
    proof = "c" * 32
    old, new = tmp_path / TOKEN, tmp_path / proof
    new.mkdir()
    (old / "stage").mkdir(parents=True)
    manifest = old / "stage/inputs.json"
    manifest.write_bytes(b"{}")
    prior = {"release": runner.sha(manifest), "issuers": 500, "fingerprint": RELEASE}
    (old / "local.json").write_bytes(runner.encoded(prior))
    runner.journal(old, step="stage_created", job="1")
    complete = new / "complete.json"
    receipt = dict(prior, job="1", token=proof, run=22, cleaned=True)
    complete.write_bytes(runner.encoded(dict(receipt, fingerprint="other")))
    removed = []
    active = True

    def call(*args, data=False):
        if args[:2] == ("current-user", "me"):
            return {"userName": OWNER, "id": "1"}
        if args[:2] == ("jobs", "get-run"):
            return dict(job_id=1, run_id=22, state={"result_state": "SUCCESS"})
        if args[:2] == ("jobs", "list-runs"):
            return [{"run_id": 24}] if active else {"runs": []}
        if args[:2] == ("fs", "cp"):
            Path(args[-1]).write_bytes(manifest.read_bytes())
        elif args[:2] == ("fs", "ls"):
            return [dict(name="inputs.json", is_directory=False)]
        else:
            assert args[:2] == ("fs", "rm")
            removed.append(args[2])

    def cleanup():
        runner.recover(call, tmp_path, TOKEN, proof, tmp_path / "test.whl", OWNER)

    with pytest.raises(ValueError, match="release"):
        cleanup()
    complete.write_bytes(runner.encoded(receipt))
    with pytest.raises(ValueError, match="active"):
        cleanup()
    assert not removed
    active = False
    cleanup()
    stage = runner.stage_path(TOKEN)
    assert removed == [stage + "/inputs.json", stage]
