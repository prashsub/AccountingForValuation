import json
import runpy
from pathlib import Path
from unittest.mock import patch

import pytest

from valuation import staging
from valuation.periodic import compare_dates

trial = runpy.run_path(str(Path(__file__).with_name("run_free_edition.py")))


def test_reject_wrong_wheel_before_workspace_access(tmp_path):
    wheel = tmp_path / "accounting_for_valuation-test.whl"
    wheel.write_bytes(b"wrong")
    with pytest.raises(ValueError, match="wheel"):
        trial["baseline"](wheel, tmp_path)


def test_bundle_contains_only_trial_config(tmp_path):
    folder = tmp_path / "bundle"
    trial["manifest"](folder, "trial_1")
    spec = json.loads((folder / "databricks.yml").read_bytes())
    assert list(folder.iterdir()) == [folder / "databricks.yml"]
    assert spec["bundle"]["name"] == "trial_1"
    job, = spec["resources"]["jobs"].values()
    assert job["name"] == "trial_1" and job["timeout_seconds"] == 1200
    assert not {"schedule", "continuous", "trigger", "job_clusters"} & job.keys()
    assert job["tasks"][0]["python_wheel_task"]["entry_point"] == "afv_stage"


def test_cli_isolation(tmp_path, monkeypatch):
    host = "https://dbc-example.cloud.databricks.com"
    monkeypatch.setenv("DATABRICKS_TOKEN", "unrelated")
    monkeypatch.setenv("DATABRICKS_BUNDLE_ROOT", "other")
    monkeypatch.setenv("BUNDLE_VAR_schema", "other")
    monkeypatch.setenv("DATABRICKS_CONFIG_FILE", "local-profile")
    with pytest.raises(ValueError):
        trial["client"](tmp_path, host + "?query", "free", {})
    call = trial["client"](tmp_path, host, "free", {"schema": "trial"})
    with patch("subprocess.run") as command:
        call("bundle", "validate")
    args, kwargs = command.call_args
    env = kwargs["env"]
    assert args[0] == ["databricks", "bundle", "validate", "--profile", "free"]
    assert not {"DATABRICKS_TOKEN", "DATABRICKS_BUNDLE_ROOT"} & env.keys()
    assert env["DATABRICKS_CONFIG_FILE"] == "local-profile"
    assert env["DATABRICKS_HOST"] == host and env["BUNDLE_VAR_schema"] == "trial"
    assert kwargs["check"] and kwargs["cwd"] == tmp_path


@pytest.mark.parametrize("fault", [
    None, "transfer", "job", "wrong_job", "incomplete", "altered", "cleanup"
])
def test_trial_evidence(tmp_path, fault):
    fixture = tmp_path / "periodic.json"
    fixture.write_bytes(trial["FIXTURE"].read_bytes())
    expected = compare_dates(json.loads(fixture.read_bytes()))
    wheel = tmp_path / "example.whl"
    wheel.write_bytes(b"offline transfer test")
    calls, events, files = [], [], {}
    remote = "dbfs:/Volumes/workspace/new_trial/incoming"

    def call(*args, data=False):
        calls.append(args)
        if args[0] == "current-user":
            return {"id": "example"}
        if args[:2] == ("fs", "cp"):
            source, target = args[2:]
            if target.startswith(remote):
                files[target] = Path(source).read_bytes()
            else:
                Path(target).write_bytes(b"bad" if fault == "transfer" else files[source])
        if args == ("bundle", "summary"):
            return {"resources": {"jobs": {"offline_parity": {"id": "9"}}}}
        if args[:2] == ("bundle", "run"):
            uid = staging.stage(fixture, tmp_path / "simulated")
            for key in ("complete", "result.json"):
                content = (tmp_path / "simulated" / uid / key).read_bytes()
                if (fault, key) in [("incomplete", "complete"), ("altered", "result.json")]:
                    content = b"{}"
                files[f"{remote}/results/{uid}/{key}"] = content
        if args[:2] == ("jobs", "list-runs"):
            return [dict(job_id=8 if fault == "wrong_job" else 9, run_id=10,
                         state=dict(result_state="FAILED" if fault == "job" else "SUCCESS"))]
        if args[:2] == ("volumes", "delete") and fault == "cleanup":
            raise ValueError("cleanup failed")

    def run():
        trial["experiment"](call, tmp_path, "workspace", "new_trial", wheel, expected,
                            lambda step, **kw: events.append(step), True)

    if fault:
        with pytest.raises(ValueError):
            run()
        assert ("parity" in events) == (fault == "cleanup")
        assert "schema_deleted" not in events
        if fault != "cleanup":
            assert ("bundle", "destroy", "--auto-approve") not in calls
        if fault == "transfer":
            assert ("bundle", "deploy") not in calls
    else:
        run()
        assert events[-4:] == ["parity", "bundle_destroyed", "volume_deleted", "schema_deleted"]
        assert calls[-2:] == [("volumes", "delete", "workspace.new_trial.incoming"),
                              ("schemas", "delete", "workspace.new_trial")]
        assert {k for k in files if "/results/" not in k} == {
            remote + "/periodic.json", remote + "/example.whl"}
