import json
import shutil
from pathlib import Path
from unittest.mock import patch

import pytest

from valuation import staging
from valuation.periodic import compare_dates


def test_bundle_parameters():
    spec = json.loads(Path("examples/serverless/databricks.yml").read_text())
    (job,) = spec["resources"]["jobs"].values()
    assert not {"schedule", "trigger", "continuous", "job_clusters"} & job.keys()
    assert not spec.get("targets") and not spec.get("workspace")
    assert all("default" not in field for field in spec["variables"].values())
    (task,) = job["tasks"]
    (env,) = job["environments"]
    assert task["environment_key"] == env["environment_key"]
    assert env["spec"]["dependencies"] == ["${var.wheel_path}"]
    assert env["spec"]["environment_version"] == "${var.environment_version}"
    wheel = task["python_wheel_task"]
    assert wheel["entry_point"] == "afv_stage"
    assert wheel["package_name"] == "accounting-for-valuation"
    assert "${var.catalog}/${var.schema}/${var.volume}" in wheel["parameters"][1]


def test_staged_parity(tmp_path):
    source = tmp_path / "fixture.json"
    shutil.copyfile("examples/periodic.json", source)
    before = source.read_bytes()
    expected = compare_dates(json.loads(before))
    folder = tmp_path / "results"
    for _ in range(2):
        assert not staging.main(["--input", str(source), "--output", str(folder)])
        assert staging.read(folder, expected["id"]) == expected
    assert source.read_bytes() == before
    run = folder / expected["id"]
    (run / "result.json").write_text("{}")
    with pytest.raises(ValueError):
        staging.read(folder, expected["id"])
    with pytest.raises(ValueError):
        staging.stage(source, folder)


def test_interrupted_publication(tmp_path):
    source = Path("examples/periodic.json")
    expected = compare_dates(json.loads(source.read_bytes()))
    with patch("valuation.staging.commit", side_effect=OSError):
        with pytest.raises(OSError):
            staging.stage(source, tmp_path)
    with pytest.raises(ValueError, match="incomplete"):
        staging.read(tmp_path, expected["id"])
    assert staging.stage(source, tmp_path) == expected["id"]
    assert staging.read(tmp_path, expected["id"]) == expected
    with pytest.raises(ValueError):
        staging.read(tmp_path, "../outside")
