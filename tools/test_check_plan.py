"""Offline tests for queue selection, run separately from valuation tests."""

import runpy
from dataclasses import replace
from pathlib import Path

import pytest

planner = runpy.run_path(str(Path(__file__).with_name("check_plan.py")))
PROOF = "[proof](docs/PROGRESS.md#m0-01-attempt-1)"


def plan(*rows):
    table = [
        "<!-- plan:start -->",
        "| ID | Requires | Mode | State | Outcome and proof | Evidence |",
        "|---|---|---|---|---|---|",
        *[f"|{row}|" for row in rows],
        "<!-- plan:end -->",
    ]
    return planner["eligible"](planner["parse"]("\n".join(table)))


def test_priority_and_gates():
    assert plan(
        f"M0-01|-|auto|done|repair|{PROOF}",
        "M0-02|M0-01|review|todo|inspect|-",
        "M0-03|M0-02|auto|todo|gated|-",
        "M0-04|-|owner|todo|deploy|-",
        "M0-05|-|auto|todo|open|-",
        "M0-06|-|auto|active|resume|-",
        f"M0-07|-|auto|blocked|missing data|{PROOF}",
    ) == (["M0-06", "M0-05"], ["M0-02 (review)", "M0-04 (owner)"], ["M0-07"])


def test_no_automatic_work():
    assert plan("M0-01|-|review|todo|inspect|-") == ([], ["M0-01 (review)"], [])


@pytest.mark.parametrize(
    "rows",
    [
        ["M0-01|M0-01|auto|todo|cycle|-"],
        ["M0-01|M0-02|auto|todo|one|-", "M0-02|M0-01|auto|todo|two|-"],
        ["M0-01|M0-02|auto|todo|missing|-"],
        ["M0-01|-|auto|todo|one|-"] * 2,
        ["M0-01|-|auto|active|one|-", "M0-02|-|auto|active|two|-"],
        ["M0-01|-|review|todo|one|-", "M0-02|M0-01|auto|active|two|-"],
        ["M0-01|-|auto|done|unverified|-"],
        ["M0-01|-|auto|blocked|unverified|-"],
        ["M0-01|-|other|todo|typo|-"],
        ["M0-01|-|auto|closed|typo|-"],
    ],
)
def test_invalid_plans(rows):
    with pytest.raises(ValueError):
        plan(*rows)


def test_real_data_and_chapter_audit_can_progress_independently():
    ready, gates, blocked = plan(
        f"M9-07|-|auto|done|baseline|{PROOF}",
        f"M9B-01|M9-07|auto|blocked|filings|{PROOF}",
        "M9B-02|M9-07|auto|todo|context|-",
        "M9B-03|M9-07|auto|todo|prices|-",
        "M9B-06|M9B-01,M9B-02|auto|todo|panel|-",
        "M9-04|M9B-03,M9B-06|auto|todo|benchmark|-",
        "M10-01|M9-07|auto|todo|audit|-",
    )
    assert ready == ["M9B-02", "M9B-03", "M10-01"]
    assert gates == [] and blocked == ["M9B-01"]


@pytest.mark.parametrize("key", ["M9BB-01", "M9b-01", "M9B-1", "MB-01"])
def test_invalid_milestone_suffix(key):
    with pytest.raises(ValueError, match="invalid or duplicate ID"):
        plan(f"{key}|-|auto|todo|invalid|-")


def test_microsoft_handoff_and_transfer_order():
    """Rehearse the real queue in memory without marking any work complete on disk."""
    tasks = planner["parse"]((planner["ROOT"] / "BACKLOG.md").read_text(encoding="utf-8"))
    targets = {
        "M11-05", "M11-06", "M11-08", "M12-01", "M12-02", "M13-01", "M13-02",
        "M13-03", "M13-04", "M13-05", "M9B-04", "M9B-06", "M9-04",
    }
    # Other milestones are outside this simulation. Treat their inputs as satisfied.
    tasks = {
        key: replace(task, state="todo", needs=tuple(n for n in task.needs if n in targets))
        for key, task in tasks.items()
        if key in targets
    }
    tasks["M9B-04"] = replace(tasks["M9B-04"], state="blocked")

    def finish(*keys):
        for key in keys:
            tasks[key] = replace(tasks[key], state="done")

    def ready():
        return planner["eligible"](tasks)[0]

    assert tasks["M11-08"].mode == "review"
    assert ready() == ["M11-05"]
    finish("M11-05")
    assert ready() == ["M11-06"]
    finish("M11-06")
    assert ready() == ["M12-01", "M13-01"]
    assert "M11-08 (review)" in planner["eligible"](tasks)[1]
    finish("M12-01")
    assert ready() == ["M12-02", "M13-01"]
    tasks["M12-02"] = replace(tasks["M12-02"], state="blocked")
    assert ready() == ["M13-01"]
    finish("M13-01")
    assert ready() == ["M13-02", "M13-03", "M13-04"]
    tasks["M13-02"] = replace(tasks["M13-02"], state="blocked")
    assert ready() == ["M13-03", "M13-04"]
    finish("M13-03", "M13-04")
    assert not ready()
    finish("M13-02")
    finish("M9B-04")
    assert ready() == ["M13-05"]
    tasks["M9B-04"] = replace(tasks["M9B-04"], state="blocked")
    finish("M13-05")
    assert not ready()
    tasks["M9B-04"] = replace(tasks["M9B-04"], state="todo")
    assert ready() == ["M9B-04"]
    finish("M9B-04")
    assert ready() == ["M9B-06"]
    finish("M9B-06")
    assert ready() == ["M9-04"]


def test_pause_excludes_tasks_and_holds_dependents():
    assert plan(
        f"M16-01|-|auto|paused|hold|{PROOF}",
        "R1-01|M16-01|auto|todo|dependent|-",
        f"R1-02|-|review|paused|review|{PROOF}",
        "R2-01|-|auto|todo|independent|-",
    ) == (["R2-01"], [], [])


def test_pause_requires_evidence_and_is_not_completion():
    with pytest.raises(ValueError, match="progress or commit link"):
        plan("M16-01|-|auto|paused|hold|-")
    with pytest.raises(ValueError, match="unfinished prerequisites"):
        plan(f"M16-01|-|auto|paused|hold|{PROOF}", "R1-01|M16-01|auto|active|bad|-")


@pytest.mark.parametrize("key", ["R-01", "R1-1", "R0-01", "R1A-01"])
def test_malformed_reset_ids(key):
    with pytest.raises(ValueError, match="invalid or duplicate ID"):
        plan(f"{key}|-|auto|todo|invalid|-")


def test_reset_runs_to_completion_without_unpausing_history():
    source = (planner["ROOT"] / "BACKLOG.md").read_text(encoding="utf-8")
    actual = planner["parse"](source)
    order = ["R1-01", "R1-02", "R1-03", "R2-01", "R2-02", "R2-03"]
    history = {"M16-01", "M16-02", "M16-03", "M16-04"}
    tasks = {k: replace(actual[k], state="todo") for k in order}
    for key in history:
        tasks[key] = replace(actual[key], state="paused",
                             needs=tuple(n for n in actual[key].needs if n in history))

    def ready():
        return planner["eligible"](tasks)[0]

    assert ready() == ["R1-01", "R2-01"]
    tasks["R1-01"] = replace(tasks["R1-01"], state="blocked")
    assert ready() == ["R2-01"]
    tasks["R2-01"] = replace(tasks["R2-01"], state="done")
    assert ready() == ["R2-02"]
    tasks["R2-02"] = replace(tasks["R2-02"], state="done")
    assert not ready()
    for key in order:
        tasks[key] = replace(tasks[key], state="todo")
    for key in order:
        assert ready()[0] == key
        tasks[key] = replace(tasks[key], state="done")
    assert not ready()
