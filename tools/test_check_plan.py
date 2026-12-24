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
