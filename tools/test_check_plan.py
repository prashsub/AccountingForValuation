"""Offline tests for queue selection, run separately from valuation tests."""

import runpy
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
