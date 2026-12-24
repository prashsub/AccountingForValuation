"""Validate the Markdown queue and print eligible work. No writes or network."""

import argparse
import re
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HEADER = ["ID", "Requires", "Mode", "State", "Outcome and proof", "Evidence"]


@dataclass(frozen=True)
class Task:
    key: str
    needs: tuple[str, ...]
    mode: str
    state: str
    outcome: str
    evidence: str


def parse(text):
    begin, end = "<!-- plan:start -->", "<!-- plan:end -->"
    if text.count(begin) != 1 or text.count(end) != 1 or text.index(begin) >= text.index(end):
        raise ValueError("expected one ordered plan marker pair")
    lines = text.split(begin)[1].split(end)[0].strip().splitlines()
    rows = []
    for line in lines:
        if not (line.startswith("|") and line.endswith("|")):
            raise ValueError(f"invalid table line {line!r}")
        fields = [part.strip() for part in line[1:-1].split("|")]
        if len(fields) != len(HEADER) or not all(fields):
            raise ValueError(f"expected six nonempty fields in {line!r}")
        rows.append(fields)
    if len(rows) < 3 or rows[0] != HEADER or any(not re.fullmatch("-{3,}", x) for x in rows[1]):
        raise ValueError("missing header, separator or tasks")

    tasks = {}
    for key, requires, mode, state, outcome, evidence in rows[2:]:
        if not re.fullmatch(r"(?:M[0-9]+[A-Z]?|R[1-9][0-9]*)-[0-9]{2}", key) or key in tasks:
            raise ValueError(f"invalid or duplicate ID {key}")
        if mode not in {"auto", "review", "owner"}:
            raise ValueError(f"{key} invalid mode")
        if state not in {"todo", "active", "done", "blocked", "paused"}:
            raise ValueError(f"{key} invalid state")
        if state in {"done", "blocked", "paused"} and not re.search(
            r"\[[^\]]+\]\((?:docs/PROGRESS\.md#[a-z0-9-]+|"
            r"https://github\.com/prashsub/AccountingForValuation/commit/[a-f0-9]{7,40})\)",
            evidence,
        ):
            raise ValueError(f"{key} needs a progress or commit link")
        needs = () if requires == "-" else tuple(s.strip() for s in requires.split(","))
        if len(set(needs)) != len(needs):
            raise ValueError(f"{key} duplicate dependency")
        tasks[key] = Task(key, needs, mode, state, outcome, evidence)
    return tasks


def eligible(tasks):
    visited, visiting = set(), set()

    def visit(key):
        if key in visiting:
            raise ValueError(f"dependency cycle through {key}")
        if key in visited:
            return
        visiting.add(key)
        for dep in tasks[key].needs:
            if dep not in tasks:
                raise ValueError(f"{key} unknown prerequisite {dep}")
            visit(dep)
        visiting.remove(key)
        visited.add(key)

    for key in tasks:
        visit(key)
    active, ready, gates, blocked = [], [], [], []
    for item in tasks.values():
        complete = all(tasks[dep].state == "done" for dep in item.needs)
        if not complete and item.state in {"active", "done"}:
            raise ValueError(f"{item.key} has unfinished prerequisites")
        if item.state == "paused":
            continue
        if item.state == "blocked":
            blocked.append(item.key)
        elif complete and item.state != "done":
            if item.mode != "auto":
                gates.append(f"{item.key} ({item.mode})")
            elif item.state == "active":
                active.append(item.key)
            else:
                ready.append(item.key)
    if len(active) > 1:
        raise ValueError("multiple active implementation tasks")
    return active + ready, gates, blocked


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--next", action="store_true", help="only print the next ID or NONE")
    args = parser.parse_args()
    try:
        tasks = parse((ROOT / "BACKLOG.md").read_text(encoding="utf-8-sig"))
        ready, gates, blocked = eligible(tasks)
        progress = (ROOT / "docs/PROGRESS.md").read_text(encoding="utf-8")
        anchors = {
            re.sub(r"[^a-z0-9 -]", "", line[3:].lower()).replace(" ", "-")
            for line in progress.splitlines()
            if line.startswith("## ")
        }
        for item in tasks.values():
            for anchor in re.findall(r"docs/PROGRESS\.md#([a-z0-9-]+)", item.evidence):
                if anchor not in anchors:
                    raise ValueError(f"{item.key} missing progress heading {anchor}")
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    first = ready[0] if ready else "NONE"
    if args.next:
        print(first)
        return
    done = sum(item.state == "done" for item in tasks.values())
    print(f"Plan valid. {done}/{len(tasks)} done. Next automatic task: {first}")
    if ready:
        print(tasks[first].outcome)
    print("Other eligible tasks:", ", ".join(ready[1:]) or "none")
    print("Awaiting decisions:", ", ".join(gates) or "none")
    print("Blocked:", ", ".join(blocked) or "none")
    paused = [item.key for item in tasks.values() if item.state == "paused"]
    print("Paused:", ", ".join(paused) or "none")


if __name__ == "__main__":
    main()
