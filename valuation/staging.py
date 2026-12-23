"""Explicit filesystem inputs and immutable, content-checked comparison output."""

import argparse
import re
from pathlib import Path

from .history import digest, encode
from .periodic import compare_dates
from .review import atomic, parse


def read(folder, uid):
    if not re.fullmatch("[0-9a-f]{64}", uid):
        raise ValueError("invalid comparison ID")
    run = folder / uid
    marker = run / "complete"
    if not marker.is_file() or not (run / "result.json").is_file():
        raise ValueError("incomplete staged comparison")
    data = parse((run / "result.json").read_text(encoding="utf8"))
    if (
        marker.read_text(encoding="utf8") != uid
        or data.get("id") != uid
        or digest({k: v for k, v in data.items() if k != "id"}) != uid
    ):
        raise ValueError("staged comparison mismatch")
    return data


def commit(run, uid):
    atomic(run / "complete", uid)


def stage(source, folder):
    result = compare_dates(parse(source.read_text(encoding="utf-8-sig")))
    uid = result["id"]
    run = folder / uid
    run.mkdir(exist_ok=True, parents=True)
    if not (run / "complete").exists():
        path = run / "result.json"
        if path.exists():
            if path.read_text(encoding="utf8") != encode(result):
                raise ValueError("conflicting incomplete output")
        else:
            atomic(path, encode(result))
        if parse(path.read_text(encoding="utf8")) != result:
            raise ValueError("incomplete staged result")
        commit(run, uid)
    if read(folder, uid) != result:
        raise ValueError("different staged comparison")
    return uid


def main(argv=None):
    parser = argparse.ArgumentParser(description="Run a staged synthetic comparison")
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    print(stage(args.input, args.output))
