"""Single-writer publication and optional chronological staging of local filings."""

import hashlib
from copy import deepcopy
from pathlib import Path

from .annual_screen import read
from .assessment import load
from .bundles import check
from .decisions import day
from .edgar import filings
from .history import digest, encode
from .review import atomic


def staged(cfg):
    c = deepcopy(cfg)
    events = []
    for issuer, src in c["issuers"].items():
        if not src.get("inbox") or src.get("metrics_allowed") is not True:
            continue
        try:
            raw = Path(src["submissions"]).read_bytes()
            check(hashlib.sha256(raw).hexdigest() == src["hashes"][1], "submissions changed")
            reports = filings(read(src["submissions"]), issuer)
            seen = {}
            for path in sorted(Path(src["inbox"]).glob("*.json")):
                key = path.stem
                # Only admit IDs whose staged inventory still agrees with the source store.
                obj = load(Path(c["capture"]), "quarters", key)
                check(digest(read(path)) == key, "inbox altered")
                item = obj["receipt"]
                acc = item["accession"]
                doc = reports[acc]
                check(
                    item["submissions"] == src["hashes"][1]
                    and doc["form"] in ("10-Q", "10-Q/A")
                    and doc["accepted"],
                    "wrong submission",
                )
                check(
                    acc not in seen and src.get("quarters", {}).get(acc, key) == key,
                    "duplicate filing",
                )
                seen[acc] = key
            if "rolling" in c:
                src["staged_receipts"] = seen
                if any(reports[acc]["form"] == "10-Q/A" for acc in seen):
                    src["intake_error"] = True
                if seen:
                    src["event_at"] = max(reports[acc]["available"] for acc in seen)
            else:
                check(seen, "empty inbox")
            src.setdefault("quarters", {}).update(seen)
            events.extend(reports[acc]["available"] for acc in seen)
        except (OSError, KeyError, ValueError, TypeError, AttributeError):
            src["intake_error"] = True
    if events and "rolling" not in c:
        (prior,) = c["compare_with"].values()
        check(day(max(events)) > day(prior), "stage must follow baseline")
        c["compare_with"] = {max(events): prior}
    return c


def latest(report):
    result = {}
    for row in report["rows"]:
        for r in row["dates"]:
            k = r.get("knowledge", {})
            found = k.get("filing")
            if "recovery" in r:
                ps = r["recovery"]["periods"]
                found = ps.get("current", ps["annual"])["source"]
            if found:
                result[(row["issuer"], found["acc"])] = found["available"]
    return result


def commit(root, report, page):
    root.mkdir(parents=True, exist_ok=True)
    uid = digest(report)
    body = encode(report)
    for folder, suffix, data in [("runs", "json", body), ("pages", "html", page)]:
        dest = root / folder / (uid + "." + suffix)
        dest.parent.mkdir(exist_ok=True)
        if dest.exists():
            check(dest.read_text(encoding="utf8") == data, "changed vintage")
        else:
            atomic(dest, data)
    # Exports are conveniences. A reader uses current with the two checked versions above.
    for name, data in [("watchlist.json", body), ("watchlist.html", page), ("current", uid)]:
        atomic(root / name, data)
    return uid


def refresh(cfg):
    from .research_watch import collect
    from .watch_page import render

    root = Path(cfg["output"]) / "watch"
    pointer = root / "current"
    previous = load(root, "runs", pointer.read_text(encoding="utf8")) if pointer.exists() else None
    if "rolling" in cfg:
        from .rolling import collect_live
        from .rolling import render as render_rolling

        check(previous is None or previous.get("schema") == "rolling-1", "use a separate trial")
        report, hits = collect_live(staged(cfg), previous)
        render = render_rolling
    else:
        check(previous is None or previous.get("schema") != "rolling-1", "use a separate trial")
        report, hits = collect(staged(cfg))
    now = latest(report)
    before = latest(previous) if previous else {}
    uid = commit(root, report, render(report))
    print(root / "watchlist.html", uid)
    print(
        encode(
            dict(
                mode="offline",
                dates=report["dates"],
                accounting_cache_hits=hits,
                initial_sources=len(now) if previous is None else 0,
                added_since_previous=len(now.keys() - before.keys()) if previous else 0,
                retained_sources=len(now.keys() & before.keys()),
                coverage=report["total"],
            )
        )
    )
    return 2 if report["total"]["errors"] else 0
