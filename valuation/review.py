"""Private synthetic assessments. No connection to the legacy history database."""

import csv
import hashlib
import io
import json
import re
import tomllib
from datetime import UTC, date, datetime
from pathlib import Path
from uuid import uuid4

from . import __version__
from .attribution import explain_change
from .decisions import assess, day, source_fingerprint, validate_ledger, validate_sources
from .history import digest, encode, revision
from .report import render
from .screen import DEFAULT

VERSION = 1
SCENARIO = "annual-2 / flat residual reference / expiry stress"
PACKAGE = "accounting-for-valuation"


def unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate JSON key")
    return obj


def parse(text):
    return json.loads(text.lstrip("\ufeff"), object_pairs_hook=unique)


def read_csv(text):
    reader = csv.DictReader(io.StringIO(text.lstrip("\ufeff")), strict=True)
    columns = reader.fieldnames
    if not columns or len(columns) != len(set(columns)):
        raise ValueError("missing or duplicate CSV header")
    rows = list(reader)
    if any(None in r or None in r.values() for r in rows):
        raise ValueError("invalid CSV row width")
    return rows


def snapshot(name):
    path = Path(name)
    data = path.read_bytes()
    return dict(
        name=path.name,
        sha256=hashlib.sha256(data).hexdigest(),
        retrieved_at=datetime.now(UTC).isoformat(),
        text=data.decode("utf8"),
    )


def capture(args):
    sources = {"watchlist": snapshot(args.watchlist), "decisions": snapshot(args.decisions)}
    if Path(args.prices).is_file():
        sources["prices"] = snapshot(args.prices)
    cfg = {}
    if args.config:
        sources["config"] = snapshot(args.config)
        cfg = tomllib.loads(sources["config"]["text"].lstrip("\ufeff"))
        if set(cfg) - {"policy", "cutoff"}:
            raise ValueError("review config accepts only cutoff and policy")
    cutoff = day(args.as_of or cfg.get("cutoff", "2025-12-31"))
    if cutoff > date.today():
        raise ValueError("future cutoff")
    return dict(
        schema=VERSION,
        package=PACKAGE,
        package_version=__version__,
        code=revision(),
        scenario=SCENARIO,
        cutoff=cutoff.isoformat(),
        mode="historical recalculation" if args.as_of else "assessment",
        sources=sources,
        price_source="prices" if "prices" in sources else "missing",
        policy=DEFAULT | cfg.get("policy", {}),
    )


def inputs(manifest):
    files = manifest["sources"]
    watch = read_csv(files["watchlist"]["text"])
    quotes = read_csv(files["prices"]["text"]) if "prices" in files else []
    ledger = parse(files["decisions"]["text"])
    return watch, quotes, ledger


def bindings(watch, prior):
    """Carry earlier identities forward even if a security leaves the watchlist."""
    seen = dict(prior["manifest"]["source_bindings"]) if prior else {}
    for row in watch:
        key = encode([row["security"], row["claim"], row["source_id"]])
        fingerprint = source_fingerprint(row)
        if seen.setdefault(key, fingerprint) != fingerprint:
            raise ValueError(
                "Source ID reused with different evidence. Review a new source version."
            )
    return seen


def calculate(manifest, prior):
    watch, quotes, document = inputs(manifest)
    cutoff = day(manifest["cutoff"])
    policy = manifest["policy"]
    index = validate_sources(watch, cutoff)
    old_records = []
    if bindings(watch, prior) != manifest["source_bindings"]:
        raise ValueError("source bindings mismatch")
    previous = {}
    if prior:
        prev = prior["manifest"]
        if prev["cutoff"] > manifest["cutoff"]:
            raise ValueError("use --as-of for an earlier cutoff")
        old_records = inputs(prev)[2]["decisions"]
        if document["decisions"][: len(old_records)] != old_records:
            raise ValueError("decision log is append-only. Supersede existing IDs explicitly.")
        previous = {r["security"]: r for r in prior["rows"]}
    latest = validate_ledger(document, index, cutoff, verified_prefix=len(old_records))
    rows = []
    for sym, item in index.items():
        active = {k: d for (security, k), d in latest.items() if security == sym}
        r = assess(item, quotes, policy, cutoff, active)
        old = previous.get(sym)
        # A compact first, unadjusted comparison state, without recursive history.
        start = old["reference_state"] if old else assess(item, quotes, policy, cutoff, {})
        r["reference_state"] = start
        r["attribution"] = {"since_start": explain_change(start, r)}
        if old:
            r["attribution"]["previous"] = explain_change(old, r)
        r["decisions"] = [
            dict(
                d,
                rule_version=VERSION,
                source_fingerprint=r["source_fingerprint"],
                period="Forecast year " + d["field"][1],
                statements=["forward common earnings", "forecast retained equity"],
            )
            for d in document["decisions"]
            if d["security"] == sym
        ]
        r["price_basis"] = {
            k: r.get("quote", {}).get(k) for k in ("date", "basis", "currency", "provider")
        }
        r["changes"] = (
            ["First assessment"]
            if old is None
            else [
                name
                for k, name in (
                    ("quote", "Price"),
                    ("source_fingerprint", "Reported source"),
                    ("decisions", "Decision"),
                    ("policy", "Policy"),
                    ("cutoff", "Cutoff"),
                    ("status", "Eligibility / review"),
                    ("warnings", "Evidence"),
                )
                if old.get(k) != r.get(k)
            ]
            or ["No change"]
        )
        rows.append(r)
    return rows


def assumptions(rows):
    return {
        r["security"]: dict(
            source_id=r["reported"]["source_id"],
            claim=r["reported"]["claim"],
            input_id=r["input_id"],
            price_basis=r["price_basis"],
            forecast={k: float(r["inputs"][k]) for k in ("book", "e1", "d1", "e2", "d2")},
            decision_ids={k: v["id"] for k, v in r["active"].items()},
        )
        for r in rows
    }


def read_snapshot(store, uid):
    """Inspect a verified stored result without executing it under a different revision."""
    if not re.fullmatch(r"[0-9a-f]{64}", uid):
        raise ValueError("expected a complete stored run ID")
    path = store / (uid + ".json")
    if not path.is_file():
        raise ValueError("missing assessment snapshot")
    run = parse(path.read_text(encoding="utf8"))
    if digest(run) != uid:
        raise ValueError("snapshot digest mismatch")
    m = run["manifest"]
    if m["schema"] != VERSION or m["package"] != PACKAGE or m["scenario"] != SCENARIO:
        raise ValueError("unsupported assessment format")
    if assumptions(run["rows"]) != m["assumptions"]:
        raise ValueError("snapshot assumptions mismatch")
    for s in m["sources"].values():
        if hashlib.sha256(s["text"].encode()).hexdigest() != s["sha256"]:
            raise ValueError("source hash mismatch")
    return run


def load_run(store, uid):
    run = read_snapshot(store, uid)
    m = run["manifest"]
    if m["code"] != revision() or m["package_version"] != __version__:
        raise ValueError("package or code mismatch. Restore the matching wheel and snapshots.")
    return run


def atomic(path, text):
    temp = path.with_name("." + uuid4().hex + ".tmp")
    try:
        temp.write_text(text, encoding="utf8")
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)


def write_report(folder, uid, run, stem):
    m = run["manifest"]
    title = "Synthetic · " + m["mode"] + " · " + uid[:12]
    html = folder / (stem + ".html")
    atomic(html, render(run["rows"], title))
    atomic(folder / (stem + ".json"), encode(dict(run, run_id=uid)))
    print(html.resolve())
    print("Run", uid)
    for r in run["rows"]:
        print(r["security"], r["status"], *r["changes"])


def review(args, folder):
    store = folder / "assessments"
    if args.command == "replay":
        if (
            not args.security
            or args.as_of
            or args.config
            or args.decisions
            or args.watchlist is not None
            or args.prices is not None
        ):
            raise ValueError("replay needs only a stored run ID and --out")
        uid = args.security
        run = load_run(store, uid)
        m = run["manifest"]
        prior = load_run(store, m["prior_id"]) if m["prior_id"] else None
        if encode(calculate(m, prior)) != encode(run["rows"]):
            raise ValueError("stored assessment does not reproduce")
        write_report(folder, uid, run, "stored-" + uid)
        return
    store.mkdir(exist_ok=True, parents=True)
    head = store / "latest"
    lock = store / "writing.lock"
    # One local writer at a time. A failed validation cannot advance the head.
    with lock.open("x") as handle:
        handle.write("Exclusive review writer")
    try:
        prior_id = (
            head.read_text(encoding="ascii").strip() if not args.as_of and head.exists() else None
        )
        prior = load_run(store, prior_id) if prior_id is not None else None
        m = capture(args)
        m["prior_id"] = prior_id
        watch, _, _ = inputs(m)
        if args.as_of and head.exists():
            # Reject a conflicting ID without copying later observations into the cutoff run.
            bindings(watch, load_run(store, head.read_text(encoding="ascii").strip()))
        m["source_bindings"] = bindings(watch, prior)
        rows = calculate(m, prior)
        m["assumptions"] = assumptions(rows)
        run = dict(manifest=m, rows=rows)
        uid = digest(run)
        path = store / (uid + ".json")
        if path.exists():
            load_run(store, uid)
        else:
            atomic(path, encode(run))
        write_report(folder, uid, run, "historical" if args.as_of else "review")
        if not args.as_of:
            atomic(head, uid)
    finally:
        lock.unlink(missing_ok=True)
