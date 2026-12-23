"""Append-only local results with a separate projection cache."""

import hashlib
import json
from pathlib import Path

import duckdb


def encode(obj):
    return json.dumps(obj, sort_keys=True, allow_nan=False, ensure_ascii=False)


def digest(obj):
    return hashlib.sha256(encode(obj).encode()).hexdigest()


def revision():
    return digest(
        {p.name: p.read_text(encoding="utf8") for p in Path(__file__).parent.glob("*.py")}
    )


def connect(folder):
    folder.mkdir(exist_ok=True, parents=True)
    db = duckdb.connect(str(folder / "history.duckdb"))
    db.execute("CREATE TABLE IF NOT EXISTS runs (id VARCHAR PRIMARY KEY, body VARCHAR)")
    db.execute("CREATE TABLE IF NOT EXISTS latest (key VARCHAR PRIMARY KEY, id VARCHAR)")
    db.execute("CREATE TABLE IF NOT EXISTS forecasts (id VARCHAR PRIMARY KEY, body VARCHAR)")
    db.execute("CREATE TABLE IF NOT EXISTS last_failure (key VARCHAR PRIMARY KEY, id VARCHAR)")
    return db


def previous(db, key):
    result = db.execute("SELECT body FROM runs JOIN latest USING(id) WHERE key=?", [key]).fetchone()
    return json.loads(result[0]) if result else None


def last_failure(db, key):
    result = db.execute(
        "SELECT body FROM runs JOIN last_failure USING(id) WHERE key=?", [key]
    ).fetchone()
    return json.loads(result[0]) if result else None


def preflight(db, plans):
    """Check every alias before ingestion or report publication."""
    seen = set()
    for keys, cutoff in plans:
        for key in set(keys):
            if key in seen:
                raise ValueError("duplicate current assessment key")
            seen.add(key)
            for old in (previous(db, key), last_failure(db, key)):
                if old and old["cutoff"] > cutoff:
                    raise ValueError(
                        f"Earlier cutoff for {key}. Use --as-of to reconstruct history."
                    )


def record(db, key, row, rev, replay=False):
    return record_batch(db, [((key,), row)], rev, replay)[0]


def record_batch(db, batch, rev, replay=False):
    if replay:
        return [_prepare(row, rev, None) for _, row in batch]
    db.begin()
    try:
        preflight(db, [(keys, row["cutoff"]) for keys, row in batch])
        results = [_prepare(row, rev, previous(db, keys[0])) for keys, row in batch]
        failed = any(row.get("failed") for row in results)
        for (keys, _), row in zip(batch, results, strict=True):
            if failed and not row.get("failed"):
                continue
            db.execute("INSERT OR IGNORE INTO runs VALUES (?,?)", [row["id"], encode(row)])
            for key in set(keys):
                if failed:
                    db.execute("INSERT OR REPLACE INTO last_failure VALUES (?,?)", [key, row["id"]])
                else:
                    db.execute("DELETE FROM last_failure WHERE key=?", [key])
                    db.execute("INSERT OR REPLACE INTO latest VALUES (?,?)", [key, row["id"]])
        db.commit()
        return results
    except Exception:
        db.rollback()
        raise


def _prepare(row, rev, old):
    row.update(code=rev, formula="annual-2", config_id=digest(row["policy"]))
    uid = digest(row)
    if old and old.get("input_id") == uid:
        return dict(old, changes=["Check failed" if old.get("failed") else "No change"])
    row["input_id"] = uid
    row["id"] = digest([uid, old["id"] if old else None])
    changes = []
    if old and old["cutoff"] <= row["cutoff"]:
        for field, label in [
            ("quote", "Price"),
            ("inputs", "Source or assumptions"),
            ("annual", "Annual facts"),
            ("quarter", "Interim facts"),
            ("checks", "Reconciliation"),
            ("policy", "Settings"),
            ("code", "Model code"),
            ("cutoff", "Cutoff"),
            ("status", "Review flag"),
            ("warnings", "Evidence"),
        ]:
            if old.get(field) != row.get(field):
                changes.append(label)
        row["prior"] = dict(
            id=old["id"],
            quote=old.get("quote"),
            status=old["status"],
            reference=old.get("projection", {}).get("value"),
        )
    if "bridge" in row and old:
        from .bridge import since_previous

        row["comparison_to_previous"] = since_previous(old, row)
        if "Source or assumptions" in changes:
            changes.remove("Source or assumptions")
            if old.get("inputs", {}).get("study") != row["inputs"].get("study"):
                changes.append("Analyst choices")
            if old.get("inputs", {}).get("accessions") != row["inputs"].get("accessions"):
                changes.append("Filing history")
            if old.get("inputs", {}).get("selections") != row["inputs"].get("selections"):
                changes.append("Filing selection")
            if old.get("inputs", {}).get("issuer") != row["inputs"].get("issuer"):
                changes.append("Issuer review")
        if old.get("research", {}).get("forecast") != row["research"]["forecast"]:
            changes.append("Forecast")
    row["changes"] = changes or ["First observation"]
    if row.get("failed"):
        row["changes"] = ["Check failed"]
    return row
