"""Versioned read-only adapters. No writes to either source store."""

from dataclasses import asdict, dataclass
from datetime import date

import duckdb

from . import history, review
from .history import digest, encode
from .screen import screen


@dataclass(frozen=True)
class Manifest:
    schema: int
    store: str
    source_schema: int
    uid: str
    prior: str | None
    body_id: str
    code: str
    cutoff: str


def _legacy(folder, uid):
    with duckdb.connect(str(folder / "history.duckdb"), read_only=True) as db:
        row = db.execute("SELECT body FROM runs WHERE id=?", [uid]).fetchone()
    if not row:
        raise ValueError("missing assessment")
    body = review.parse(row[0])
    if body.get("formula") != "annual-2" or "schema" in body:
        raise ValueError("unsupported legacy schema")
    prior = body.get("prior", {}).get("id")
    # _prepare hashes the financial row before adding lineage and derived change labels.
    extras = {"input_id", "id", "changes", "prior", "comparison_to_previous"}
    input_id = digest({k: v for k, v in body.items() if k not in extras})
    if (
        body.get("id") != uid
        or body.get("input_id") != input_id
        or digest([input_id, prior]) != uid
    ):
        raise ValueError("legacy digest mismatch")
    return body, prior


def _read(folder, store, uid):
    if store == "review":
        body = review.read_snapshot(folder / "assessments", uid)
        m = body["manifest"]
        prior = m["prior_id"]
        schema = m["schema"]
        if type(schema) is not int:
            raise ValueError("unsupported schema")
    elif store == "duckdb":
        body, prior = _legacy(folder, uid)
        m = body
        schema = 0
    else:
        raise ValueError("unsupported store")
    return Manifest(1, store, schema, uid, prior, digest(body), m["code"], m["cutoff"]), body


def inspect_run(folder, store, uid):
    return _read(folder, store, uid)[0]


def verify(folder, manifest, *, strict=False):
    if (
        type(manifest.schema) is not int
        or manifest.schema != 1
        or type(manifest.source_schema) is not int
    ):
        raise ValueError("unsupported manifest schema")
    actual, body = _read(folder, manifest.store, manifest.uid)
    if actual != manifest:
        raise ValueError("manifest mismatch")
    if not strict:
        return body
    if actual.code != history.revision():
        raise ValueError("code mismatch")
    if actual.store == "review":
        store = folder / "assessments"
        run = review.load_run(store, actual.uid)
        prior = review.load_run(store, actual.prior) if actual.prior else None
        rebuilt = dict(manifest=run["manifest"], rows=review.calculate(run["manifest"], prior))
    else:
        if body.get("inputs", {}).get("review") != "synthetic" or "bridge" in body:
            raise ValueError("strict replay unavailable without complete synthetic inputs")
        quotes = [body["quote"]] if "quote" in body else []
        row = screen(body["inputs"], quotes, date.fromisoformat(actual.cutoff), body["policy"])
        prior = _legacy(folder, actual.prior)[0] if actual.prior else None
        rebuilt = history._prepare(row, actual.code, prior)
    if encode(rebuilt) != encode(body):
        raise ValueError("strict replay mismatch")
    return body


def migrate_copy(folder, manifest, destination):
    """Export a separate manifest, leaving legacy readers usable for rollback."""
    verify(folder, manifest)
    data = encode(asdict(manifest))
    try:
        with destination.open("x", encoding="utf8") as handle:
            handle.write(data)
    except FileExistsError:
        if destination.read_text(encoding="utf8") != data:
            raise ValueError("different migration destination already exists") from None
    if destination.read_text(encoding="utf8") != data:
        raise ValueError("incomplete manifest")
    return Manifest(**review.parse(data))
