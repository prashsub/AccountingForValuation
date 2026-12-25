"""Optional local discovery from a pinned submissions catalog. Never a financial input."""

import argparse
import hashlib
import re
from pathlib import Path

import duckdb

from .annual_screen import read
from .assessment import load, store
from .bundles import check
from .decisions import day
from .edgar import available, link
from .history import encode
from .review import atomic

RELEASE = "2026-09-30"
SOURCE = "https://github.com/iangow/sec_submissions_data/releases/tag/" + RELEASE
CREDIT = (
    "Ian D. Gow, SEC Submissions Data, "
    + RELEASE
    + " (CC BY 4.0). Filtered locally. Original filings retain their rights."
)
PINS = {
    "filings.parquet": "f2e3c041cb8eb2cb4b251e11eae25f61b5e18fab0bef34544b912611c0fd219e",
    "tickers.parquet": "7c5681f8d9abcf20c7046d9fed0ddbca15269476170cc231587b1babebed9ced",
}
PERIODIC = ("10-K", "10-Q", "20-F", "40-F")
FORMS = PERIODIC + ("8-K", "6-K")


def verify(folder):
    m = read(folder / "manifest.json")
    check(
        m.get("version") == m.get("snapshot_date") == RELEASE and m.get("license") == "CC-BY-4.0",
        "unreviewed release",
    )
    for name, pin in PINS.items():
        (spec,) = [v for v in m["files"] if v["name"] == name]
        path = folder / name
        check(
            spec["sha256"] == pin and path.stat().st_size == spec["size_bytes"], "unexpected asset"
        )
        with path.open("rb") as f:
            check(hashlib.file_digest(f, "sha256").hexdigest() == pin, "changed archive")


def classify(origin, interpretation):
    # File-wide inference was provisional even before the label was renamed.
    return origin in (
        "sgml",
        "live_pair",
        "trusted_snapshot_eastern",
        "cross_cik_pair",
    ) and interpretation in ("utc", "eastern")


def timeline(records, at):
    cutoff = day(at)
    leads = []
    reports = {}
    for doc in records:
        filed = day(doc["filed"])
        if filed >= cutoff:
            continue
        when = doc["available"]
        if when:
            check(day(when) > filed, "unsafe filing lag")
            if day(when) > cutoff:
                continue
        leads.append(doc)
        if doc["form"] in PERIODIC and doc.get("end"):
            check(day(doc["end"]) <= filed, "future period")
            prior = reports.get(doc["form"])
            if not prior or (doc["end"], doc["filed"]) > (prior["end"], prior["filed"]):
                reports[doc["form"]] = doc
    return dict(
        leads=leads,
        reports=reports,
        amendments=sum(d["form"].endswith("/A") for d in leads),
        unconfirmed=sum(d["available"] is None for d in leads),
    )


def extract(folder, records, since):
    """Read whole-market files offline. Only selected CIKs enter the local store."""
    verify(folder)
    keys = {r["issuer_id"] for r in records if r.get("issuer_id")}
    check(keys and all(re.fullmatch("[0-9]{10}", k) for k in keys), "check intake identifiers")
    ids = sorted(map(int, keys))
    check(day(since) < day(RELEASE), "review window")
    out = {k: dict(directory=[], records=[]) for k in keys}
    with duckdb.connect(
        config={"autoinstall_known_extensions": False, "autoload_known_extensions": False}
    ) as db:
        db.execute("SET TimeZone='UTC'")
        db.execute("SET threads=2")
        for cik, symbol, venue in db.execute(
            "SELECT cik,ticker,exchange FROM read_parquet(?) WHERE cik=ANY(?) ORDER BY ALL",
            [str(folder / "tickers.parquet"), ids],
        ).fetchall():
            out[str(cik).zfill(10)]["directory"].append(dict(symbol=symbol, venue=venue))
        lines = db.execute(
            """
            SELECT cik, accessionNumber, filingDate, reportDate, acceptanceDateTime,
                   form, timestamp_provenance, timestamp_interpretation, timestamp_reference_id
            FROM read_parquet(?)
            WHERE cik=ANY(?) AND filingDate>=? AND filingDate<? AND form=ANY(?)
            ORDER BY cik, filingDate, accessionNumber
        """,
            [
                str(folder / "filings.parquet"),
                ids,
                day(since),
                day(RELEASE),
                list(FORMS) + [f + "/A" for f in FORMS],
            ],
        ).fetchall()
        for cik, acc, filed, end, stamp, form, origin, kind, ref in lines:
            key = str(cik).zfill(10)
            trusted = stamp and ref and classify(origin, kind)
            accepted = stamp.isoformat() if trusted else None
            out[key]["records"].append(
                dict(
                    acc=acc,
                    form=form,
                    filed=filed.isoformat(),
                    end=end.isoformat() if end else None,
                    accepted=accepted,
                    available=available(filed.isoformat(), accepted) if accepted else None,
                    provenance=origin,
                    interpretation=kind,
                    reference=ref,
                    url=link(key, acc),
                )
            )
    return dict(snapshot=RELEASE, source=SOURCE, credit=CREDIT, since=since, pins=PINS, issuers=out)


def lookup(options, cache, row):
    if not cache:
        data = load(Path(options["root"]), "catalogs", options["index"])
        check(data["pins"] == PINS and data["snapshot"] == RELEASE, "catalog mismatch")
        cache.update(data)
    review = row.get("review", {})
    key = review.get("issuer_id")
    record = cache["issuers"].get(key)
    if not record:
        return
    at = row["cutoff"]
    report = timeline(record["records"], at)
    report.update(
        snapshot=RELEASE,
        since=cache["since"],
        source=SOURCE,
        credit=CREDIT,
        incomplete=at >= RELEASE or at <= cache["since"],
        issuer=key,
        index=options["index"],
    )
    if at >= RELEASE:
        aliases = review.get("aliases", {})
        hits = [x for x in record["directory"] if x["symbol"] == aliases.get("directory")]
        report["directory"] = hits
        report["venue_conflict"] = any(x["venue"] != review.get("venue") for x in hits)
    row["catalog"] = report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("intake", type=Path)
    parser.add_argument("store", type=Path)
    parser.add_argument("--since", required=True)
    args = parser.parse_args()
    try:
        data = extract(args.archive, read(args.intake)["rows"], args.since)
        uid = store(args.store, "catalogs", data)
        atomic(args.store / "catalog.json", encode(dict(root=str(args.store.resolve()), index=uid)))
    except (OSError, TypeError, AttributeError, KeyError, ValueError, duckdb.Error):
        parser.error("Check the pinned local release, intake file, period and private store.")


if __name__ == "__main__":
    main()
