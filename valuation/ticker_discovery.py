"""Resolve only by dated original filing. A current SEC directory supplies search keys."""

import json
import re

from .filing_selection import discover
from .financial_store import day, issue, publish, require
from .history import digest, encode
from .ledger_intake import Intake
from .ledger_transport import DIRECTORY
from .local_list import symbol


def associations(raw):
    obj = json.loads(raw)
    fields = obj["fields"]
    require(
        len(fields) == len(set(fields))
        and {"cik", "ticker", "exchange", "name"} <= set(fields)
        and obj["data"],
        "directory format",
    )
    rows = {}
    for values in obj["data"]:
        item = dict(zip(fields, values, strict=True))
        code = item["cik"]
        require(type(code) is int and 0 < code < 10**10, "directory issuer")
        name = item["ticker"]
        if name:
            rows.setdefault(name.upper(), set()).add(f"{code:010d}")
    require(rows, "empty directory")
    return rows


def lookup(leads, name, at):
    keys = set()
    for entry in leads:
        if symbol(name) in {symbol(alias) for alias in entry["aliases"]} and day(
            entry["since"]
        ) <= at <= day(entry["through"]):
            require(re.fullmatch("[0-9]{10}", entry["issuer"]), "invalid issuer")
            keys.add(entry["issuer"])
    return sorted(keys)


def gap(row, error):
    code = str(error)
    if code.startswith("access") or isinstance(error, OSError):
        code = "transfer"
    if code in (
        "unconfirmed symbol",
        "competing cover facts",
        "different listing context",
        "ambiguous class",
    ):
        code = "alias"
    if code == "unsupported listing":
        code = "unsupported"
    if code not in ("rights", "alias", "unsupported", "transfer", "missing_original"):
        code = "integrity"
    problem = issue(code, "dated ticker search", row.get("lookup", []))
    advice = {
        "alias": "Check historical symbols and change notices. Add a dated lookup lead only after resolving competing issuers. The filing cover must still confirm the claim.",
        "missing_original": "Restore the permitted directory, submissions or selected index and primary, then retry this ticker and cutoff.",
        "unsupported": "Check the security title and venue. This claim needs specialist review.",
        "transfer": "Check the request journal and permitted access before resuming. Never retry a denied source.",
    }
    if code in advice:
        problem["next"] = advice[code]
    row.pop("identity", None)
    row.pop("lead", None)
    row.pop("manifest", None)
    row.update(status="withheld", gap=problem)


ERRORS = (ValueError, KeyError, OSError, TypeError, IndexError, SyntaxError, AttributeError)


def retained(db, vintage):
    """Build lookup leads from existing dated SEC submissions without importing a list."""
    result = {}
    for path in sorted((db.root / "index").glob("*")):
        if path.stat().st_size != 64:
            continue
        key = path.read_text(encoding="ascii")
        record = json.loads(db._read("record", key))
        if record["kind"] != "source" or record["available"] != vintage:
            continue
        item = record["data"]
        identity = item["identity"]
        cik = identity.get("issuer", "")
        if (
            identity.get("role") != "discovery"
            or item["origin"] != "SEC-EDGAR"
            or item["url"] != f"https://data.sec.gov/submissions/CIK{cik}.json"
        ):
            continue
        data = json.loads(db.raw(key, vintage))
        require(int(data["cik"]) == int(cik), "issuer")
        result[key] = {name.upper(): {cik} for name in data["tickers"]}
    require(result, "missing_original")
    return result


def plan(db, requests, settings, transport=None):
    vintage = day(settings["vintage"])
    pairs = [(symbol(t), day(at)) for t, at in requests]
    require(
        pairs and len(pairs) == len(set(pairs)) and max(at for _, at in pairs) <= vintage,
        "duplicate or future request",
    )
    intake = Intake(db, transport)
    snapshots = {}
    failure = None
    dates = sorted(set([vintage, *settings.get("prior_directories", [])]))
    if settings.get("lookup") == "retained-submissions":
        require(transport is None, "retained lookup is offline")
        dates = []
        try:
            snapshots = retained(db, vintage)
        except ERRORS as exc:
            failure = exc
    for when in dates:
        require(day(when) <= vintage, "future directory")
        try:
            # Historical directories must already exist. Today's list cannot be backdated.
            reader = intake if when == vintage else Intake(db)
            key, raw = reader.source(
                DIRECTORY, dict(role="directory", available=when), when, associations, revision=when
            )
            snapshots[key] = associations(raw)
        except ERRORS as exc:
            failure = exc
            break
    rows = []
    for name, at in pairs:
        references = (
            [key for key, members in snapshots.items() if name in members]
            if settings.get("lookup") == "retained-submissions"
            else list(snapshots)
        )
        row = dict(input=name, cutoff=at, lookup=references)
        rows.append(row)
        try:
            if failure is not None:
                raise failure
            hints = lookup(settings.get("historical_leads", []), name, at)
            keys = (
                set(hints)
                if hints
                else {cik for snapshot in snapshots.values() for cik in snapshot.get(name, ())}
            )
            row["candidates"] = sorted(keys)
            require(len(keys) == 1, "alias")
            cfg = dict(
                vintage=vintage,
                since=f"{int(at[:4]) - 4:04d}-01-01",
                directory=[dict(issuer=next(iter(keys)), aliases=[name], since=at, through=at)],
            )
            discover(intake, row, cfg)
            if "identity" in row:
                title = row["identity"]["title"].lower()
                require(
                    not re.search(
                        r"\bseries\b|\bclass\s+[a-z0-9-]+\s*(?:,|&|/|and |or )\s*(?:class )?[a-z0-9-]+\b",
                        title,
                    )
                    and title.count("class ") <= 1,
                    "ambiguous class",
                )
        except ERRORS as exc:
            gap(row, exc)
    result = dict(schema="intake-1", rows=rows, version="ticker-1", vintage=vintage)
    key = digest(result)
    publish(db.root / "plans" / (key + ".json"), encode(result).encode())
    for name, at in pairs:
        request = dict(schema="request-1", symbol=name, cutoff=at)
        publish(
            db.root / "requests" / (digest(request) + ".json"),
            encode(dict(request, plan=key)).encode(),
        )
    return result
