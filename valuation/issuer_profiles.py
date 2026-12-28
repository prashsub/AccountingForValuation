"""One private, atomic issuer file. Never use this registry to establish identity."""

import json
import os
import re
from contextlib import contextmanager
from copy import deepcopy
from pathlib import Path

from .financial_store import day, publish, require
from .history import digest, encode
from .share_disclosures import PROOF


def path(root, cik):
    require(re.fullmatch("[0-9]{10}", cik), "issuer key")
    return Path(root) / "issuers" / (cik + ".json")


@contextmanager
def exclusive(target):
    """The OS releases the writer lock even on interruption."""
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.with_suffix(".lock").open("a+b") as stream:
        stream.seek(0)
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(stream.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(stream, fcntl.LOCK_EX)
        yield


def case(row):
    item = row["verified_issuer"]
    identity = row.get("identity")
    at = day(row["cutoff"])
    fields = item["fields"]
    require(
        item["source"] and fields["TradingSymbol"].upper() == row["input"].upper(), "cover alias"
    )
    security = None
    if identity:
        require(item["issuer"] == identity["issuer"], "issuer mismatch")
        security = ":".join(identity[k] for k in ("issuer", "venue", "instrument", "claim"))
    reports = row["catalog"]["reports"]
    ends = sorted(r["end"] for r in reports if r["form"] == "10-K" and day(r["available"]) <= at)
    return dict(
        alias=row["input"],
        cutoff=at,
        security=security,
        cover=item,
        annual_ends=ends,
        selection=row.get("selection", {}).get("required", {}),
        unresolved=row.get("gap"),
    )


def validate(doc, cik):
    require(
        doc["schema"] == "issuer-1" and doc["issuer"] == cik and doc["cases"], "profile identity"
    )
    require(
        isinstance(doc["classification"], dict) and isinstance(doc["decisions"], list),
        "profile fields",
    )
    for k, c in doc["cases"].items():
        require(
            k == digest(c)
            and c["cover"]["issuer"] == cik
            and (c["security"] is None or c["security"].startswith(cik + ":"))
            and c["alias"].upper() == c["cover"]["fields"]["TradingSymbol"].upper(),
            "changed issuer evidence",
        )
        day(c["cutoff"])
    accepted = []
    for rule in doc["decisions"]:
        require(
            set(rule)
            <= {
                "id",
                "review",
                "active",
                "security",
                "treatment",
                "since",
                "through",
                "reason",
                "exclusions",
                "invalidate",
                "rollback",
                "evidence",
                "events",
                "field",
                "award_credits",
                "face_review",
            }
            and rule["id"] == digest({k: v for k, v in rule.items() if k != "id"})
            and rule["review"] == "assisted"
            and rule["active"] is True
            and rule["treatment"]
            in {
                "retained-income-1",
                "reported-precision-1",
                "statement-lines-1",
                "separate-retirement-1",
                "quarter-columns",
                "employee-plan",
                PROOF,
                "deferred-units",
                "combined-capital",
                "filed-comparative",
            }
            and all(
                isinstance(rule.get(k), str) and rule[k].strip()
                for k in ("reason", "exclusions", "invalidate", "rollback")
            )
            and isinstance(rule["evidence"], list)
            and rule["evidence"]
            and all(isinstance(x, str) and x for x in rule["evidence"]),
            "invalid rule",
        )
        require(
            any(
                r["security"] == rule["security"]
                and day(rule["since"]) <= r["cutoff"] <= day(rule["through"])
                for r in doc["cases"].values()
            ),
            "stale or foreign rule",
        )
        if rule["treatment"] == "statement-lines-1":
            from .statement_election import election

            require(rule.get("face_review") is True, "missing face review")
            election(rule["field"], rule["evidence"], rule["evidence"])
        else:
            require("face_review" not in rule, "unexpected face election")
        for other in accepted:
            require(
                other["security"] != rule["security"]
                or other["through"] < rule["since"]
                or rule["through"] < other["since"],
                "conflicting rules",
            )
        accepted.append(rule)
    for k, note in doc["reviews"].items():
        require(k == digest(note) and note["case"] in doc["cases"], "changed review")


def envelope(target, cik):
    x = json.loads(target.read_bytes())
    require(x["schema"] == "issuer-history-1" and x["current"] in x["versions"], "issuer history")
    for uid, doc in x["versions"].items():
        require(uid == digest(doc), "modified profile")
        validate(doc, cik)
    return x


def read(root, cik):
    x = envelope(path(root, cik), cik)
    return x["versions"][x["current"]]


def update(root, cik, edit, *, create=False):
    target = path(root, cik)
    with exclusive(target):
        if target.exists():
            x = envelope(target, cik)
            doc = deepcopy(x["versions"][x["current"]])
        else:
            require(create, "verified issuer first")
            x = dict(schema="issuer-history-1", current=None, versions={})
            doc = dict(
                schema="issuer-1", issuer=cik, cases={}, decisions=[], classification={}, reviews={}
            )
        edit(doc)
        validate(doc, cik)
        uid = digest(doc)
        if uid != x["current"]:
            x["versions"][uid] = doc
            x["current"] = uid
            publish(target, encode(x).encode())
        return doc


def ensure(root, row):
    require(row.get("verified_issuer"), "unresolved issuer")
    c = case(row)
    return update(
        root, c["cover"]["issuer"], lambda doc: doc["cases"].setdefault(digest(c), c), create=True
    )


def migrate(root, cik, old):
    """Copy compatible ledger judgments only. Conflicts require explicit resolution."""
    require(set(old) <= {"decisions", "classification"}, "separate non-accounting settings")

    def merge(doc):
        if "classification" in old:
            require(
                isinstance(old["classification"], dict)
                and (not doc["classification"] or doc["classification"] == old["classification"]),
                "classification conflict",
            )
            doc["classification"] = old["classification"]
        for d in old.get("decisions", []):
            if d not in doc["decisions"]:
                doc["decisions"].append(d)

    return update(root, cik, merge)


def rollback(root, cik, revision):
    target = path(root, cik)
    with exclusive(target):
        x = envelope(target, cik)
        require(revision in x["versions"], "unknown profile revision")
        x["current"] = revision
        publish(target, encode(x).encode())
        return x["versions"][revision]


def audit(root, rows):
    profiles = {}
    for r in rows:
        if not r.get("verified_issuer"):
            continue
        cik = r["verified_issuer"]["issuer"]
        if cik not in profiles:
            profiles[cik] = read(root, cik)
        require(digest(case(r)) in profiles[cik]["cases"], "missing dated issuer profile")
    return dict(verified=len(profiles), valid=len(profiles))


def applicable(doc, row):
    """Never carry decisions across claims. Evidence is checked again by the ledger."""
    c = case(row)
    require(digest(c) in doc["cases"], "unrecorded claim")
    return [
        r
        for r in doc["decisions"]
        if c["security"] == r["security"] and r["since"] <= c["cutoff"] <= r["through"]
    ]


def record(root, row, financial, statement, issues, *, baseline=None):
    c = case(row)
    periods = statement.get("accounts", {}).get("periods", {})
    note = dict(
        case=digest(c),
        financial=financial,
        status=statement.get("status", "withheld"),
        issues=issues,
        rules=[d["id"] for d in statement.get("decisions", [])],
        mappings=statement.get("mapping_ids", {}),
        presentation=statement.get("accounts", {}).get("presentation"),
        periods={
            slot: dict(start=p["start"], end=p["source"]["end"], span=p["span"])
            for slot, p in periods.items()
        },
        rejected=statement.get("accounts", {}).get("rejected", []),
    )

    def append(doc):
        rules = applicable(doc, row)
        if rules:
            # An unchanged replay must retain the original comparison, even
            # when the approved result now comes directly from the cache.
            for previous in doc["reviews"].values():
                if all(previous.get(k) == v for k, v in note.items()) and [
                    i["rule"] for i in previous.get("interventions", [])
                ] == [d["id"] for d in rules]:
                    return
            before = dict(financial=baseline[0], status=baseline[1]) if baseline else None
            after = dict(financial=financial, status=note["status"])
            note["interventions"] = [
                dict(
                    rule=d["id"],
                    category="shared accounting rule",
                    review=d["review"],
                    treatment=d["treatment"],
                    state="verified" if d["id"] in note["rules"] else "unresolved",
                    before=before,
                    after=after,
                )
                for d in rules
            ]
            note["confirmations"] = statement.get("accounts", {}).get("confirmations", [])
        doc["reviews"].setdefault(digest(note), note)

    return update(root, c["cover"]["issuer"], append)
