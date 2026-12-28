"""Private, inert knowledge records over the existing financial source ledger."""

import json
import re

from .financial_store import day, publish, require
from .history import digest, encode
from .issuer_profiles import envelope, exclusive, path

KINDS = {
    "decision",
    "investigation",
    "counterexample",
    "pattern",
    "proposal",
    "review",
    "application",
}
FIELDS = set(
    "kind identity issuer known since through evidence rationale exclusions invalidate rollback alternatives impact review detail".split()
)


class Knowledge:
    """One atomic history per logical record. References are content addresses."""

    def __init__(self, db):
        self.db = db
        self.root = db.root / "knowledge-v1"

    def _path(self, uid):
        require(re.fullmatch("[0-9a-f]{64}", uid), "address")
        return self.root / "objects" / uid

    def _read(self, uid):
        record = json.loads(self._path(uid).read_bytes())
        require(digest(record) == uid and record["schema"] == "knowledge-1", "changed knowledge")
        return record

    def get(self, uid, at):
        record = self._read(uid)
        note = record["note"]
        require(day(note["known"]) <= day(at), "future knowledge")
        for key in note["evidence"]:
            require(
                self.db.get(key, note["known"])["kind"]
                in ("source", "observation", "mapping", "financial"),
                "accounting evidence only",
            )
        return record

    def heads(self):
        for target in sorted((self.root / "heads").glob("*.json")):
            index = json.loads(target.read_bytes())
            uid = index["current"]
            require(uid in index["versions"] and self._read(uid)["id"] == target.stem, "wrong head")
            yield uid

    def save(self, note, *, previous=None):
        require(
            set(note) == FIELDS
            and note["kind"] in KINDS
            and isinstance(note["detail"], dict)
            and all(
                isinstance(note[k], str) and note[k].strip()
                for k in FIELDS - {"detail", "alternatives", "evidence"}
            )
            and all(
                isinstance(note[k], list)
                and note[k]
                and all(isinstance(x, str) and x.strip() for x in note[k])
                for k in ("alternatives", "evidence")
            )
            and day(note["since"]) <= day(note["through"]),
            "incomplete knowledge",
        )
        note = json.loads(encode(note))
        for key in note["evidence"]:
            require(
                self.db.get(key, day(note["known"]))["kind"]
                in ("source", "observation", "mapping", "financial"),
                "accounting evidence only",
            )
        name = digest([note[k] for k in ("kind", "issuer", "identity")])
        target = self.root / "heads" / (name + ".json")
        with exclusive(target):
            index = (
                json.loads(target.read_bytes())
                if target.exists()
                else dict(current=None, versions=[])
            )
            current = index["current"]
            version = 1
            if current:
                old = self._read(current)
                require(old["id"] == name and current in index["versions"], "wrong record")
                if old["note"] == note:
                    return current
                for retained in index["versions"]:
                    candidate = self._read(retained)
                    if candidate["previous"] == current and candidate["note"] == note:
                        require(previous == current and candidate["id"] == name, "stale edit")
                        index["current"] = retained
                        publish(target, encode(index).encode())
                        return retained
                require(old["note"]["known"] <= note["known"], "backdated revision")
                version = len(index["versions"]) + 1
            require(current == previous, "stale knowledge head")
            obj = dict(schema="knowledge-1", id=name, version=version, previous=previous, note=note)
            uid = digest(obj)
            publish(self._path(uid), encode(obj).encode())
            index["versions"].append(uid)
            index["current"] = uid
            publish(target, encode(index).encode())
            return uid

    def restore(self, uid, at):
        obj = self.get(uid, at)
        target = self.root / "heads" / (obj["id"] + ".json")
        with exclusive(target):
            index = json.loads(target.read_bytes())
            require(uid in index["versions"], "unknown revision")
            index["current"] = uid
            publish(target, encode(index).encode())

    def import_profile(self, issuer, known):
        """Use first documented import date if original adjudication time is unknown."""
        history = envelope(path(self.db.root, issuer), issuer)
        doc = history["versions"][history["current"]]
        result = {}
        for kind, rows in (
            ("decision", doc["decisions"]),
            ("investigation", doc["reviews"].values()),
        ):
            for row in rows:
                decision = kind == "decision"
                case = None if decision else doc["cases"][row["case"]]
                sources = (
                    row["evidence"] if decision else [row["financial"] or case["cover"]["source"]]
                )
                ident = row["id"] if decision else digest(row)
                label = "counterexample" if row.get("rejected") else kind
                value = dict(
                    kind=label,
                    identity=ident,
                    issuer=issuer,
                    known=known,
                    since=row["since"] if decision else case["cutoff"],
                    through=row["through"] if decision else case["cutoff"],
                    evidence=sources,
                    rationale=row.get("reason", "Retained issuer review, see original issues"),
                    exclusions=row.get("exclusions", "Only this claim and evidence"),
                    invalidate=row.get("invalidate", "Claim, permission, basis or filing change"),
                    rollback=row.get("rollback", "Select previous private profile revision"),
                    alternatives=["withhold pending revalidation"],
                    impact=row.get("status", "see linked interventions"),
                    review=row.get("review", "historical record only"),
                    detail=dict(original=row, case=case, profile=history["current"]),
                )
                # The original import date and version remain pinned across later profile edits.
                head = self.root / "heads" / (digest([label, issuer, ident]) + ".json")
                if head.exists():
                    uid = json.loads(head.read_bytes())["current"]
                    prior = self.get(uid, known)["note"]
                    require(
                        prior["detail"]["original"] == row
                        and prior["evidence"] == sources
                        and prior["detail"]["profile"] in history["versions"],
                        "changed import",
                    )
                    result[ident] = uid
                else:
                    result[ident] = self.save(value)
        return result
