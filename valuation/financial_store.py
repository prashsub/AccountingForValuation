"""Opt-in private financial archive. No parser, provider or valuation engine imports."""

import hashlib
import json
import os
import re
from datetime import date, datetime
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.parse import urlsplit

from .history import digest, encode


def require(ok, message):
    if not ok:
        raise ValueError(message)


def day(s):
    require(date.fromisoformat(s).isoformat() == s, "use ISO dates")
    return s


def scope(item, alias, at):
    require(
        item["reviewed"] is True
        and item["source"].strip()
        and day(item["since"]) <= day(at) <= day(item["through"])
        and alias.upper() in {x.upper() for x in item["aliases"]}
        and re.fullmatch("[0-9]{10}", item["issuer"]),
        "verify dated alias",
    )
    parts = [item[k] for k in ("issuer", "venue", "instrument", "claim")]
    require(all(x.strip() and ":" not in x for x in parts), "incomplete identity")
    return dict(
        issuer=item["issuer"],
        security=":".join(parts),
        cutoff=at,
        symbol=alias,
        listing=item,
        revision=digest(item),
    )


GAPS = {
    "alias": ("identity", "Resolve the dated listing and ownership class."),
    "missing_original": ("intake", "Obtain a verified original from the dated manifest."),
    "rights": ("intake", "Obtain current source permission before reading or deriving."),
    "transfer": ("intake", "Review request logs, transport and access restrictions."),
    "integrity": ("intake", "Compare the original digest, identity and completeness."),
    "extraction": ("extraction", "Check document encoding and reader support."),
    "context": ("mapping", "Review competing dimensions, units and fiscal spans."),
    "judgment": ("reconciliation", "Trace the discrepancy and review its scoped treatment."),
    "unsupported": ("valuation", "Retain supported accounts and review model eligibility."),
    "price": ("comparison", "Verify session, claim, close basis and current permissions."),
}


def issue(reason, affected, evidence):
    stage, next_step = GAPS[reason]
    return dict(
        stage=stage,
        status="withheld",
        reason=reason,
        scope=affected,
        evidence=list(evidence),
        next=next_step,
    )


def publish(path, raw):
    """Single writer. Rename only a flushed, complete object."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, delete=False) as f:
        tmp = Path(f.name)
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
    try:
        tmp.replace(path)
    finally:
        tmp.unlink(missing_ok=True)


ALLOWED = {
    "observation": {"source"},
    "decision": {"source", "observation"},
    "mapping": {"observation", "decision"},
    "financial": {"mapping", "decision", "observation", "financial"},
    "estimate": {"financial"},
    "comparison": {"estimate", "source"},
    "report": {"comparison", "financial", "estimate"},
}


def fact(inventory, row, source):
    """Retain original numeric qualifiers and scope, even on rejected observations."""
    require(
        inventory["schema"] == "inventory-1"
        and inventory["accession"] == row["accession"]
        and inventory["rows"][row["ordinal"]] == row
        and row["ordinal"] >= 0
        and row["sha256"] == source["sha256"]
        and row["accession"] == source["identity"]["accession"],
        "source mismatch",
    )
    context = inventory["contexts"].get(row["context"])
    unit = inventory["units"].get(row["unit"])
    require(
        row["reason"]
        or (unit and context and int(context["entity"]) == int(source["identity"]["issuer"])),
        "scope",
    )
    return dict(
        observation=row,
        context=context,
        unit=unit,
        key=digest([source["sha256"], row["ordinal"], row["concept"], context, unit]),
    )


class Archive:
    def __init__(self, root, rights):
        self.root = Path(root)
        self.rights = Path(rights)
        self.activity = []

    def path(self, kind, key):
        require(
            kind in ("record", "raw", "index") and re.fullmatch("[0-9a-f]{64}", key),
            "invalid address",
        )
        return self.root / kind / key

    def grant(self, origin, url, online=False):
        grant = json.loads(self.rights.read_bytes()).get(origin, {})
        require(
            grant.get("local") is True
            and grant.get("derived") is True
            and (not online or grant.get("automation") is True)
            and urlsplit(grant.get("terms", "")).scheme == "https"
            and urlsplit(url).scheme == "https"
            and urlsplit(url).hostname
            and grant.get("url", url) == url,
            "rights",
        )
        return grant

    def _write(self, kind, raw):
        uid = hashlib.sha256(raw).hexdigest()
        path = self.path(kind, uid)
        if path.exists():
            require(path.read_bytes() == raw, "integrity")
        else:
            publish(path, raw)
            self.activity.append(("write", kind, uid))
        return uid

    def _read(self, kind, key):
        data = self.path(kind, key).read_bytes()
        require(hashlib.sha256(data).hexdigest() == key, "integrity")
        self.activity.append(("read", kind, key))
        return data

    def retain(self, origin, url, raw, available, observed, identity, *, prior=None, online=False):
        grant = self.grant(origin, url, online)
        require(raw and datetime.fromisoformat(observed).utcoffset() is not None, "receipt")
        if prior:
            old = self.get(prior, available)
            require(
                old["kind"] == "source"
                and old["data"]["url"] == url
                and old["data"]["origin"] == origin
                and datetime.fromisoformat(old["data"]["observed"])
                < datetime.fromisoformat(observed),
                "wrong predecessor",
            )
        body = dict(
            origin=origin,
            url=url,
            available=day(available),
            observed=observed,
            identity=identity,
            prior=prior,
            rights=grant,
            sha256=self._write("raw", raw),
        )
        return self._write(
            "record",
            encode(
                dict(
                    schema="financial-1",
                    kind="source",
                    version="receipt-1",
                    available=available,
                    parents=[],
                    data=body,
                )
            ).encode(),
        )

    def get(self, key, cutoff):
        visited = {}

        def walk(uid):
            if uid in visited:
                return visited[uid]
            r = json.loads(self._read("record", uid))
            require(
                r["schema"] == "financial-1" and day(r["available"]) <= day(cutoff),
                "version or cutoff",
            )
            if r["kind"] == "source":
                d = r["data"]
                require(self.grant(d["origin"], d["url"]) == d["rights"], "rights")
                self._read("raw", d["sha256"])
            else:
                require(r["parents"], "lineage")
                for parent in r["parents"]:
                    require(walk(parent)["available"] <= r["available"], "future source")
            visited[uid] = r
            return r

        return walk(key)

    def raw(self, key, cutoff):
        r = self.get(key, cutoff)
        require(r["kind"] == "source", "original required")
        return self._read("raw", r["data"]["sha256"])

    def put(self, kind, at, parents, data, version):
        require(
            kind
            in {
                "observation",
                "mapping",
                "financial",
                "decision",
                "estimate",
                "comparison",
                "report",
            }
            and parents
            and version
            and isinstance(data, dict),
            "versioned inputs required",
        )
        links = sorted(set(parents))
        kinds = [self.get(uid, at)["kind"] for uid in links]
        if kind == "estimate" and "decision" in kinds:
            require(sorted(kinds) == ["decision", "financial"], "incompatible stage")
            judgment = links[kinds.index("decision")]
            value = data.get("value", {})
            require(
                value.get("judgment") == judgment
                and self.get(judgment, at)["data"].get("value")
                == value.get("assumptions", {}).get("decision")
                and value.get("assumptions", {})
                .get("decision", {})
                .get("scope", {})
                .get("basis", {})
                .get("financial")
                == links[kinds.index("financial")],
                "unbound decision",
            )
        else:
            require(all(k in ALLOWED[kind] for k in kinds), "incompatible stage")
        r = dict(
            schema="financial-1",
            kind=kind,
            version=version,
            available=day(at),
            parents=links,
            data=data,
        )
        return self._write("record", encode(r).encode())

    def derive(self, kind, at, parents, version, params, build, *, bind_output=False):
        """Materialize once per inputs and policy. Recheck ancestors on every hit."""
        deps = sorted(set(parents))
        # Legacy component records include the output digest in their identity.
        # Index by inputs so a repeat can verify that identity without rebuilding.
        inputs_key = [kind, at, list(parents), version]
        signature = digest(
            ["output-bound", *inputs_key, params] if bind_output else [*inputs_key, params]
        )

        def record_signature(value):
            return digest([*inputs_key, [*params, digest(value)]]) if bind_output else signature

        pointer = self.path("index", signature)
        if pointer.is_file():
            uid = pointer.read_text(encoding="ascii")
            result = self.get(uid, at)
            require(
                (result["kind"], result["available"], result["parents"], result["version"])
                == (kind, at, deps, version)
                and result["data"]["signature"] == record_signature(result["data"]["value"]),
                "index mismatch",
            )
            self.activity.append(("hit", kind, uid))
            return uid, result["data"]["value"]
        inputs = [self.get(uid, at) for uid in parents]
        self.activity.append(("run", kind, signature))
        value = build(inputs)
        uid = self.put(
            kind, at, deps, dict(value=value, signature=record_signature(value)), version
        )
        publish(pointer, uid.encode("ascii"))
        return uid, value
