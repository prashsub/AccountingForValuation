"""Explicit SEC intake. Transport and recording replay share the same source checks."""

import hashlib
import json
import re
from datetime import UTC, datetime

from .bundles import check, index_members
from .edgar import filings
from .financial_store import day, issue, publish, scope
from .history import digest, encode
from .ledger_admission import check_member, validate_component, validate_primary
from .ledger_transport import Budget, allowed

ORIGIN = "SEC-EDGAR"
DATA = "https://data.sec.gov/"
SAFE = r"[A-Za-z0-9][A-Za-z0-9_.-]*"


def documents(reports, extras, requested):
    """Enumerate original roles including unrequested leads. No implied completeness."""
    rows = []
    known = {r["acc"] for r in reports}
    check(set(requested) <= known and set(extras) <= known, "unconfirmed filing")
    for r in reports:
        acc = r["acc"]
        base = r["url"].rsplit("/", 1)[0] + "/"
        names = [r["primary"], *extras.get(acc, [])]
        check(
            len(names) == len(set(names)) and all(re.fullmatch(SAFE, x) for x in names),
            "invalid member",
        )
        rows.append(
            dict(
                report=r,
                requested=acc in requested,
                required={"index": r["url"], **{n: base + n for n in names}},
                sources={},
            )
        )
    return rows


def history(cik, parts, since, at):
    check(day(since) <= day(at), "history window")
    all_rows = {}
    for cols in parts:
        check(
            len(cols["accessionNumber"]) == len(set(cols["accessionNumber"])), "duplicate accession"
        )
        if not set(cols["form"]) & {"10-K", "10-K/A", "10-Q", "10-Q/A", "8-K", "8-K/A"}:
            continue
        rows = filings({"cik": cik, "filings": {"recent": cols}}, cik)
        for acc, r in rows.items():
            if not since <= r["filed"] or r["available"] > at:
                continue
            check(r["accepted"], "unconfirmed acceptance")
            r["primary"] = cols["primaryDocument"][cols["accessionNumber"].index(acc)]
            check(acc not in all_rows or all_rows[acc] == r, "conflicting accession")
            all_rows[acc] = r
    ordered = sorted(all_rows.values(), key=lambda r: (r["available"], r["accepted"], r["acc"]))
    for i, r in enumerate(ordered):
        if r["form"].endswith("/A"):
            r["original_candidates"] = [
                p["acc"]
                for p in ordered[:i]
                if p["form"] == r["form"][:-2] and p["end"] == r["end"]
            ]
    return ordered


def required_pages(files, since, at):
    """Account for each older submissions file overlapping the requested filing window."""
    check(day(since) <= day(at), "history window")
    selected = []
    seen = set()
    for item in files:
        name = item["name"]
        check(
            name not in seen
            and day(item["filingFrom"]) <= day(item["filingTo"])
            and type(item["filingCount"]) is int
            and item["filingCount"] > 0,
            "invalid archive inventory",
        )
        seen.add(name)
        if item["filingFrom"] <= at and item["filingTo"] >= since:
            selected.append(item)
    return selected


def admission_reason(error):
    # Only fixed validator diagnostics may enter a persistent report.
    reason = str(error)
    return (
        reason
        if reason
        in {
            "index",
            "unlisted component",
            "ambiguous index member",
            "missing member size",
            "wrong document type",
            "unverified component role",
            "wrong component length",
            "member length mismatch",
            "incomplete or unsupported primary",
            "invalid primary XML",
            "primary must be inline HTML",
            "duplicate context",
            "unsupported cover namespace",
            "missing cover context",
            "wrong cover issuer",
            "wrong primary",
            "missing cover",
            "invalid XML",
            "missing primary schema reference",
            "wrong instance cover",
        }
        else "document validation failed"
    )


class Intake:
    def __init__(self, archive, transport=None):
        self.db = archive
        self.transport = transport
        self.events = []

    def source(self, url, identity, at, validate, *, revision="original", origin=ORIGIN):
        allowed(url)
        online = isinstance(self.transport, Budget) and self.transport.live
        self.db.grant(origin, url)
        pointer = self.db.path("index", digest(["capture", url, revision]))
        pending = self.db.root / "pending" / pointer.name
        if not pointer.exists() and pending.is_file():
            receipt = json.loads(pending.read_bytes())
            check(
                receipt["identity"] == identity
                and receipt["origin"] == origin
                and receipt["grant"] == self.db.grant(origin, url),
                "rights",
            )
            if self.db.path("raw", receipt["key"]).exists():
                raw = self.db._read("raw", receipt["key"])
                validate(raw)
                uid = self.db.retain(
                    origin, url, raw, identity["available"], receipt["observed"], identity
                )
                publish(pointer, uid.encode("ascii"))
        rejected = self.db.root / "rejected" / pointer.name
        if not pointer.exists() and rejected.exists():
            # Preserve rejected bytes apart from the source index. Only the current
            # validator may promote the exact response under the original grant.
            key = rejected.read_text(encoding="ascii")
            receipt = json.loads(self.db._read("raw", key))
            check(
                receipt["url"] == url
                and receipt["revision"] == revision
                and receipt["identity"] == identity
                and receipt["origin"] == origin
                and day(identity["available"]) <= day(at),
                "integrity",
            )
            check(receipt["grant"] == self.db.grant(origin, url), "rights")
            body = self.db._read("raw", receipt["sha256"])
            validate(body)
            uid = self.db.retain(
                origin, url, body, identity["available"], receipt["observed"], identity
            )
            publish(pointer, uid.encode("ascii"))
            self.events.append(dict(state="revalidated", key=uid))
            return uid, body
        if pointer.exists():
            uid = pointer.read_text(encoding="ascii")
            r = self.db.get(uid, at)
            check(
                r["kind"] == "source"
                and r["data"]["url"] == url
                and r["data"]["identity"] == identity
                and r["data"]["origin"] == origin,
                "integrity",
            )
            raw = self.db.raw(uid, at)
            self.events.append(dict(state="reused", key=uid))
        else:
            check(self.transport is not None, "missing_original")
            self.db.grant(origin, url, online)
            raw = self.transport(url)
            observed = datetime.now(UTC).isoformat()
            check(raw and len(raw) <= 64000000, "integrity")
            try:
                validate(raw)
            except (ValueError, TypeError, KeyError, IndexError) as exc:
                if origin == ORIGIN and identity.get("role") in ("index", "primary", "component"):
                    receipt = dict(
                        url=url,
                        revision=revision,
                        identity=identity,
                        origin=origin,
                        observed=observed,
                        grant=self.db.grant(origin, url, online),
                        sha256=self.db._write("raw", raw),
                        reason=admission_reason(exc),
                    )
                    key = self.db._write("raw", encode(receipt).encode())
                    publish(rejected, key.encode("ascii"))
                raise
            publish(
                pending,
                encode(
                    dict(
                        key=hashlib.sha256(raw).hexdigest(),
                        identity=identity,
                        observed=observed,
                        grant=self.db.grant(origin, url, online),
                        origin=origin,
                    )
                ).encode(),
            )
            uid = self.db.retain(
                origin, url, raw, identity["available"], observed, identity, online=online
            )
            publish(pointer, uid.encode("ascii"))
            pending.unlink(missing_ok=True)
            self.events.append(dict(state="downloaded" if online else "imported", key=uid))
            return uid, raw
        validate(raw)
        return uid, raw

    def discover(self, item, symbol, at, since, vintage):
        identity = scope(item, symbol, at)
        return dict(self.catalog(identity["issuer"], at, since, vintage), identity=identity)

    def catalog(self, cik, at, since, vintage):
        """Discover an issuer's filings without asserting any listing or ownership claim."""
        check(day(since) <= day(at) <= day(vintage) and re.fullmatch("[0-9]{10}", cik), "request")
        pages = []

        def page(name, primary):
            check(
                re.fullmatch("CIK" + cik + r"(?:-submissions-[0-9]{3})?\.json", name),
                "wrong issuer page",
            )

            def verify(raw):
                value = json.loads(raw)
                if primary:
                    check(int(value["cik"]) == int(cik), "issuer")
                    value = value["filings"]["recent"]
                check(len(value["form"]) == len(value["accessionNumber"]), "page columns")

            # This receipt dates the retrieval, not the public availability of its rows.
            key, raw = self.source(
                DATA + "submissions/" + name,
                dict(role="discovery", issuer=cik, available=day(vintage)),
                vintage,
                verify,
                revision=vintage,
            )
            pages.append(key)
            return json.loads(raw)

        sub = page(f"CIK{cik}.json", True)["filings"]
        parts = [sub["recent"]]
        for old in required_pages(sub.get("files", []), since, at):
            part = page(old["name"], False)
            check(len(part["form"]) == old["filingCount"], "incomplete archive")
            parts.append(part)
        return dict(
            schema="discovery-1",
            since=since,
            pages=pages,
            vintage=vintage,
            reports=history(cik, parts, since, at),
        )

    def collect(self, discovery, requested, extras=None, components=False):
        check(type(components) is bool, "invalid component option")
        scope_id = discovery["identity"]
        at = scope_id["cutoff"]
        cik = scope_id["issuer"]
        parts = []
        expected = [dict(name=f"CIK{cik}.json")]
        for i, key in enumerate(discovery["pages"]):
            page = self.db.get(key, discovery["vintage"])["data"]
            check(
                i < len(expected)
                and page["url"] == DATA + "submissions/" + expected[i]["name"]
                and page["origin"] == ORIGIN
                and page["identity"]
                == dict(issuer=cik, role="discovery", available=discovery["vintage"]),
                "wrong page",
            )
            raw = json.loads(self.db.raw(key, discovery["vintage"]))
            if i:
                check(len(raw["form"]) == expected[i]["filingCount"], "incomplete archive")
            else:
                check(int(raw["cik"]) == int(cik), "wrong discovery issuer")
                expected.extend(
                    required_pages(raw["filings"].get("files", []), discovery["since"], at)
                )
            parts.append(raw["filings"]["recent"] if not i else raw)
        check(len(expected) == len(parts), "missing discovery page")
        check(
            parts and history(cik, parts, discovery["since"], at) == discovery["reports"],
            "modified discovery",
        )
        check(scope(scope_id["listing"], scope_id["symbol"], at) == scope_id, "changed identity")
        return self._members(discovery, requested, extras, components)

    def _members(self, discovery, requested, extras=None, components=False):
        scope_id = discovery["identity"]
        at, cik = scope_id["cutoff"], scope_id["issuer"]
        plan = documents(discovery["reports"], extras or {}, requested)
        for row in plan:
            r = row["report"]
            acc = r["acc"]
            common = dict(
                issuer=cik,
                accession=acc,
                form=r["form"],
                accepted=r["accepted"],
                filed=r["filed"],
                end=r["end"],
                available=r["available"],
            )

            def verify(raw, r=r, acc=acc):
                check(
                    acc.encode() in raw
                    and r["primary"].encode() in raw
                    and (
                        b"</html>" in raw.lower()
                        or raw.rstrip().endswith(b"<!-- END FILER DIV -->\n</div>")
                    ),
                    "index",
                )
                index_members(raw, cik, r)

            previous = self.transport
            if not row["requested"]:
                self.transport = None
            try:
                key, raw = self.source(r["url"], dict(common, role="index"), at, verify)
                row["sources"]["index"] = key
                root = r["url"].rsplit("/", 1)[0] + "/"
                cover = None
                if (
                    components
                    and row["requested"]
                    and r["form"].removesuffix("/A") in ("10-K", "10-Q")
                ):
                    row["required"].update({x: root + x for x in index_members(raw, cik, r)})
                for name, url in row["required"].items():
                    if name == "index":
                        continue
                    check(("/" + name + '"').encode() in raw, "unlisted component")
                    role = "primary" if name == r["primary"] else "component"

                    def verify_doc(body, role=role, r=r, url=url, name=name):
                        nonlocal cover
                        check_member(raw, url, body, r["form"] if role == "primary" else None)
                        if role == "primary":
                            cover = validate_primary(body, r, cik)
                        else:
                            validate_component(body, name, r, cik, cover)

                    key, _ = self.source(url, dict(common, role=role, name=name), at, verify_doc)
                    row["sources"][name] = key
                row["state"] = "verified"
            except (ValueError, KeyError, TypeError, OSError, IndexError) as exc:
                cause = str(exc)
                reason = (
                    cause if cause in ("rights", "transfer", "missing_original") else "integrity"
                )
                if cause.startswith("access"):
                    reason = "transfer"
                row["state"] = {"rights": "restricted", "integrity": "conflict"}.get(
                    reason, "missing"
                )
                row["gap"] = issue(reason, acc, row["sources"].values())
                if reason == "integrity":
                    row["gap"]["admission"] = admission_reason(exc)
            finally:
                self.transport = previous
        return dict(
            schema="manifest-1",
            discovery=digest(discovery),
            identity=scope_id,
            documents=plan,
            **({"components": True} if components else {}),
        )
