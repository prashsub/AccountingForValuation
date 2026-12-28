"""Offline accession and event inventory. A request is never evidence of admission."""

import json
import re
from collections import defaultdict
from fractions import Fraction
from urllib.parse import urljoin

from .edgar import available, link
from .filing_selection import select
from .financial_store import day, publish, require
from .history import digest, encode
from .ledger_intake import Intake, documents
from .ledger_transport import allowed, audit_requests


def rank(needs):
    """Greedy marginal dates per unique request. Include shared bundles as candidates."""
    remaining = {i: set(urls) for i, urls in enumerate(needs) if urls}
    queue = []
    while remaining:
        bundles = list(remaining.values())
        shared = defaultdict(set)
        for urls in bundles:
            for url in urls:
                shared[url].update(urls)
        offers = []
        for bundle in bundles + list(shared.values()):
            positions = [i for i, v in remaining.items() if v <= bundle]
            offers.append(
                (
                    -Fraction(len(positions), len(bundle)),
                    positions[0],
                    len(bundle),
                    positions,
                    sorted(bundle),
                )
            )
        score, _, cost, positions, urls = min(offers)
        queue.append(
            dict(positions=positions, urls=urls, cost=cost, dates_per_request=float(-score))
        )
        remaining = {i: v - set(urls) for i, v in remaining.items() if i not in positions}
    return queue


def _gap(slot, state="unknown", reason="no dated candidate"):
    return dict(
        slot=slot,
        state=state,
        reason=reason,
        accession=None,
        form=None,
        role="discovery",
        accepted=None,
        filed=None,
        available=None,
        url=None,
        source=None,
        dependency=None,
        extraction=None,
        required=True,
    )


def _leads(db, row):
    """Governance and ownership leads only. Never used for financial period selection."""
    catalog = row["catalog"]
    issuer = row["candidate"]
    cutoff = row["cutoff"]
    for j, key in enumerate(catalog["pages"]):
        page = json.loads(db.raw(key, catalog["vintage"]))
        cols = page if j else page["filings"]["recent"]
        for i, form in enumerate(cols["form"]):
            if form not in (
                "DEF 14A",
                "DEF 14A/A",
                "DEFA14A",
                "SC 13D",
                "SC 13D/A",
                "SCHEDULE 13D",
                "SCHEDULE 13D/A",
            ):
                continue
            filed = cols["filingDate"][i]
            accepted = cols["acceptanceDateTime"][i]
            if (
                not accepted
                or not catalog["since"] <= filed <= cutoff
                or available(filed, accepted) > cutoff
            ):
                continue
            acc = cols["accessionNumber"][i]
            yield dict(
                slot="governance, awards and ownership review",
                accession=acc,
                form=form,
                role="index",
                accepted=accepted,
                filed=filed,
                available=available(filed, accepted),
                url=link(issuer, acc),
                source=None,
                dependency=key,
                extraction=None,
                required=False,
                state="not requested",
                reason="review lead only",
            )


def _exhibits(db, item, at):
    """Enumerate indexed attachments without treating a linked release as retrieved."""
    uid = item["source"]
    index = db.raw(uid, at)
    for tr in re.findall(rb"<tr\b[^>]*>(.*?)</tr>", index, re.S):
        cols = re.findall(rb"<td\b[^>]*>(.*?)</td>", tr, re.S)
        if len(cols) < 5 or not re.fullmatch(
            rb"EX-(?:99|10|4|3)(?:\.[0-9A-Za-z_-]+)?", cols[-2].strip()
        ):
            continue
        match = re.search(rb'href="(?:/ix\?doc=)?([^"]+)"', tr)
        if not match:
            continue
        url = urljoin(item["url"], match[1].decode("ascii"))
        if not url.startswith(item["url"].rsplit("/", 1)[0] + "/"):
            continue
        yield dict(
            item,
            role=cols[-2].strip().decode("ascii"),
            url=url,
            dependency=uid,
            required=False,
            source=None,
            state="not requested",
            reason="check distribution, awards, class, finance and event terms",
        )


def _inventory(db, row, statement, denied):
    at = day(row["cutoff"])
    if not row.get("catalog"):
        return [_gap("listing and discovery")]
    catalog = row["catalog"]
    reports = catalog["reports"]
    require(all(day(r["available"]) <= at for r in reports), "after cutoff")
    selection = select(reports, at)
    require(selection == row["selection"], "changed filing selection")
    issuer = row["candidate"]
    slots = selection["required"]
    result = [_gap(k) for k in selection["missing"]]
    if "current" not in selection["roles"] and "current" not in selection["missing"]:
        result.append(_gap("current and prior", reason="no selected interim, due status unproven"))
    existing = {d["report"]["acc"]: d for d in row.get("manifest", {}).get("documents", [])}
    if row.get("cover"):
        existing.setdefault(row["cover"]["report"]["acc"], row["cover"])
    for doc in documents(reports, {}, slots):
        r = doc["report"]
        acc = r["acc"]
        d = existing.get(acc, doc)
        slot = slots.get(acc, "outside selected slots")
        for name, url in doc["required"].items():
            allowed(url)
            role = "index" if name == "index" else "primary"
            key = d["sources"].get(name)
            facts = None
            required = doc["requested"]
            state = "missing" if required else "not requested"
            reason = "receipt required" if required else selection["rejected"].get(acc, slot)
            if key:
                rec = db.get(key, at)
                data = rec["data"]
                identity = data["identity"]
                require(
                    rec["kind"] == "source"
                    and data["url"] == url
                    and data["origin"] == "SEC-EDGAR"
                    and identity["issuer"] == issuer
                    and identity["accession"] == acc
                    and identity["role"] == role
                    and identity["form"] == r["form"]
                    and data["available"] == r["available"],
                    "different original",
                )
                state, reason = "verified", "admitted original"
                if role == "primary" and slot in statement.get("observations", {}):
                    facts = statement["observations"][slot]
                    obs = db.get(facts, at)
                    require(
                        obs["kind"] == "observation"
                        and key in obs["parents"]
                        and obs["data"]["value"]["accession"] == acc,
                        "different observations",
                    )
            elif digest(url) in denied or d.get("state") == "restricted":
                state, reason = "denied", "access or usage stopped"
            elif d.get("state") == "conflict" and (role == "index" or "index" in d["sources"]):
                state, reason = "rejected", d["gap"].get("admission", "conflicting document")
            elif role == "primary" and not d["sources"].get("index") and required:
                reason = "requires verified index"
            pending = db.root / "pending" / digest(["capture", url, "original"])
            pending_key = None
            if required and state == "missing" and pending.is_file():
                captured = json.loads(pending.read_bytes())
                ident = captured["identity"]
                require(
                    ident["issuer"] == issuer
                    and ident["accession"] == acc
                    and ident["role"] == role
                    and ident["available"] == r["available"]
                    and captured["origin"] == "SEC-EDGAR"
                    and captured["grant"] == db.grant("SEC-EDGAR", url),
                    "different pending source",
                )
                if db.path("raw", captured["key"]).is_file():
                    db._read("raw", captured["key"])
                    pending_key = captured["key"]
                    state, reason = "downloaded", "pending admission"
            entry = dict(
                pending=pending_key,
                slot=slot,
                accession=acc,
                form=r["form"],
                role=role,
                accepted=r["accepted"],
                filed=r["filed"],
                available=r["available"],
                period=r["end"],
                items=r["items"],
                url=url,
                source=key,
                dependency=r["url"] if role == "primary" else catalog["pages"],
                extraction=facts,
                required=required,
                state=state,
                reason=reason,
            )
            result.append(entry)
            if required and role == "index" and key:
                result.extend(_exhibits(db, entry, at))
    result.extend(_leads(db, row))
    return result


def interim_status(db, row, review):
    """A reviewed due date informs the inventory only, never the annual valuation policy."""
    at = day(row["cutoff"])
    require(
        review["cutoff"] == at
        and review["issuer"] == row["candidate"]
        and review["cover"] == row["selection"]["cover"]
        and review["approved"] is True
        and review["locator"].strip()
        and review["reason"].strip()
        and at < day(review["due"]),
        "unsupported interim due date",
    )
    record = db.get(review["source"], at)
    require(
        record["kind"] == "source" and record["data"]["identity"]["issuer"] == row["candidate"],
        "different due evidence",
    )
    return dict(
        _gap("current and prior", "not yet due", review["reason"]),
        source=review["source"],
        review=review,
    )


def build(db, plan, report=None, *, journal=(), due_reviews=None, exhibits=None):
    require(plan["schema"] == "intake-1", "intake required")
    denied = {a["request"] for a, b in audit_requests(journal) if b and b["state"] == "denied"}
    supplied = report["rows"] if report is not None else [None] * len(plan["rows"])
    rows = []
    needs = []
    for r, out in zip(plan["rows"], supplied, strict=True):
        if out is not None:
            require(
                out["symbol"] == r["input"] and out["cutoff"] == r["cutoff"], "wrong assessment"
            )
        docs = _inventory(db, r, out.get("statements", {}) if out else {}, denied)
        for i, entry in enumerate(docs):
            review = (due_reviews or {}).get((r["input"], r["cutoff"]))
            if review and entry["slot"] == "current and prior":
                docs[i] = interim_status(db, r, review)
            if entry["role"].startswith("EX-") and entry["url"] in (exhibits or {}):
                from .ledger_admission import check_member

                key = exhibits[entry["url"]]
                receipt = db.get(key, r["cutoff"])["data"]
                parent = db.get(entry["dependency"], r["cutoff"])["data"]
                require(
                    receipt["url"] == entry["url"]
                    and receipt["identity"] == dict(parent["identity"], role=entry["role"])
                    and receipt["origin"] == parent["origin"]
                    and receipt["available"] == entry["available"],
                    "different exhibit",
                )
                check_member(
                    db.raw(entry["dependency"], r["cutoff"]),
                    entry["url"],
                    db.raw(key, r["cutoff"]),
                    entry["role"],
                )
                entry.update(
                    state="verified", source=key, reason="indexed receipt, economic review separate"
                )
        identity = r.get("lead", {}).get("identity", {})
        primary = r.get("cover", {}).get("report", {}).get("acc")
        purpose = "dated package" if identity else "unverified listing"
        required = [d for d in docs if d["required"]]
        if not identity:
            required = [d for d in required if primary and d["accession"] == primary]
        if any(d["state"] in {"denied", "rejected"} for d in required):
            required = []
        needs.append([d["url"] for d in required if d["state"] == "missing"])
        rows.append(
            dict(
                symbol=r["input"],
                issuer=r.get("candidate"),
                security=identity.get("security"),
                cutoff=r["cutoff"],
                purpose=purpose,
                documents=docs,
            )
        )
    return dict(schema="evidence-manifest-1", plan=digest(plan), rows=rows, queue=rank(needs))


def persist(db, manifest):
    uid = digest(manifest)
    path = db.root / "manifests" / (uid + ".json")
    if path.exists():
        require(digest(json.loads(path.read_bytes())) == uid, "changed manifest")
    else:
        publish(path, encode(manifest).encode())
    return uid


def acquire(db, plan, manifest, transport):
    """Reconfirm selected reports offline. Acquire one accession at a time in priority order."""
    from .ledger_transport import RenewedBudget

    require(
        isinstance(transport, RenewedBudget) and manifest["plan"] == digest(plan),
        "renewal and pinned plan required",
    )
    intake = Intake(db, transport)
    seen = set()
    for group in manifest["queue"]:
        for position in group["positions"]:
            r = plan["rows"][position]
            at = r["cutoff"]
            cat = r["catalog"]
            verified = Intake(db).catalog(r["candidate"], at, cat["since"], cat["vintage"])
            require(
                verified == cat and select(cat["reports"], at) == r["selection"],
                "changed discovery",
            )
            for report in cat["reports"]:
                acc = report["acc"]
                if acc not in r["selection"]["required"] or acc in seen:
                    continue
                if "lead" not in r and acc != r["selection"]["cover"]:
                    continue
                (doc,) = documents([report], {}, [acc])
                if not set(doc["required"].values()).intersection(group["urls"]):
                    continue
                seen.add(acc)
                discovery = dict(identity=dict(issuer=r["candidate"], cutoff=at), reports=[report])
                result = intake._members(discovery, [acc])["documents"][0]
                yield result
                if transport.stopped or transport.calls >= transport.limit - transport.reserve:
                    return
