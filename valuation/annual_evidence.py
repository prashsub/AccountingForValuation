"""Fiscal observations before ownership review. Nothing here authorizes a forecast."""

import hashlib
from dataclasses import asdict, dataclass
from decimal import Decimal as D

from . import common_book
from .annual_anchor import inspect as anchor
from .annual_feed import release
from .annual_notes import primary_xml, text
from .bundles import check
from .filing_history import Submissions, incorporated_rows
from .history import digest
from .inline_inventory import member


@dataclass(frozen=True)
class AnnualEvidence:
    issuer: str
    accession: str
    source: str
    opening: str
    closing: str
    available: str
    cutoff: str
    route: str
    gross: str
    parent_income: str
    basic_common: str
    participation: str | None
    parent_roll: str | None
    role: str

    def __post_init__(self):
        check(self.opening < self.closing <= self.available <= self.cutoff, "Annual dates.")
        check(
            all(D(x).is_finite() for x in (self.gross, self.parent_income, self.basic_common)),
            "Amounts.",
        )
        if self.participation is not None:
            check(
                D(self.parent_income) - D(self.participation) == D(self.basic_common),
                "Participating income.",
            )
        else:
            check(
                D(self.parent_income) == D(self.basic_common),
                "Other common allocations require review.",
            )


def cover(tree, doc):
    contexts = {}
    for n in tree.iter():
        name = n.get("name", "").split(":")[-1]
        if name in ("Security12bTitle", "TradingSymbol", "SecurityExchangeName") and n.get(
            "contextRef"
        ):
            group = contexts.setdefault(n.get("contextRef"), {})
            check(name not in group, "Ambiguous registered class.")
            group[name] = text(n)
    (group,) = [v for v in contexts.values() if "common stock" in v.get("Security12bTitle", "")]
    venue = group["SecurityExchangeName"]
    if venue == "new york stock exchange":
        venue = "nyse"
    check(group["TradingSymbol"] == doc["symbol"].lower() and venue, "Registered class.")
    return dict(title=group["Security12bTitle"], symbol=group["TradingSymbol"], venue=venue)


def leads(incorporated, submissions, issuer, cutoff):
    """Resolve only observed accession identities. A filing date is not an effective date."""
    found = {}
    for role, urls in incorporated.items():
        for url in urls:
            common_book.link_for(url, issuer, url)
            raw = url.split("/")[-2]
            accession = f"{raw[:10]}-{raw[10:12]}-{raw[12:]}"
            item = dict(
                accession=accession,
                url=url,
                role=role,
                filed=None,
                submissions=None,
            )
            previous = found.setdefault((role, accession), item)
            check(item == previous, "Conflicting instruments in the same accession.")
    if submissions and found:
        try:
            rows = incorporated_rows(submissions, issuer, cutoff, (acc for _, acc in found))
        except common_book.ERRORS:
            rows = {}
        for (_, acc), item in found.items():
            if acc in rows:
                item.update(filed=rows[acc]["filingDate"], submissions=submissions.sha)
    return list(found.values())


def portable_submissions(folder, entry, issuer, exports):
    """Attach a history catalog only to the exact annual submissions capture."""
    raw = member(folder, entry["submissions"])
    export = (exports or {}).get(issuer)
    if export and export[1].catalog is not None:
        _, bound, ids = export
        check(bound.sha == ids[1] == entry["submissions"]["sha256"], "Stale filing history.")
        return Submissions(raw, bound.catalog)
    return Submissions(raw)


def portable_snapshot(doc, raw, report, annual, folder, entry, exports=None):
    review = doc["normalization"]["review"] or {}
    key = dict(
        issuer=annual.issuer,
        security=doc["security_id"],
        accession=annual.accession,
        opening=annual.opening,
        closing=annual.closing,
        available=annual.available,
        cutoff=annual.cutoff,
        source=annual.source,
        parent=annual.parent_roll,
        primary=hashlib.sha256(raw).hexdigest(),
        eps=annual.role,
        currency="USD",
        split=review.get("last_split"),
    )
    result = dict(identity=key, annual=digest(asdict(annual)))
    try:
        try:
            sub = portable_submissions(folder, entry, annual.issuer, exports)
        except common_book.ERRORS:
            sub = None
        refs = leads(report["incorporated"], sub, annual.issuer, annual.available)
        result["leads"] = refs
        registered = cover(primary_xml(raw), doc)
        result["registered"] = registered
        check(report.get("parent") and report.get("shares"), "Require both rolls.")
        links = {ref["role"]: ref for ref in refs}
        check(
            len(refs) == 2
            and set(links) == {"charter", "description"}
            and all(r["filed"] for r in refs),
            "Original instruments.",
        )
        check(links["charter"]["filed"] <= annual.opening, "Verify earlier charter and transition.")
        check(
            review
            and key["split"]
            and key["security"].lower() == annual.issuer + ":" + registered["venue"] + ":common",
            "Identity.",
        )
        result.update(links=links, evidence=dict(cover=registered, roll=report))
    except common_book.ERRORS:
        result["reason"] = (
            "Verify gross rolls, registered class, split basis and dated instruments across both endpoints."
        )
    return result


def allocate(row, doc, ledger, raw, claims, exports, folder, entry, show):
    hist = row["history"]
    extra = row.get("additional_common") or {}
    if not hist and not extra.get("common"):
        if show:
            row["annual_anchor"] = anchor(row, doc, ledger, raw)
        return
    head = (
        doc["issuer"],
        doc["accession"],
        doc["normalization"]["scope_id"],
        ledger.open,
        doc["end"],
        release(doc),
        doc["valid_from"],
    )
    if hist:
        parent = row["ownership"]
        # The native equity roll ties gross net income to retained earnings.
        check(hist["source"] == doc["normalization"]["proof"]["source"], "Wrong original source.")
        if not parent["equity"]:
            return
        check(D(parent["equity"]["net"]["value"]) == D(hist["gross"]), "Parent income tie.")
        annual = AnnualEvidence(
            *head,
            "reviewed",
            hist["gross"],
            hist["gross"],
            hist["common"],
            hist["allocation"],
            parent["id"],
            hist["role"],
        )
        snapshot = common_book.inspect(doc, ledger, raw, hist, parent)
        economics = anchor(row, doc, ledger, raw) if show else None
    else:
        info = extra["evidence"]
        check(
            info["source_id"] == doc["normalization"]["proof"]["source"]
            and info["issuer"] == doc["issuer"]
            and info["accession"] == doc["accession"]
            and info["end"] == doc["end"]
            and info["start"] == doc["start"]
            and info["cutoff"] == doc["valid_from"]
            and info["available"] == release(doc),
            "Wrong historical evidence.",
        )
        economics = anchor(row, doc, ledger, raw)
        roll = economics.get("parent")
        parent = (
            dict(equity=dict(opening=dict(value=roll["opening"]), book=dict(value=roll["closing"])))
            if roll
            else None
        )
        annual = AnnualEvidence(
            *head,
            "portable",
            info["gross"],
            info["parent"],
            extra["common"],
            None,
            economics["id"] if roll else None,
            extra["id"],
        )
        snapshot = portable_snapshot(doc, raw, economics, annual, folder, entry, exports)
    claim = common_book.allocate(snapshot, parent, claims, exports)
    row["claim"] = claim
    summary = dict(
        version="annual-input-1",
        **asdict(annual),
        claim=claim["id"],
        allocated=bool(claim["closing"]),
        economic_review="required",
    )
    row["annual_input"] = dict(summary, id=digest(summary))
    if show or not hist:
        row["annual_anchor"] = economics


def describe(info):
    status = (
        "Reported common allocation verified."
        if info["allocated"]
        else "Common allocation withheld."
    )
    return (
        f"Fiscal {info['closing']} · available {info['available']} · {info['route']}. "
        f"Gross USD {info['gross']} · parent {info['parent_income']} · basic common {info['basic_common']}. "
        + (
            f"Participating allocation {info['participation']}. "
            if info["participation"] is not None
            else ""
        )
        + status
        + " Assess future participation separately."
    )
