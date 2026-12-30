"""Local, content-bound SEC submissions searches. Filing dates partition history."""

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import date

from .coverage import pinned
from .edgar import available
from .history import digest
from .inline_inventory import member
from .observations import instant

BASE = "https://data.sec.gov/submissions/"
FIELDS = (
    "form",
    "filingDate",
    "acceptanceDateTime",
    "accessionNumber",
    "items",
    "primaryDocument",
    "reportDate",
)


class FilingGap(ValueError):
    """A negative search cannot be relied upon."""


class Submissions(dict):
    """Keep the original columns available to existing financial readers."""

    def __init__(self, raw, catalog=None):
        super().__init__(json.loads(raw))
        self.sha = hashlib.sha256(raw).hexdigest()
        self.body = digest(self)
        self.catalog = catalog


@dataclass(frozen=True)
class Window:
    rows: dict
    proof: dict


def require(ok, reason="Check submissions identity, dates, columns and history receipts."):
    if not ok:
        raise FilingGap(reason)


def day(value):
    require(date.fromisoformat(value).isoformat() == value)
    return value


def read_rows(table):
    require(all(isinstance(table[key], list) for key in FIELDS))
    n = len(table["form"])
    require(all(len(table[key]) == n for key in FIELDS))
    result = {}
    for i in range(n):
        row = {k: table[k][i] for k in FIELDS}
        require(all(isinstance(x, str) for x in row.values()))
        acc = row["accessionNumber"]
        require(re.fullmatch(r"\d{10}-\d{2}-\d{6}", acc) and acc not in result)
        require(row["form"].strip() and row["primaryDocument"].strip())
        day(row["filingDate"])
        instant(row["acceptanceDateTime"])
        result[acc] = row
    return result


def window(sub, issuer, start, cutoff, source):
    """Validate one inclusive filing interval. Release is strictly before cutoff day."""
    return _search(sub, issuer, start, cutoff, source, None)


def incorporated_rows(sub, issuer, cutoff, accessions):
    """Positive leads only. Never supply a negative search proof for partial history."""
    return _search(sub, issuer, date.min.isoformat(), cutoff, sub.sha, set(accessions))


def _search(sub, issuer, start, cutoff, source, wanted):
    try:
        require(isinstance(sub, Submissions) and sub.body == digest(sub) and sub.sha == source)
        require(str(int(sub["cik"])).zfill(10) == issuer and day(start) <= day(cutoff))
        data = sub["filings"]
        rows = read_rows(data["recent"])
        require(isinstance(data["files"], list))
        require(rows or data["files"], "No submission history supplied.")
        ranges = {}
        for page in data["files"]:
            name = page["name"]
            left, right = day(page["filingFrom"]), day(page["filingTo"])
            require(re.fullmatch(f"CIK{issuer}" + r"-submissions-\d+\.json", name))
            require(
                left <= right
                and name not in ranges
                and type(page["filingCount"]) is int
                and page["filingCount"] > 0
            )
            ranges[name] = (left, right, page["filingCount"])
        observed = None
        receipts = {}
        if sub.catalog is not None:
            receipt = pinned(sub.catalog)[issuer]
            require(
                receipt["url"] == BASE + "CIK" + issuer + ".json" and receipt["sha256"] == source
            )
            observed = instant(receipt["observed"])
            receipts = receipt["pages"]
        unavailable = []
        used = {}
        for name, (left, right, count) in ranges.items():
            if right < start or left >= cutoff:
                continue
            reason = f"Verify the submissions history page covering {left} through {right}."
            if wanted is not None and name not in receipts:
                unavailable.append((left, right))
                continue
            require(name in receipts, reason)
            receipt = receipts[name]
            require(receipt["url"] == BASE + name, reason)
            stamp = instant(receipt["observed"])
            try:
                raw = member(sub.catalog.parent, receipt)
            except FileNotFoundError:
                if wanted is None:
                    raise
                unavailable.append((left, right))
                continue
            page = read_rows(json.loads(raw))
            dates = [r["filingDate"] for r in page.values()]
            require(len(page) == count and min(dates) == left and max(dates) == right, reason)
            for acc, row in page.items():
                require(instant(row["acceptanceDateTime"]) <= stamp, reason)
                require(acc not in rows or rows[acc] == row, "Conflicting submission accession.")
                rows[acc] = row
            used[name] = receipt["sha256"]
        # A later acceptance proves a lower bound even for a legacy import
        # with unknown retrieval time. Silence since a filing proves nothing.
        latest = max((instant(x["acceptanceDateTime"]) for x in rows.values()), default="")
        require(not observed or latest <= observed)
        require(
            (observed or latest)[:10] >= cutoff, f"Verify submissions vintage through {cutoff}."
        )
        selected = {}
        for acc, row in rows.items():
            filed = row["filingDate"]
            if wanted is not None and (
                acc not in wanted or any(left <= filed <= right for left, right in unavailable)
            ):
                continue
            if start <= filed < cutoff and available(filed, row["acceptanceDateTime"]) <= cutoff:
                selected[acc] = row
        if wanted is not None:
            return selected
        proof = dict(
            catalog=sub.catalog.stem if sub.catalog else None,
            version="filing-window-1",
            issuer=issuer,
            source=source,
            start=start,
            cutoff=cutoff,
            observed=observed,
            latest=latest,
            pages=used,
            selection=digest(selected),
        )
        return Window(selected, proof)
    except FilingGap:
        raise
    except (
        KeyError,
        ValueError,
        TypeError,
        AttributeError,
        IndexError,
        OverflowError,
        OSError,
    ) as exc:
        raise FilingGap("Verify issuer, submission dates, local pages and source binding.") from exc


def class_item(items):
    """Match complete item numbers. Keep the original text for the review."""
    return any(item.strip() in {"3.02", "3.03", "5.03"} for item in items.split(","))


def amendments(snapshot, record, exports, cutoff):
    ident = snapshot["identity"]
    issuer = ident["issuer"]
    _, sub, ids = exports[issuer]
    review = record["amendments"]
    require(day(record["terms_from"]) <= ident["opening"])
    require(ids[1] == review["source"])
    start = min([record["terms_from"]] + [link["filed"] for link in snapshot["links"].values()])
    require(start <= ident["opening"] <= ident["closing"] <= cutoff <= ident["cutoff"])
    covered = window(sub, issuer, start, cutoff, ids[1])
    for link in snapshot["links"].values():
        raw = link["url"].split("/")[-2]
        acc = f"{raw[:10]}-{raw[10:12]}-{raw[12:]}"
        require(
            acc in covered.rows and covered.rows[acc]["filingDate"] == link["filed"],
            "Verify the dated incorporated accession.",
        )
    events = [
        [r["filingDate"], acc, r["items"]]
        for acc, r in covered.rows.items()
        if r["form"] in ("8-K", "8-K/A") and class_item(r["items"])
    ]
    reviewed = [entry for entry in review["events"] if entry[0] < cutoff]
    require(
        review["assessment"] and sorted(events) == sorted(reviewed),
        "Review all class amendments from the effective instrument, including pre-opening changes.",
    )
    return covered.proof
