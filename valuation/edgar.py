"""US issuer-wide SEC extracts. No dimensional, custom or split inference."""

import json
import re
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from .history import digest, encode
from .model import numbers

MAPPING = "gaap-2"
TAGS = {
    "Assets": "assets",
    "WeightedAverageNumberOfDilutedSharesOutstanding": "diluted",
    "EarningsPerShareDiluted": "eps",
    "EarningsPerShareBasic": "basic_eps",
    "RevenueFromContractWithCustomerExcludingAssessedTax": "revenue",
    "CommonStockDividendsPerShareDeclared": "ordinary_dps",
    "ComprehensiveIncomeNetOfTax": "comprehensive",
    "Liabilities": "liabilities",
    "StockholdersEquity": "book",
    "CommonStockSharesOutstanding": "shares",
    "NetIncomeLoss": "net",
    "NetIncomeLossAvailableToCommonStockholdersBasic": "income",
    "WeightedAverageNumberOfSharesOutstandingBasic": "basic",
    "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest": "total_equity",
    "PreferredStockValue": "preferred",
    "StockholdersEquityOther": "other_equity",
}
FORMS = {"10-K", "10-Q", "10-K/A", "10-Q/A", "8-K", "8-K/A"}


def download(url, agent):
    if not re.fullmatch(r"[ -~]+ [^\s@]+@[^\s@]+\.[a-zA-Z]+", agent):
        raise ValueError("configure SEC_USER_AGENT with organization and real contact email")
    for attempt in range(3):
        time.sleep(0.5)
        try:
            with urlopen(Request(url, headers={"User-Agent": agent}), timeout=30) as response:
                return json.load(response)
        except HTTPError as error:
            if error.code not in (429, 503) or attempt == 2:
                raise
            wait = error.headers.get("Retry-After", "")
            if wait and (not wait.isdigit() or int(wait) > 120):
                raise
            time.sleep(max(10 * 2**attempt, int(wait or 0)))


def eastern(accepted):
    if not accepted:
        return None
    stamp = datetime.fromisoformat(accepted)
    if stamp.tzinfo is None:
        raise ValueError("acceptance requires offset")
    return stamp.astimezone(ZoneInfo("America/New_York")).isoformat()


def available(filed, accepted):
    # Conservative. Wait through filing day AND UTC acceptance day.
    d = date.fromisoformat(filed)
    if accepted:
        stamp = datetime.fromisoformat(accepted)
        if stamp.tzinfo is None:
            raise ValueError("acceptance requires offset")
        d = max(d, stamp.astimezone(UTC).date())
    return (d + timedelta(days=1)).isoformat()


def link(cik, acc):
    if not re.fullmatch(r"[0-9]{10}-[0-9]{2}-[0-9]{6}", acc):
        raise ValueError("invalid accession")
    return (
        f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc.replace('-', '')}/{acc}-index.htm"
    )


def filings(sub, cik):
    if int(sub["cik"]) != int(cik):
        raise ValueError("submissions CIK mismatch")
    cols = sub["filings"]["recent"]
    items = {}
    for i, form in enumerate(cols["form"]):
        if form not in FORMS:
            continue
        acc = cols["accessionNumber"][i]
        filed = cols["filingDate"][i]
        accepted = cols["acceptanceDateTime"][i] if "acceptanceDateTime" in cols else None
        end = cols["reportDate"][i]
        if not form.startswith("8") and date.fromisoformat(end) > date.fromisoformat(filed):
            raise ValueError("period ends after filing")
        items[acc] = dict(
            acc=acc,
            form=form,
            filed=filed,
            accepted=accepted,
            accepted_et=eastern(accepted),
            items=cols["items"][i] if "items" in cols else "",
            end=end,
            available=available(filed, accepted),
            url=link(cik, acc),
        )
    if not items:
        raise ValueError("no recent SEC reports")
    return items


def duration(start, end):
    if not start:
        return "instant"
    n = (date.fromisoformat(end) - date.fromisoformat(start)).days + 1
    if n in (364, 365, 366, 371):
        return "annual"
    if 77 <= n <= 105:
        return "quarter"
    if 160 <= n <= 200 or 250 <= n <= 295:
        return "ytd"
    return "irregular"


def extract(raw, meta, cik):
    if int(raw["cik"]) != int(cik):
        raise ValueError("facts CIK mismatch")
    entries = raw["facts"]["us-gaap"]
    facts = {acc: [] for acc in meta}
    seen = set()
    for tag, field in TAGS.items():
        if tag not in entries:
            continue
        unit = "shares" if field in ("shares", "basic", "diluted") else "USD"
        if field in ("eps", "basic_eps", "ordinary_dps"):
            unit = "USD/shares"
        for x in entries[tag]["units"].get(unit, []):
            acc = x["accn"]
            if acc not in meta or meta[acc]["form"].startswith("8"):
                continue
            if x["form"] != meta[acc]["form"] or x["filed"] != meta[acc]["filed"]:
                raise ValueError("fact and submission disagree")
            numbers(x["val"])
            start, end = x.get("start"), x["end"]
            date.fromisoformat(end)
            item = dict(
                field=field,
                tag=tag,
                unit=unit,
                start=start,
                end=end,
                duration=duration(start, end),
                fy=x.get("fy"),
                fp=x.get("fp"),
                val=x["val"],
            )
            signature = (acc, encode(item))
            if signature not in seen:
                facts[acc].append(item)
                seen.add(signature)
    for values in facts.values():
        values.sort(key=encode)
    if not seen:
        raise ValueError("no supported facts matched submissions")
    return facts


def ingest(db, cik, folder, offline, agent, force=False):
    """Cache accessions separately. Quarantine conflicting same-accession facts."""
    if not re.fullmatch("[0-9]{10}", cik):
        raise ValueError("expected ten-digit CIK")
    db.execute(
        "CREATE TABLE IF NOT EXISTS filings (cik VARCHAR, acc VARCHAR, version VARCHAR, stamp VARCHAR, body VARCHAR, PRIMARY KEY(cik,acc,version))"
    )
    root = Path(folder)
    urls = dict(
        submissions=f"https://data.sec.gov/submissions/CIK{cik}.json",
        facts=f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json",
    )

    def source(kind):
        if offline:
            return json.loads((root / f"{cik}-{kind}.json").read_text(encoding="utf-8-sig"))
        return download(urls[kind], agent)

    stored = {}
    for acc, body, stamp in db.execute(
        "SELECT acc,body,stamp FROM filings WHERE cik=? ORDER BY stamp", [cik]
    ).fetchall():
        stored[acc] = dict(json.loads(body), retrieved=stamp)
    if offline and stored and not (root / f"{cik}-submissions.json").exists():
        if any(d["mapping"] != MAPPING for d in stored.values()):
            raise ValueError("mapping version changed – refresh original SEC pair")
        return stored, "cache only"
    sub = source("submissions")
    meta = filings(sub, cik)
    sic = str(sub.get("sic", ""))
    if (
        not force
        and not offline
        and all(
            acc in stored
            and stored[acc]["metadata"] == m
            and stored[acc]["mapping"] == MAPPING
            and stored[acc]["sic"] == sic
            and (
                stored[acc]["facts"]
                or m["form"].startswith("8")
                or m["form"].endswith("/A")
                or m["filed"] < "2011-01-01"
            )
            for acc, m in meta.items()
        )
    ):
        return stored, "unchanged"
    facts = extract(source("facts"), meta, cik)
    stamp = datetime.now(UTC).isoformat()
    inserts = []
    for acc, m in meta.items():
        doc = dict(
            cik=cik,
            metadata=m,
            facts=facts[acc],
            sources=urls,
            scope="issuer-wide",
            taxonomy="us-gaap",
            mapping=MAPPING,
            sic=sic,
        )
        if (
            acc in stored
            and stored[acc]["mapping"] == MAPPING
            and stored[acc]["facts"]
            and stored[acc]["facts"] != facts[acc]
        ):
            raise ValueError(
                "changed facts under existing accession – review SEC correction separately"
            )
        version = digest(doc)
        if acc not in stored or version != digest(
            {k: v for k, v in stored[acc].items() if k != "retrieved"}
        ):
            inserts.append((cik, acc, version, stamp, encode(doc)))
    if inserts:
        db.begin()
        try:
            db.executemany("INSERT OR IGNORE INTO filings VALUES (?,?,?,?,?)", inserts)
            db.commit()
        except Exception:
            db.rollback()
            raise
        for _, acc, _, ts, body in inserts:
            stored[acc] = dict(json.loads(body), retrieved=ts)
    return stored, "updated" if inserts else "unchanged"


def trailing(annual, current, prior):
    """YTD flows only. Inputs are normalized facts for one issuer and claim."""
    for key in ("cik", "field", "unit", "scope"):
        if len({f[key] for f in (annual, current, prior)}) != 1:
            raise ValueError("incompatible trailing facts")
    if (
        annual["field"] not in ("net", "income")
        or annual["unit"] != "USD"
        or duration(annual["start"], annual["end"]) != "annual"
        or prior["start"] != annual["start"]
        or date.fromisoformat(current["start"])
        != date.fromisoformat(annual["end"]) + timedelta(days=1)
        or duration(current["start"], current["end"]) not in ("quarter", "ytd")
        or duration(current["start"], current["end"]) != duration(prior["start"], prior["end"])
        or (date.fromisoformat(current["end"]) - date.fromisoformat(prior["end"])).days
        not in (364, 365, 366, 371)
    ):
        raise ValueError("incompatible fiscal intervals")
    numbers(annual["val"], current["val"], prior["val"])
    return annual["val"] + current["val"] - prior["val"]
