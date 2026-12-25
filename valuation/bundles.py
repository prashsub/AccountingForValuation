"""Explicit single-writer SEC capture. Offline by default. Never infer historical receipt."""

import argparse
import hashlib
import json
import os
import re
import time
from datetime import UTC, datetime
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, Request, build_opener
from zoneinfo import ZoneInfo

from .decisions import day
from .edgar import filings, link
from .history import digest, encode
from .observations import instant
from .review import atomic, read_csv


def check(condition, reason):
    if not condition:
        raise ValueError(reason)


def panel(path):
    rows = read_csv(path.read_text(encoding="utf-8-sig"))
    result = {}
    for row in rows:
        symbol, cik = row["symbol"], row["cik"]
        check(
            re.fullmatch("[A-Z][A-Z0-9.-]{0,14}", symbol)
            and symbol not in result
            and re.fullmatch("[0-9]{10}", cik),
            "ambiguous panel",
        )
        result[symbol] = cik
    check(result, "empty panel")
    return result


class Direct(HTTPRedirectHandler):
    # Only contact the expected SEC endpoint with the supplied identifier.
    def redirect_request(self, *args, **kwargs):
        return None


class Capture:
    def __init__(self, root, online=False):
        self.root = root
        self.online = online
        self.remaining = 250
        if online:
            self.agent = os.getenv("SEC_USER_AGENT", "")
            check(
                re.fullmatch(r"[ -~]+ [^\s@]+@[^\s@]+\.[a-zA-Z]+", self.agent),
                "configure SEC_USER_AGENT",
            )
            self.opener = build_opener(Direct)

    def download(self, url):
        check(
            re.fullmatch(
                r"https://(www\.sec\.gov/Archives/edgar/data/\d+/\d{18}/[\w.-]+|data\.sec\.gov/(?:submissions|api/xbrl/companyfacts)/CIK\d{10}\.json)",
                url,
            ),
            "unexpected source",
        )
        for attempt in range(3):
            check(self.remaining > 0, "request cap")
            self.remaining -= 1
            time.sleep(1)
            try:
                with self.opener.open(
                    Request(url, headers={"User-Agent": self.agent}), timeout=50
                ) as response:
                    raw = response.read(64_000_001)
                    check(
                        response.status == 200
                        and 0 < len(raw) <= 64_000_000
                        and (not response.length or response.length == 0),
                        "invalid download",
                    )
                    return raw
            except HTTPError as exc:
                delay = exc.headers.get("Retry-After", "0")
                if exc.code in (429, 503) and attempt < 2 and delay.isdigit() and int(delay) <= 120:
                    time.sleep(max(int(delay), 10 * 2**attempt))
                    continue
                if exc.code in (401, 403, 429, 503):
                    self.online = False
                raise ValueError(f"SEC HTTP {exc.code}") from None

    def get(self, url, missing):
        folder = self.root / "objects" / digest(url)
        blob = folder / "raw"
        meta = folder / "receipt.json"
        if meta.exists():
            record = json.loads(meta.read_bytes())
            data = blob.read_bytes()
            check(
                record["url"] == url and hashlib.sha256(data).hexdigest() == record["sha256"],
                "receipt mismatch",
            )
            instant(record["observed"])
            return data, record
        check(self.online, missing)
        data = self.download(url)
        record = dict(
            url=url, observed=datetime.now(UTC).isoformat(), sha256=hashlib.sha256(data).hexdigest()
        )
        folder.mkdir(parents=True, exist_ok=True)
        if blob.exists():
            check(blob.read_bytes() == data, "unreceipted file conflict")
        else:
            with blob.open("xb") as out:
                out.write(data)
        atomic(meta, encode(record))
        return data, record


def index_members(raw, cik, report):
    page = raw.decode("utf-8")
    acc = report["acc"]
    check(
        "SEC Accession No. " + acc in re.sub("<[^>]+>", "", page)
        and f"Form {report['form']}</strong>" in page,
        "wrong accession or form",
    )

    def meta(name):
        matches = re.findall(re.escape(name) + r'</div>\s*<div class="info">([^<]+)</div>', page)
        check(len(matches) == 1, "missing index metadata")
        return matches[0]

    accepted = datetime.strptime(meta("Accepted"), "%Y-%m-%d %H:%M:%S").replace(
        tzinfo=ZoneInfo("America/New_York")
    )
    check(
        meta("Period of Report") == report["end"]
        and meta("Filing Date") == report["filed"]
        and instant(accepted.isoformat()) == instant(report["accepted"]),
        "index timing mismatch",
    )
    base = link(cik, acc).rsplit("/", 1)[0].removeprefix("https://www.sec.gov") + "/"
    names = re.findall(re.escape(base) + r'([a-zA-Z0-9_.-]+)"', page)
    primary = report["primary"]
    check(primary in names and primary.endswith((".htm", ".html")), "unverified primary")
    selected = {
        name
        for name in names
        if name.endswith((".xsd", ".xml"))
        and (
            name.endswith(".xsd")
            or name.endswith(
                ("_htm.xml", "_html.xml", "_pre.xml", "_def.xml", "_lab.xml", "_cal.xml")
            )
        )
    }
    check(
        any(n.endswith(".xsd") for n in selected) or report["form"].endswith("/A"), "missing schema"
    )
    return [primary, *sorted(selected)]


def capture(store, cik, report):
    url = link(cik, report["acc"])
    page, index = store.get(url, "missing filing index")
    members = index_members(page, cik, report)
    files = {}
    for name in members:
        data, receipt = store.get(url.rsplit("/", 1)[0] + "/" + name, "missing filing member")
        check(
            instant(receipt["observed"]) >= instant(report["accepted"]),
            "receipt precedes acceptance",
        )
        if name == report["primary"]:
            check(b"inlineXBRL" in data or report["form"].endswith("/A"), "missing inline document")
        else:
            check(
                b"<" in data[:256] and b"<html" not in data[:1024].lower(), "invalid XML response"
            )
        files[name] = receipt
    return dict(
        **report,
        index=index,
        files=files,
        scope="review amendment" if report["form"].endswith("/A") else "base",
    )


def chain(sub, cik, cutoff):
    recent = sub["filings"]["recent"]
    meta = filings(sub, cik)
    primary = dict(zip(recent["accessionNumber"], recent["primaryDocument"], strict=True))
    rows = [
        dict(r, primary=primary[r["acc"]])
        for r in meta.values()
        if r["form"] in ("10-K", "10-K/A") and r["available"] <= cutoff
    ]
    bases = [r for r in rows if r["form"] == "10-K"]
    check(bases, "missing annual history")
    end = max(r["end"] for r in bases)
    selected = sorted((r for r in rows if r["end"] == end), key=lambda r: instant(r["accepted"]))
    check(
        selected[0]["form"] == "10-K" and all(r["form"] == "10-K/A" for r in selected[1:]),
        "ambiguous annual sequence",
    )
    return selected


def acquire(symbols, cutoffs, root, *, online=False, imports=None):
    result = []
    store = Capture(root, online)
    for symbol, cik in symbols.items():
        check(re.fullmatch(r"[0-9]{10}", cik), "invalid cik")
        for cutoff in cutoffs:
            day(cutoff)
            row = dict(symbol=symbol, cik=cik, cutoff=cutoff, chain=[])
            try:
                url = f"https://data.sec.gov/submissions/CIK{cik}.json"
                local = imports / f"{cik}-submissions.json" if imports else None
                if local and local.exists():
                    data = local.read_bytes()
                    receipt = dict(url=url, sha256=hashlib.sha256(data).hexdigest(), observed=None)
                else:
                    data, receipt = store.get(url, "missing submissions")
                row["submissions"] = receipt
                sub = json.loads(data)
                check(symbol in sub["tickers"], "verify identifier")
                reports = chain(sub, cik, cutoff)
                row["accessions"] = [r["acc"] for r in reports]
                for r in reports:
                    row["chain"].append(capture(store, cik, r))
                row["status"] = "captured"
            except (OSError, ValueError, TypeError, KeyError, IndexError) as exc:
                row["status"] = (
                    str(exc)
                    if type(exc) is ValueError
                    and str(exc).startswith(
                        ("missing ", "SEC HTTP ", "receipt ", "index ", "ambiguous ", "verify ")
                    )
                    else "review source"
                )
            result.append(row)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("panel", type=Path)
    parser.add_argument("store", type=Path)
    parser.add_argument("dates", nargs="+")
    parser.add_argument("--imports", type=Path)
    parser.add_argument("--online", action="store_true")
    args = parser.parse_args()
    rows = acquire(
        panel(args.panel), args.dates, args.store, online=args.online, imports=args.imports
    )
    args.store.mkdir(parents=True, exist_ok=True)
    uid = digest(rows)
    path = args.store / (uid + ".json")
    if not path.exists():
        with path.open("x", encoding="utf8") as f:
            f.write(encode(rows))
    check(digest(json.loads(path.read_bytes())) == uid, "manifest mismatch")
    for row in rows:
        print(row["symbol"], row["cutoff"], row["status"])
    print(uid)


if __name__ == "__main__":
    main()
