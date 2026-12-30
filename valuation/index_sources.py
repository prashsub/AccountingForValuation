"""Public, opt-in SEC bulk intake. No network during import or screening."""

import csv
import hashlib
import io
import json
import os
import re
import shutil
import tempfile
import urllib.request
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path
from zipfile import ZipFile

ROSTER_REV = "fdd500cd04c66d58f2174e506c41e79f08670ff7"
ROSTER_BLOB = "f67e5ecc3a1c5a646c9f9b9c45ce32abd29ab711"
SEC = "https://www.sec.gov/Archives/edgar/daily-index/"
URLS = {
    "constituents.csv": "https://raw.githubusercontent.com/datasets/s-and-p-500-companies/"
    + ROSTER_REV + "/data/constituents.csv",
    "companyfacts.zip": SEC + "xbrl/companyfacts.zip",
    "submissions.zip": SEC + "bulkdata/submissions.zip",
}


def day(s):
    value = date.fromisoformat(s)
    if value.isoformat() != s:
        raise ValueError("use ISO dates")
    return value


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def atomic(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        tmp = Path(f.name)
        try:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        except BaseException:
            f.close()
            tmp.unlink(missing_ok=True)
            raise
    try:
        tmp.replace(path)
    finally:
        tmp.unlink(missing_ok=True)


def encoded(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, allow_nan=False).encode()


def roster(raw):
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
    result = []
    seen = set()
    for row in reader:
        symbol = row["Symbol"].strip()
        cik = row["CIK"].strip()
        if not re.fullmatch(r"[A-Z][A-Z0-9.-]{0,14}", symbol) or symbol in seen:
            raise ValueError("invalid or repeated listing")
        if not re.fullmatch(r"[0-9]{1,10}", cik) or int(cik) == 0:
            raise ValueError("invalid issuer")
        seen.add(symbol)
        result.append(dict(
            symbol=symbol, cik=cik.zfill(10), company=row["Security"].strip(),
            sector=row["GICS Sector"].strip(), industry=row["GICS Sub-Industry"].strip(),
        ))
    counts = Counter(x["cik"] for x in result)
    if len(counts) != 500:
        raise ValueError("expected exactly 500 distinct CIKs")
    for item in result:
        item["classes"] = counts[item["cik"]]
    return result


def validate(path, name):
    if name == "constituents.csv":
        raw = path.read_bytes()
        roster(raw)
        header = f"blob {len(raw)}\0".encode()
        if hashlib.sha1(header + raw, usedforsecurity=False).hexdigest() != ROSTER_BLOB:
            raise ValueError("unexpected roster revision")
    else:
        with ZipFile(path) as z:
            if not any(re.fullmatch(r"CIK\d{10}\.json", n) for n in z.namelist()):
                raise ValueError("not an SEC archive")


def download(folder, user_agent, *, histories=False):
    """Immutable download directory. Reuse complete files, never resume an unverified prefix."""
    if not re.fullmatch(r"[ -~]+[ ]+[^ \r\n]+@[^ \r\n]+\.[^ \r\n]+", user_agent):
        raise ValueError("set AFV_SEC_AGENT to a descriptive name and contact email")
    folder.mkdir(parents=True, exist_ok=True)
    for name, url in URLS.items():
        if name == "submissions.zip" and not histories:
            continue
        dest = folder / name
        receipt = folder / (name + ".json")
        if dest.exists() or receipt.exists():
            if not (dest.is_file() and receipt.is_file()):
                raise ValueError("incomplete snapshot, use a new folder")
            saved = json.loads(receipt.read_bytes())
            if saved["url"] != url or saved["sha256"] != sha(dest):
                raise ValueError("changed source, use a new folder")
            continue
        agent = user_agent if url.startswith(SEC) else "AccountingForValuation"
        request = urllib.request.Request(url, headers={"User-Agent": agent})
        with tempfile.NamedTemporaryFile(dir=folder, delete=False) as f:
            tmp = Path(f.name)
        try:
            with urllib.request.urlopen(request, timeout=120) as response, tmp.open("wb") as out:
                if response.status != 200 or response.geturl() != url:
                    raise ValueError("unexpected archive response")
                size = response.headers.get("Content-Length")
                shutil.copyfileobj(response, out, length=1024 * 1024)
                if size and int(size) != out.tell():
                    raise ValueError("truncated archive")
            validate(tmp, name)
            meta = dict(url=url, retrieved=datetime.now(timezone.utc).isoformat(), sha256=sha(tmp))
            tmp.replace(dest)
            atomic(receipt, encoded(meta))
        finally:
            tmp.unlink(missing_ok=True)


def members(archive, ciks):
    wanted = {f"CIK{c}.json" for c in ciks}
    found = {}
    for entry in archive.infolist():
        if entry.filename in wanted:
            if entry.filename in found or entry.file_size > 128 * 1024 * 1024:
                raise ValueError("ambiguous or oversized SEC member")
            found[entry.filename] = entry
    return found


def load_member(archive, index, cik):
    name = f"CIK{cik}.json"
    if name not in index:
        return None, None
    raw = archive.read(index[name])
    doc = json.loads(raw)
    if str(doc["cik"]).zfill(10) != cik:
        raise ValueError("member CIK mismatch")
    return doc, hashlib.sha256(raw).hexdigest()
