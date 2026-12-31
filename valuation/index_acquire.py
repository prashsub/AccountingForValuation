"""Explicit local acquisition of an immutable SEC batch. No imports start a download."""
import json
import re
import tempfile
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from . import index_settlement
from .index_claims import require
from .index_prices import read_policy
from .index_sources import URLS, day, encoded, sha, validate

BASE = "https://www.sec.gov/files/data/fails-deliver-data/"


class Direct(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def fetch(folder, agent, cohort, session=None, permission=None, *, opener=None):
    """Download two half-month files only for an authorized session. Never replace a batch."""
    require(re.fullmatch(r"[ -~]+ [^\s@]+@[^\s@]+\.[^\s@]+", agent or ""), "set AFV_SEC_AGENT")
    require(not folder.exists(), "batch already exists")
    sources = {"companyfacts.zip": URLS["companyfacts.zip"]}
    if session:
        month = day(session).strftime("%Y-%m")
        require(permission and permission.is_file(), "missing automation grant")
        approval = json.loads(permission.read_bytes())
        review = json.loads((permission.parent / approval["review"]).read_bytes())
        signed = read_policy(permission, cohort, review["archives"].get(month, {}), month)
        require(signed and signed[0]["rights"].get("automation") is True
                and signed[0].get("session", session) == session, "automation disabled")
        for suffix in ("a", "b"):
            name = "cnsfails" + month.replace("-", "") + suffix + ".zip"
            sources[name] = BASE + name
    folder.parent.mkdir(parents=True, exist_ok=True)
    get = opener or urllib.request.build_opener(Direct()).open
    receipts = {}
    with tempfile.TemporaryDirectory(dir=folder.parent) as tmp:
        stage = Path(tmp) / "batch"
        stage.mkdir()
        for name, url in sources.items():
            if receipts:
                time.sleep(.25)
            path = stage / name
            request = urllib.request.Request(url, headers={"User-Agent": agent})
            limit = (4096 if name == "companyfacts.zip" else 64) * 1024**2
            with get(request, timeout=180) as response, path.open("xb") as out:
                require(response.status == 200 and response.geturl() == url, "unexpected SEC response")
                while block := response.read(1024**2):
                    require(out.tell() + len(block) <= limit, "oversized SEC file")
                    out.write(block)
                require(out.tell() == int(response.headers.get("Content-Length", out.tell())),
                        "truncated SEC file")
            if name == "companyfacts.zip":
                validate(path, name)
            else:
                index_settlement.archive(path)
            receipts[name] = dict(url=url, sha256=sha(path), retrieved=datetime.now(timezone.utc).isoformat())
        files = [n for n in sources if n != "companyfacts.zip"]
        if session:
            final = read_policy(permission, cohort, {n: receipts[n]["sha256"] for n in files}, month)
            require(final == signed, "permission changed")
        (stage / "receipts.json").write_bytes(encoded(receipts))
        stage.rename(folder)
    return folder / "companyfacts.zip", [folder / n for n in files]
