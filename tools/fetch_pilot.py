"""Save a matched pair of official SEC responses per operating issuer, privately."""

import json
import os
import tomllib
from pathlib import Path

from valuation.edgar import download, extract, filings


def fetch(config):
    root = Path(config["imports"])
    root.mkdir(exist_ok=True, parents=True)
    agent = os.environ.get("SEC_USER_AGENT", "")
    for issuer in config["issuers"]:
        if issuer["industry"] != "operating":
            continue
        cik = issuer["cik"]
        if len(cik) != 10 or not cik.isdecimal():
            raise ValueError("invalid CIK")
        if any((root / f"{cik}-{kind}.json").exists() for kind in ("facts", "submissions")):
            raise FileExistsError("Keep the original snapshot. Select a new imports folder first.")
        sub = download(f"https://data.sec.gov/submissions/CIK{cik}.json", agent)
        meta = filings(sub, cik)
        print(cik, len(meta), "filings")
        raw = download(f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json", agent)
        extract(raw, meta, cik)
        for key, data in (("facts", raw), ("submissions", sub)):
            dest = root / f"{cik}-{key}.json"
            with dest.open("x", encoding="utf8") as out:
                json.dump(data, out, separators=(",", ":"))
        print(cik, "pair saved")


if __name__ == "__main__":
    fetch(tomllib.loads(Path("private/research.toml").read_text(encoding="utf8")))
