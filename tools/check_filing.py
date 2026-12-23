"""Compare checked statement items to the stored SEC annual snapshot by accession."""

import json
import tomllib
from pathlib import Path

refs = tomllib.loads(Path("private/pilot.toml").read_text(encoding="utf8"))
rows = json.loads(Path("private/live/watchlist.json").read_text(encoding="utf8"))
for company in refs["issuers"]:
    statement = company["statement"]
    by_acc = {
        a["acc"]: a
        for r in rows
        if r["security"] == company["security"]
        for a in r.get("annual", [])
    }
    if statement["acc"] not in by_acc:
        raise SystemExit(f"{company['security']} missing checked filing")
    imported = by_acc[statement["acc"]]
    for key in ("assets", "liabilities", "book", "shares", "basic", "income"):
        if key not in imported or imported[key] != statement[key]:
            raise SystemExit(f"{company['security']} review {key} against statement and units")
    print(company["security"], "six checks passed")
