"""Immutable price-free annual and quarterly extracts on a specified index cohort."""

import argparse
import json
import math
import re
from collections import Counter, defaultdict
from datetime import timedelta
from pathlib import Path
from statistics import median
from zipfile import ZipFile

from .index_annual import DURATION, ROLE, annual, unit
from .index_market import frozen
from .index_screen import cached, csv_bytes, digest
from .index_sources import atomic, day, encoded, load_member, members, sha

VERSION = "statement-refresh-1"


def five_years(doc, years):
    """Latest presentation per year within three original 10-Ks, including losses."""
    if len(years) < 3 or any(set(y["flags"]) - {"stale"} for y in years[:3]) or years[0]["flags"]:
        return []
    series = doc["facts"]["us-gaap"].get("EarningsPerShareBasic", {}).get("units", {})
    end = years[0]["end"]
    history = []
    for i in range(5):
        for y in years[:3]:
            points = {(p["start"], p["val"], u) for u, rows in series.items() for p in rows
                      if p["accn"] == y["accession"] and p["end"] == end and p.get("start")
                      and p["form"] == "10-K" and p["filed"] == y["filed"] and p.get("fp") == "FY"
                      and 350 <= (day(end) - day(p["start"])).days + 1 <= 380}
            if not points:
                continue
            if len(points) != 1:
                return []
            start, value, units = points.pop()
            if (units != "USD/shares" or type(value) not in (float, int) or not math.isfinite(value)
                    or (i == 0 and value != years[0]["values"].get("basic_eps"))):
                return []
            history.append(dict(start=start, end=end, eps=value, accession=y["accession"], filed=y["filed"]))
            end = str(day(start) - timedelta(days=1))
            break
        else:
            return []
    return history


def quarterly(doc, cutoff):
    """Preserve only discrete-quarter flows and period-end stocks, never substitute YTD."""
    groups = defaultdict(list)
    for tag, concept in doc["facts"].get("us-gaap", {}).items():
        for u, rows in concept["units"].items():
            for p in rows:
                if p["form"] in ("10-Q", "10-Q/A", "10-QT", "10-QT/A") and day(p["filed"]) < cutoff:
                    if day(p["end"]) <= day(p["filed"]):
                        groups[p["filed"], p["accn"], p["form"]].append((tag, u, p))
    if not groups:
        return None
    key = max(groups)
    filed, acc, form = key
    end = max(p["end"] for _, _, p in groups[key])
    flags = []
    if form != "10-Q" or not re.fullmatch(r"\d{10}-\d{2}-\d{6}", acc):
        flags.append("review filing")
    if any(k != key and (k[0] == filed or max(p["end"] for _, _, p in g) >= end)
           for k, g in groups.items()):
        flags.append("competing or revised quarter")
    if (cutoff - day(end)).days > 200:
        flags.append("stale quarter")
    evidence = defaultdict(list)
    for tag, u, p in groups[key]:
        field, start = ROLE.get(tag), p.get("start")
        if field is None or p["end"] != end:
            continue
        if field in DURATION:
            if not start or not 70 <= (day(end) - day(start)).days + 1 <= 105:
                continue
        elif start:
            continue
        evidence[field].append(dict(tag=tag, unit=u, start=start, value=p["val"]))
    values = {}
    for field, rows in evidence.items():
        distinct = {(r["unit"], r["start"], r["value"]) for r in rows}
        u, _, val = next(iter(distinct))
        if (len(distinct) == 1 and u == unit(field) and type(val) in (float, int)
                and math.isfinite(val)):
            values[field] = val
        else:
            flags.append("conflict " + field)
    starts = {r["start"] for rows in evidence.values() for r in rows if r["start"]}
    if len(starts) != 1:
        flags.append("ambiguous duration")
    for field in ("basic_eps", "parent_equity"):
        if field not in values:
            flags.append("missing " + field)
    return dict(accession=acc, filed=filed, form=form, end=end, evidence=evidence, values=values, flags=flags)


def extract(doc, cutoff):
    years = annual(doc, cutoff)
    series = five_years(doc, years)
    return dict(annual=years[0] if years else None, quarter=quarterly(doc, cutoff),
                history=series, median_eps=median(p["eps"] for p in series) if series else None)


def change(old, new):
    if old == new:
        return "unchanged" if new else "missing"
    if not old:
        return "added"
    if not new:
        return "lost"
    if old["end"] == new["end"]:
        def evidence(item):
            # Array positions in a regenerated ZIP are not financial revisions.
            body = {k: v for k, v in item.items() if k not in ("flags", "evidence")}
            body["flags"] = [f for f in item.get("flags", []) if f not in ("stale", "stale quarter")]
            body["evidence"] = {
                k: sorted(encoded({a: b for a, b in p.items() if a != "index"}) for p in points)
                for k, points in item.get("evidence", {}).items()
            }
            return body

        if evidence(old) == evidence(new):
            return "aged" if old.get("flags") != new.get("flags") else "unchanged"
        return "revised"
    return "advanced" if old["end"] < new["end"] else "regressed"


def ledger(previous, current):
    rows = []
    for cik in sorted(previous.keys() | current.keys()):
        a, b = previous.get(cik, {}), current.get(cik, {})
        row = dict(cik=cik, symbols=(b or a)["symbols"],
                   membership="added" if not a else "removed" if not b else
                   "changed" if a["symbols"] != b["symbols"] else "same",
                   history_changed=a.get("history") != b.get("history"))
        for part in ("annual", "quarter"):
            x, y = a.get(part), b.get(part)
            row[part] = change(x, y)
            for prefix, rec in (("old", x), ("new", y)):
                for k in ("end", "accession", "filed"):
                    row[f"{part}_{prefix}_{k}"] = (rec or {}).get(k)
            row[part + "_flags"] = ", ".join(y["flags"]) if y else "missing"
        rows.append(row)
    return rows


def read_snapshot(folder):
    raw = (folder / "statements.json").read_bytes()
    data = json.loads(raw)
    if digest(raw) != folder.name or data["version"] != VERSION:
        raise ValueError("invalid statement snapshot")
    return data


def persist(path, raw):
    if path.exists():
        if path.read_bytes() != raw:
            raise ValueError("snapshot collision or damage")
    else:
        atomic(path, raw)


def run(folder, facts, as_of, out, previous=None, *, value=False, profiles=(), packet=None):
    if not value and (profiles or packet):
        raise ValueError("profiles and market inputs require --value")
    if value:
        from . import index_valuation as iv
        if not all((p / "issuers").is_dir() for p in profiles):
            raise ValueError("missing issuer registry")
        entries = {}
    cutoff = day(as_of)
    manifest, stocks, _ = frozen(folder)
    if (out.resolve().is_relative_to(folder.parent.parent.resolve()) or
            (out.exists() and any(out.iterdir()) and not (out / VERSION).is_file())):
        raise ValueError("use a separate statement directory")
    old = read_snapshot(previous) if previous else None
    if old and day(old["as_of"]) > cutoff:
        raise ValueError("cutoff went backwards")
    symbols = defaultdict(list)
    identities = {}
    for x in stocks:
        symbols[x["cik"]].append(x["symbol"])
        if value:
            identities.setdefault(x["cik"], {k: x[k] for k in iv.assessment.IDENTITY})
    source = sha(facts)
    persist(out / VERSION, VERSION.encode())
    records = {}
    hits = 0
    with ZipFile(facts) as z:
        index = members(z, symbols)
        for cik, names in sorted(symbols.items()):
            doc, fingerprint = load_member(z, index, cik)
            data = {}
            if doc is not None:
                key = dict(version=VERSION, as_of=as_of, cik=cik, member=fingerprint)
                data, hit = cached(out, key, lambda: extract(doc, cutoff))
                hits += hit
            records[cik] = dict(data, symbols=" ".join(sorted(names)), member=fingerprint)
            if value:
                entries[cik] = iv.financials(identities[cik], records[cik], doc, profiles, as_of)
    if sha(facts) != source:
        raise ValueError("source changed during refresh")
    raw = encoded(dict(version=VERSION, cohort=folder.name, roster_date=manifest["roster_as_of"],
                       facts=source, as_of=as_of, records=records))
    name = digest(raw)
    changes = ledger(old["records"] if old else {}, records)
    pair = (previous.name if previous else "initial") + "-" + name
    persist(out / "runs" / name / "statements.json", raw)
    persist(out / "changes" / (pair + ".csv"), csv_bytes(tuple(changes[0]), changes))
    result = {}
    if value:
        result["valuation"] = iv.publish(folder, facts, out / "runs" / name,
                                         out / "valuations", entries, packet)
    atomic(out / "latest", (name + "\n").encode())
    return dict(**result, snapshot=name, comparison=pair, issuers=len(records), reused=hits,
                annual=Counter(r["annual"] for r in changes), quarter=Counter(r["quarter"] for r in changes),
                five_years=sum(bool(r.get("history")) for r in records.values()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("run", "facts", "out", "previous"):
        parser.add_argument("--" + name, type=Path, required=name != "previous")
    parser.add_argument("--as-of", required=True)
    parser.add_argument("--value", action="store_true", help="also run indicative Penman calculations")
    parser.add_argument("--profiles", type=Path, action="append", default=[])
    parser.add_argument("--packet", type=Path, help="optional dated unified price packet")
    a = parser.parse_args()
    print(json.dumps(run(a.run, a.facts, a.as_of, a.out, a.previous, value=a.value,
                         profiles=a.profiles, packet=a.packet), indent=2))


if __name__ == "__main__":
    main()
