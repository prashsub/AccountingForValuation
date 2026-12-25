"""Discover financial periods from permitted submissions without changing a profile."""

import hashlib
import json
from pathlib import Path

from .assessment import store
from .bundles import check
from .decisions import day
from .edgar import filings
from .history import digest


def select(reports, at, calendar):
    day(at)
    eligible = sorted(
        (x for x in reports if x["form"].startswith(("10-K", "10-Q")) and x["available"] <= at),
        key=lambda x: x["end"],
    )
    years = [x for x in eligible if x["form"] == "10-K"][-4:]
    check(len(years) >= 2 and calendar in ("calendar", "weeks"), "insufficient filing history")
    prev, last = years[-2:]
    # Every selected opening balance, calibration period and interim requires its own vintage.
    # Three annual flow periods. Only the date of the preceding year end
    # supplies the start. No amounts or treatment taken from that report.
    window = [
        x
        for x in eligible
        if (x["form"].startswith("10-K") and x["end"] >= years[-min(3, len(years))]["end"])
        or (x["form"].startswith("10-Q") and x["end"] > prev["end"])
    ]
    amendments = [x for x in window if x["form"].endswith("/A")]
    check(not amendments, "review amendments before refresh")
    check(
        all(x["accepted"] and x["end"] < x["available"] for x in window)
        and len({x["end"] for x in window}) == len(window),
        "conflicting financial periods",
    )
    for a, b in zip(years, years[1:]):
        start, end = day(a["end"]), day(b["end"])
        if calendar == "calendar":
            check((end - start).days in (365, 366) and a["end"][5:] == b["end"][5:], "year changed")
        else:
            check((end - start).days in (364, 371), "weeks changed")
    current = [x for x in window if x["end"] > last["end"]]
    prior = [x for x in window if prev["end"] < x["end"] < last["end"]]
    q = like = None
    if current:
        check(len(current) <= 3 and len(prior) >= len(current), "missing comparative")
        q, like = current[-1], prior[len(current) - 1]
        for x, y in zip(current, prior, strict=False):
            if calendar == "calendar":
                check(
                    x["end"][5:] == y["end"][5:]
                    and (day(x["end"]) - day(y["end"])).days in (365, 366),
                    "interim changed",
                )
            else:
                span = (day(x["end"]) - day(last["end"])).days
                check(
                    span % 7 == 0 and span == (day(y["end"]) - day(prev["end"])).days,
                    "interim weeks changed",
                )
    return dict(annual=last, interim=q, like=like, years=years, sequence=window)


def discover(cfg, p, at):
    from .company import decision

    i = p["issuer"]
    src = cfg["issuers"][i]
    check(src["metrics_allowed"] is True, "permission")
    raw = Path(src["submissions"]).read_bytes()
    check(hashlib.sha256(raw).hexdigest() == src["hashes"][1], "verify submissions receipt")
    sub = json.loads(raw)
    check(
        src["symbol"] in sub["tickers"] and p["security"].split(":")[1] in sub["exchanges"],
        "listing changed",
    )
    family = filings(sub, i)
    check(
        len(family)
        == sum(
            f in ("10-K", "10-Q", "10-K/A", "10-Q/A", "8-K", "8-K/A")
            for f in sub["filings"]["recent"]["form"]
        ),
        "conflicting accession",
    )
    selection = select(family.values(), at, p["calendar"])
    from .interventions import applicable

    actions = applicable(cfg, p, at, selection)
    p = dict(p, interventions=[x["id"] for x in actions["applied"].values()])
    y, q = selection["annual"], selection["interim"]
    # The annual ledger binds its source at the fiscal balance date. Newer
    # observations bind separately. Never move an annual number to an interim.
    active = q if p["mapping"] != "annual-ledger-1" else None
    derived = dict(
        cutoff=at,
        annual=y["acc"],
        interim=active and active["acc"],
        end=(active or y)["end"],
        rationale=p["rationale"],
    )
    known = next((x for x in p["scopes"] if x["cutoff"] == at), None)
    if known:
        check(dict(known, rationale=p["rationale"]) == derived, "historical decision changed")
    else:
        p = dict(p, scopes=p["scopes"] + [derived])
    # Pinned interventions must be reauthorized for their own evidence.
    # A past rule cannot silently attach to a newly generated date.
    if not known:
        check(
            not any(
                r["accession"] == derived["interim"] and r["since"] <= at <= r["through"]
                for r in p["rules"]
            ),
            "review overlapping intervention",
        )
    d = decision(p, at)
    check(d["alias"]["symbol"] == src["symbol"], "alias changed")
    binding = dict(
        schema="filing-selection-1",
        actions=actions,
        selection=selection,
        method=d["mapping"],
        calendar=d["calendar"],
        issuer=i,
        security=d["security"],
        profile=d["version"],
        decision=d["id"],
        cutoff=at,
        source=digest(selection),
        reused=["fiscal calendar", "identity", "mapping"],
        expired=[r["accession"] for r in p["rules"] if r["since"] <= at and r != d["rule"]],
    )
    uid = store(Path(cfg["output"]), "selections", binding)
    return dict(
        d, actions=actions, selection=selection, selection_id=uid, id=digest([d["id"], uid])
    )
