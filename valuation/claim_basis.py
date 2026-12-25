"""Dated, price-free evidence for matching a frozen common claim."""

from pathlib import Path
from urllib.parse import urlsplit

from .anchor import level
from .assessment import load
from .bundles import check
from .decisions import day


def eligible(r, proof):
    a, p = r["anchors"], r["profile"]
    d = r["knowledge"]["company"]
    at = r["cutoff"]
    check(
        r["claim"] == "common"
        and r["currency"] == "USD"
        and d["security"] == p["security"]
        and p["issuer"] == r["issuer"] == d["issuer"]
        and d["security"].split(":")[1] in ("NYSE", "Nasdaq")
        and d["alias"]["symbol"] == r["symbol"]
        and at == d["scope"]["cutoff"] == a["decision"]
        and a["at"] == r.get("recovery", {}).get("balance_date", d["scope"]["end"])
        and a["days"] == (day(at) - day(a["at"])).days
        and a["shares"] == r["forecast"]["shares"] > 0,
        "common claim mismatch",
    )
    distribution = r["knowledge"].get("distribution", {})
    if proof is None:
        # Existing R6 evidence includes a reviewed instrument and the regular declaration bridge.
        check("statement" in r and not distribution and r.get("freeze"), "missing claim review")
        split = r["statement"]["identity"]["split"]
        check(day(split) <= day(a["at"]), "rebase shares")
        return dict(
            split=split, basis="Original filed identity and regular distribution assumption"
        )
    check(
        proof["schema"] == "claim-basis-1"
        and proof["security"] == p["security"]
        and proof["cutoff"] == at
        and proof["accession"] == p["quarter"]
        and proof["review"] == "assisted"
        and ("statement" not in r or proof["last_split"] == r["statement"]["identity"]["split"])
        and proof["basis"] == "raw"
        and day(proof["last_split"]) <= day(a["at"])
        and day(proof["through"]) >= day(at)
        and proof["sources"]
        and all(urlsplit(u).scheme == "https" and urlsplit(u).hostname for u in proof["sources"])
        and proof["rationale"].strip(),
        "review period, split and entitlement",
    )
    result = dict(split=proof["last_split"], evidence=proof)
    if "entitlement" in r:
        check(
            proof["treatment"] == "detached"
            and proof["event"] == r["entitlement"]
            and all(row["detached"] > 0 for row in a["rows"]),
            "detached amount",
        )
        return result
    if not distribution.get("applied"):
        check(
            proof["treatment"] == "unchanged"
            and not proof.get("event")
            and not distribution.get("payable"),
            "unresolved event",
        )
        return result
    e = proof["event"]
    check(
        proof["treatment"] == "settled-ex"
        and day(e["declared"])
        <= day(a["at"])
        < day(e["ex"])
        == day(e["record"])
        <= day(e["paid"])
        <= day(at)
        and e["amount"] == distribution["payable"] == -distribution["effect"]
        and e["amount"] == distribution["original"] - distribution["paid"]
        and e["per_share"] > 0
        and day(e["paid"]) <= day(e["known"]) <= day(at),
        "unverified payment or entitlement",
    )
    # A change versus prior remaining months is not a delta to normalized median carry.
    f, t = r["forecast"], r["trailing"]
    low, high = e["interest_reduction"]
    check(0 < low <= high, "guidance range")
    stress = []
    for change in (low, high):
        carry = t["pretax"] - t["operating"] - change
        earnings = f["earnings"] + (carry - f["carry"]) * (1 - f["tax"])
        rows = [
            level(f["opening"], earnings, f["payout"], f["shares"], x["rate"], a["days"])["dated"]
            for x in a["rows"]
        ]
        stress.append(dict(reduction=change, carry=carry, earnings=earnings, dated=rows))
    result.update(
        sensitivity=stress,
        limitation="Ex entitlement and cash settlement verified. Prior remaining months plus latest like quarter, lower interest, other carry unchanged. Conditional only. Reassess next quarter and persistence before pricing the historical median.",
    )
    return result


def review(cfg, r):
    src = cfg["issuers"][r["issuer"]]
    uid = src.get("claim_reviews", {}).get(r["cutoff"])
    proof = load(Path(cfg["company_files"]), "basis", uid) if uid else None
    return eligible(r, proof)


def bounded(report, basis):
    """Freeze both endpoints before looking for a close. Never replace the reference."""
    cases = basis["sensitivity"]
    proof = basis.get("evidence", {})
    check(
        proof.get("review") == "assisted"
        and proof.get("treatment") == "settled-ex"
        and len(cases) == 2
        and 0 < cases[0]["reduction"] < cases[1]["reduction"]
        and [x["reduction"] for x in cases] == proof["event"]["interest_reduction"],
        "bounded reviewed alternatives required",
    )
    f, a = report["forecast"], report["anchors"]
    alternatives = []
    for case in cases:
        rows = [
            level(f["opening"], case["earnings"], f["payout"], f["shares"], x["rate"], a["days"])
            for x in a["rows"]
        ]
        check([x["dated"] for x in rows] == case["dated"], "endpoint changed")
        alternatives.append(
            dict(
                reduction=case["reduction"],
                rows=rows,
                assumption="Apply remaining-year guidance once. Hold the following like quarter and other carry unchanged. Persistence is uncertain.",
            )
        )
    return alternatives
