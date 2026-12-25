"""Evidence-linked local decisions and the signed outside-income identity."""

from pathlib import Path

from .assessment import load
from .bundles import check
from .company import TRIGGERS, fields, prose
from .decisions import day


def signed_parent(v, *, disabled=False):
    result = dict(rule="signed-outside-1", before=v.get("income"), after=v.get("income"))
    if disabled or not {"profit", "outside"} <= v.keys():
        return dict(
            result,
            state="rejected",
            reason="Local exclusion"
            if disabled
            else "Both consolidated profit and signed outside income required",
        )
    parent = v["profit"] - v["outside"]
    check(v.get("income", parent) == parent, "minority income conflict")
    return dict(
        result,
        state="confirmed" if "income" in v else "derived",
        after=parent,
        reason="Consolidated profit less signed outside income in the same currency, period and scope",
    )


def applicable(cfg, p, at, selection):
    directory = Path(cfg["company_files"])
    decisions = {}
    rejected = []
    refs = p["interventions"]
    for key in refs:
        item = load(directory, "interventions", key)
        fields(
            item,
            "schema issuer security since through review triggers treatment parameters reason pattern exclusions evidence origin supersedes effect",
        )
        check(
            item["schema"] == "intervention-1"
            and item["issuer"] == p["issuer"]
            and item["security"] == p["security"]
            and item["triggers"] == TRIGGERS
            and item["origin"] in ("analyst", "proposal")
            and item["review"] in ("assisted", "rejected")
            and day(item["since"]) <= day(item["through"]),
            "decision scope",
        )
        name = item["treatment"]
        check(
            name
            in (
                "setup",
                "exclude-signed",
                "treasury-proxy",
                "claim-review",
                "participating-units",
                "share-bridge",
                "activity-bridge",
                "award-reserve",
            ),
            "unsupported intervention",
        )
        for k in ("reason", "pattern", "exclusions", "effect"):
            prose(item[k])
        proof = item["evidence"]
        check(
            type(proof) is list
            and proof
            and all(isinstance(s, str) and s.startswith("https://") for s in proof),
            "decision source",
        )
        params = item["parameters"]
        schemas = {
            "treasury-proxy": "period declared ex record payment amount",
            "activity-bridge": "presentation",
            "award-reserve": "presentation cost_period period declared ex record payment amount",
            "share-bridge": "presentation payout split",
            "participating-units": "class liquidation award dividend",
        }
        fields(params, schemas.get(name, ""))
        if at < item["since"]:
            continue
        if item["through"] < at or item["review"] != "assisted" or item["origin"] != "analyst":
            rejected.append(dict(id=key, reason="expired or unapproved"))
            continue
        if (
            name == "treasury-proxy"
            and params["period"] != (selection["interim"] or selection["annual"])["end"]
        ):
            rejected.append(dict(id=key, reason="new balance, recheck entitlement"))
            continue
        if name == "treasury-proxy":
            check(
                selection["interim"] and selection["interim"]["url"] in proof,
                "new filing requires review",
            )
        if name in ("share-bridge", "activity-bridge", "award-reserve") and not all(
            x["url"] in proof for x in (selection["annual"], selection["interim"]) if x
        ):
            rejected.append(dict(id=key, reason="changed selected evidence"))
            continue
        if name in {"participating-units"}:
            selected = [x["url"] for x in (selection["annual"], selection["interim"]) if x]
            if not all(url in proof for url in selected) or len(set(proof) - set(selected)) < 2:
                rejected.append(dict(id=key, reason="revalidate primary and instrument terms"))
                continue
        old = decisions.get(name)
        check(item["supersedes"] == (old and old["id"]), "conflicting local intervention")
        decisions[name] = dict(item, id=key)
    return dict(applied=decisions, rejected=rejected)
