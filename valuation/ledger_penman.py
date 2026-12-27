"""Opt-in one-year standalone sensitivity. The calculation takes two values only."""

from .anchor import RATES
from .bundles import check
from .history import digest
from .onboarding import operating_gap
from .operating_estimate import combined, match
from .plan_estimate import plan_estimate
from .treasury_bridge import estimate

VERSION = "standalone-1"


def forward(statement, policy):
    check(
        statement.get("schema") == "statements-1"
        and statement.get("status") == "reconciled"
        and not {"market", "price", "quote", "forecast", "anchors"} & statement.keys(),
        "eligible financial snapshot required",
    )
    check(
        set(policy) == {"version", "hurdles", "decision", "basis", "continuation"}
        and policy["version"] == VERSION
        and policy["continuation"] == "level-residual-1"
        and policy["hurdles"]
        and policy["hurdles"] == sorted(set(policy["hurdles"]))
        and set(policy["hurdles"]) <= set(RATES),
        "review explicit policy",
    )
    identity = statement["identity"]
    at = identity["cutoff"]
    issuer = identity["issuer"]
    gap = operating_gap(identity["listing"])
    check(not gap, gap)
    venue = identity["listing"]["venue"]
    security = f"{issuer}:{venue}:common"
    a = statement["accounts"]
    check(
        not statement["issues"]
        and policy["basis"] == digest([identity, a, statement["shares"]])
        and identity["security"] == f"{issuer}:{venue}:share:common"
        and all(
            statement["shares"][slot]["counts"]["state"] == "confirmed"
            and statement["shares"][slot]["counts"]["outstanding"]
            == a["periods"][slot]["values"]["shares"]
            for slot in ("annual", "prior", "current")
        ),
        "recheck financial basis",
    )
    d = policy["decision"]
    check(
        d["id"] == digest({k: v for k, v in d.items() if k != "id"})
        and d["schema"] == "intervention-1"
        and match(a.get("presentation"), d["treatment"])
        and d["review"] == "assisted"
        and d["evidence"]
        and d["exclusions"].strip()
        and d["issuer"] == issuer
        and d["security"] == security
        and d["since"] <= at <= d["through"]
        and d["parameters"]["period"] == a["balance_date"],
        "recheck assumption scope",
    )
    annual = a["periods"]["annual"]["source"]["acc"]
    company = dict(security=security, scope=dict(annual=annual))
    r = dict(issuer=issuer, cutoff=at, knowledge=dict(company=company), recovery=a, warnings=[])
    if d["treatment"] == "combined-replacement":
        combined(r, d)
    elif d["treatment"] == "net-delivery":
        from .delivery_estimate import estimate_delivery

        estimate_delivery(r, d)
    elif d["treatment"] == "vesting-proxy":
        plan_estimate(r, d)
    else:
        estimate(r, d)
    anchors = r["anchors"]
    indices = [RATES.index(rate) for rate in policy["hurdles"]]
    anchors["rows"] = [anchors["rows"][i] for i in indices]
    for label, values in anchors["sensitivity"].items():
        anchors["sensitivity"][label] = [values[i] for i in indices]
    return dict(
        schema="forward-1",
        identity=identity,
        assumptions=policy,
        currency="USD",
        purchase_eligible=False,
        **{
            k: r[k]
            for k in (
                "anchors",
                "forecast",
                "entitlement",
                "status",
                "warnings",
                "profile",
                "interim",
            )
        },
    )


class UnsupportedClaim(ValueError):
    """An explicit listing or business restriction blocks operating assumptions."""


def freeze(db, key, at, policy, *, profiles=None):
    from .financial_reader import reopen

    s = reopen(db, key, at)
    check(s["identity"]["cutoff"] == at, "review date changed")
    identity = s["identity"]
    profile = profiles.get(identity["issuer"], {}) if profiles else {}
    gap = operating_gap(identity["listing"], profile.get("classification"))
    if gap:
        raise UnsupportedClaim(gap)
    if s["accounts"].get("presentation") == "separate-retirement-1":
        raise UnsupportedClaim(
            "Statement date only. Recheck awards, financing, distributions and intervening shares."
        )
    if s["accounts"].get("share_disclosures"):
        raise UnsupportedClaim("Historical share proof only. Review financing and dilution.")
    version = "vesting-2" if s["accounts"].get("presentation") == "employee-plan" else VERSION
    return db.derive("estimate", at, [key], version, policy, lambda _: forward(s, policy))


def batch(db, accounts, options):
    from .financial_store import issue

    check(accounts["schema"] == "accounts-1", "account index")
    rows = []
    for row in accounts["rows"]:
        item = dict(row)
        rows.append(item)
        if item["status"] != "reconciled":
            continue
        key = item["financial"]
        try:
            uid, model = freeze(
                db,
                key,
                item["cutoff"],
                options["assumptions"][key],
                profiles=options.get("profiles"),
            )
            check(model["identity"]["symbol"] == row["input"], "listing")
            item.update(estimate=uid, status=model["status"])
        except UnsupportedClaim as exc:
            item.update(status="withheld", issues=[issue("unsupported", str(exc), [key])])
        except (OSError, KeyError, ValueError, TypeError, IndexError, ArithmeticError) as exc:
            code = "rights" if str(exc) == "rights" else "unsupported"
            item.update(
                status="withheld",
                issues=[issue(code, "review forward assumptions and common claim", [key])],
            )
    return dict(schema="frozen-1", rows=rows)
