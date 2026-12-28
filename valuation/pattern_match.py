"""Propose one balance presentation from independently checked, dated mappings."""

from datetime import date

from .financial_store import day, require
from .history import digest
from .statement_election import TEMPORARY, collect, exact, tied

OPERATION = "positive-mezzanine-1"
TAGS = {
    "assets": "Assets",
    "balance_total": "LiabilitiesAndStockholdersEquity",
    "liabilities": "Liabilities",
    "total": "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest",
    "redeemable": TEMPORARY,
}
ERRORS = (ValueError, KeyError, TypeError, ArithmeticError, OSError, IndexError, AttributeError)


def context(db, financial, at, slot, *, industry=None):
    """Capture scope from the actual snapshot, never a symbol or supplied amount."""
    record = db.get(financial, at)
    require(record["kind"] == "financial", "financial snapshot")
    s = record["data"]["value"]
    ident = s["identity"]
    issuer = ident["issuer"]
    security = ident["security"]
    require(
        ident["cutoff"] == at
        and security.startswith(issuer + ":")
        and security.split(":")[-2] == "share",
        "dated claim",
    )
    mapping = s["mapping_ids"][slot]
    observation = s["observations"][slot]
    link = db.get(mapping, at)
    require(link["kind"] == "mapping" and observation in link["parents"], "mapping lineage")
    m = link["data"]["value"]
    src = m["source"]
    days = (date.fromisoformat(src["end"]) - date.fromisoformat(m["start"])).days + 1
    return dict(
        financial=financial,
        at=at,
        issuer=issuer,
        security=security,
        share_class=security.split(":")[-1],
        slot=slot,
        industry=industry,
        mapping=mapping,
        observation=observation,
        basis=link["version"],
        start=m["start"],
        end=src["end"],
        days=days,
        available=src["available"],
        span=m["span"],
        form=src["form"],
        accession=src["acc"],
        amended=src["form"].endswith("/A")
        or any("amendment" in x["scope"].lower() for x in s["issues"]),
    )


def check_original(db, ctx):
    """Recompute a consolidated line only. Never resolve class ownership here."""
    current = context(db, ctx["financial"], ctx["at"], ctx["slot"], industry=ctx["industry"])
    require(current == ctx, "stale context")
    require(not ctx["amended"], "amendment review")
    require(ctx["end"] <= day(ctx["available"]) <= day(ctx["at"]), "availability")
    require(
        ctx["basis"] == "gaap-primary-4"
        and ctx["form"] == "10-Q"
        and ctx["span"] == "ytd"
        and ctx["days"] > 0,  # instant balances only, period bounds from selected filing
        "fiscal or mapping scope",
    )
    m = db.get(ctx["mapping"], ctx["at"])["data"]["value"]
    original = db.get(ctx["observation"], ctx["at"])
    require(original["kind"] == "observation", "observation")
    points = collect(original["data"]["value"], ctx["issuer"], m, set(TAGS.values()), True)
    for field, tag in TAGS.items():
        amount = exact(points.get(tag), tag)
        if field != "redeemable":
            require(amount == m["reported"][field], "reported basis")
    amounts = tied("mezzanine", points, m["reported"])
    return dict(values=amounts, citations=points, source=ctx["observation"])


def choose(log):
    passing = [x["rule"] for x in log if not x["reasons"]]
    return dict(
        selected=passing[0] if len(passing) == 1 else None,
        log=log,
        disposition="overlap" if len(passing) > 1 else "candidate" if passing else "abstain",
    )


def match(repo, candidates, ctx, *, latest, cutoff):
    """latest is the caller's freshly selected mapping for this claim, period and cutoff."""
    log = []
    heads = set(repo.heads())
    for uid in candidates:
        reasons = []
        try:
            require(uid in heads, "superseded")
            note = repo.get(uid, cutoff)["note"]
            spec = note["detail"]
            require(note["kind"] == "pattern" and spec["operation"] == OPERATION, "pattern only")
            require(
                note["review"] in {"candidate", "validated", "transfer-tested", "approved"},
                "inactive",
            )
            require(
                note["since"] <= ctx["at"] <= note["through"] and day(ctx["at"]) <= day(cutoff),
                "effective dates",
            )
            require(latest == ctx["mapping"], "stale mapping")
            scope = spec["scope"]
            require(scope in {"issuer", "industry", "shared"}, "scope")
            if scope == "issuer":
                require(
                    note["issuer"] == ctx["issuer"] and spec["security"] == ctx["security"],
                    "issuer scope",
                )
            if scope == "industry":
                require(ctx["industry"] and spec["industry"] == ctx["industry"], "industry scope")
            require(
                ctx["share_class"]
                and ctx["share_class"] in spec["classes"]
                and isinstance(spec["classes"], list),
                "class scope",
            )
            check_original(repo.db, ctx)
        except ERRORS as exc:
            reasons.append(str(exc) if isinstance(exc, ValueError) else "incomplete evidence")
        log.append(
            dict(
                rule=uid,
                context=digest(ctx),
                reasons=reasons,
                checks="consolidated US GAAP, instant USD, dated positive temporary balance"
                if not reasons
                else None,
            )
        )
    return choose(log)
