"""Apply reviewed issuer files to local identities without transferring grants between listings."""

from pathlib import Path

from .annual_screen import read
from .bundles import check
from .company import bind
from .history import revision
from .onboarding import SPECIAL, exposures, investigate, listing_gap, listing_review, trace
from .refresh_watch import commit, staged
from .research_watch import shift
from .rolling import clock, refresh_session


def metrics(row):
    result = row.get("assessment", {})
    tier = result.get("pricing", {}).get("tier", "D")
    market = result.get("market", {}).get("rows", [])
    anchored = bool(result.get("anchors"))
    full = tier in ("A", "B") and anchored and len(market) == 3
    return dict(
        tier=tier,
        identified="identity" in row,
        reconciled=result.get("status") in ("reconciled", "indicative"),
        anchors=anchored,
        full=full,
        conditional=not full and any(x.get("comparison") for x in result.get("alternatives", [])),
        growth=full and market[1].get("growth") is not None,
        errors=row.get("status") == "error",
    )


def score(rows):
    counts = dict(
        requested=len(rows),
        issuers=len({r["identity"]["issuer"] for r in rows if "identity" in r}),
        tiers=dict.fromkeys("ABCD", 0),
    )
    for row in rows:
        fields = metrics(row)
        counts["tiers"][fields.pop("tier")] += 1
        for name, value in fields.items():
            counts[name] = counts.get(name, 0) + int(value)
    return counts


def assess(row, cfg, rev):
    route = row.get("review", {}).get("classification", {}).get("route")
    classification = row.get("review", {}).get("classification", {})
    basis = dict(row.get("identity", {}))
    if "ordinary_per_receipt" in classification:
        basis["ordinary_per_receipt"] = classification["ordinary_per_receipt"]
    if basis:
        row["listing_gap"] = listing_gap(basis)
    listing = listing_review(row)
    if listing:
        row["listing_review"] = listing
        checks = listing["questions"]
        if "identity" in row and not row.get("listing_gap"):
            for problem in ("conversion", "class", "policy", "FX"):
                # An unverified domestic currency lead requests a check. It cannot
                # replace a reviewed USD basis or authorize a price.
                if (
                    problem == "FX"
                    and listing["quote_lead"] == "USD candidate"
                    and listing["basis_lead"] == "US GAAP / USD"
                ):
                    continue
                if problem in checks:
                    row["listing_gap"] = checks[problem]
                    break
    if route in SPECIAL:
        row.update(status="withheld", gap=" ".join(SPECIAL[route]), overlap_check=True)
        return False
    if "identity" not in row:
        return False
    if row.get("listing_gap"):
        row.update(status="withheld", gap=row["listing_gap"])
        return False
    item = row["identity"]
    issuer = item["issuer"]
    at = row["cutoff"]
    row.update(
        status="partial",
        gap="Stage dated filings, common equity and share rolls and a reviewed company profile.",
    )
    if not cfg or issuer not in cfg["issuers"]:
        return False
    row["gap"] = "Verify the assisted profile, share class, filing scope and dated alias."
    d = bind(cfg, issuer, at)
    check(
        item["instrument"] == "share"
        and item["claim"] == "common"
        and item["venue"] in ("Nasdaq", "NYSE")
        and d["security"] == issuer + ":" + item["venue"] + ":common"
        and d["alias"]["symbol"] in [v.upper() for v in item["aliases"]]
        and d["review"] == "assisted",
        "incompatible profile",
    )
    # A refresh may replace a receipt for this session, never advance a fixed cutoff.
    scoped = dict(
        cfg, issuers={issuer: cfg["issuers"][issuer]}, rolling={"start": at, "through": at}
    )
    result, hit = refresh_session(staged(scoped), issuer, at, rev)
    timing = clock(result)
    if timing.get("selected") != timing.get("statement"):
        row.update(status="stale", gap=timing["status"], timing=timing)
        return False
    row["timing"] = timing
    audit = trace(result)
    row.update(status=result["status"], assessment=result, decisions=audit)
    if "market" in result:
        row.pop("gap")
    else:
        row["gap"] = result.get("price_gap") if "anchors" in result else None
        row["gap"] = (
            row["gap"] or " ".join(result["warnings"]) or "Review eligibility and dated evidence."
        )
    return hit


def study(rows, config, dates):
    rev = revision()
    records = {}
    if config.get("intake"):
        for r in read(Path(config["intake"]))["rows"]:
            key = r["input"].upper()
            check(key not in records, "duplicate intake")
            records[key] = r
    hits = 0
    previous = {}
    screens = {}
    if "screen" in config:
        from .statement_leads import attach

        try:
            screen = read(config["screen"])
        except (ValueError, TypeError, OSError):
            screen = {}
    catalog = {}
    if "catalog" in config:
        from .filing_leads import lookup

        try:
            options = read(config["catalog"])
        except (ValueError, TypeError, OSError):
            options = {}
    for row in rows:
        key = row["input"].upper()
        old = previous.get(key)
        previous[key] = row
        if key in records:
            row["review"] = records[key]
        if (
            "capital" in config
            and row.get("review", {}).get("classification", {}).get("route") == "bank"
        ):
            from .capital_review import review_capital

            try:
                row["capital_review"] = review_capital(config["capital"], row)
            except (KeyError, OSError, TypeError, ValueError, ArithmeticError, AttributeError):
                row["capital_gap"] = (
                    "Verify the dated capital review, regulator identifiers, Table 1 and original disclosures."
                )
        if "screen" in config:
            try:
                attach(screen, screens, row)
            except (ValueError, TypeError, KeyError, OSError, AttributeError, ArithmeticError):
                row["screen_gap"] = "Check the secondary observations and immutable index."
        if "catalog" in config:
            try:
                lookup(options, catalog, row)
            except (ValueError, TypeError, KeyError, OSError, AttributeError):
                row["catalog_gap"] = (
                    "Check the private filing index pointer, digest and issuer key."
                )
        try:
            issuer = row.get("identity", {}).get("issuer")
            path = config.get("profiles", {}).get(issuer)
            hits += int(assess(row, read(path) if path else {}, rev))
            result = row.get("assessment", {})
            if old and "assessment" in old and result and old["identity"]["issuer"] == issuer:
                row["change"] = shift(old["assessment"], result)
        except ValueError:
            row.setdefault("gap", "Verify identity, source and profile dates.")
        except ArithmeticError:
            row.update(status="error", gap="Check the calculation inputs.")
        except (KeyError, TypeError, OSError, AttributeError, IndexError):
            row.update(status="error", gap="Repair the private research file and rerun.")
    exposures(rows)
    for row in rows:
        row["onboarding"] = investigate(row)
    return dict(
        schema="local-study-1",
        revision=rev,
        dates=dates,
        rows=rows,
        coverage={d: score([r for r in rows if r["cutoff"] == d]) for d in dates},
        purchase_eligible=False,
    ), hits


def save(root, report, page):
    from .assessment import load

    pointer = root / "current"
    if pointer.exists():
        previous = load(root, "runs", pointer.read_text(encoding="utf8"))
        check(previous.get("schema") == report["schema"], "use separate output folders")
    return commit(root, report, page)
