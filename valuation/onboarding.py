"""Read-only evidence notes. Intake leads cannot establish accounting facts."""

SPECIAL = {
    "bank": [
        "Bridge consolidated equity to common after preferred claims and noncontrolling interests.",
        "Reconcile regulatory capital, deductions and risk-weighted assets. Verify payout restrictions.",
        "Funding and deposits are operating inputs. Do not apply the industrial net-debt bridge.",
    ],
    "holding / look-through": [
        "Separate parent obligations, minority claims and distributable subsidiary profits.",
        "Tie ownership percentages and cross-holdings to dated consolidated investments.",
        "Never add a consolidated stake and its underlying business twice.",
    ],
}


def investigate(row):
    review = row.get("review", {})
    lead = review.get("classification", {})
    result = row.get("assessment", {})
    note = dict(
        route=lead.get("route", "unclassified"),
        sources=review.get("sources", []),
        risk=lead.get("basis", "Verify business model and competing claims."),
        affected="Common earnings, forward book and residual growth",
        next=review.get("blocker") or row.get("gap") or "Recheck at the next filing.",
    )
    if note["route"] in SPECIAL:
        note.update(
            tests=SPECIAL[note["route"]],
            affected="Capital available to common and sustainable payout",
            next=row.get("gap") or "Review dated ownership and regulatory restrictions.",
        )
    if note["route"] == "operating review":
        note["tests"] = [
            "Bridge annual plus current interim less same prior span. Check week counts and revisions.",
            "Separate tax, restructuring and financing changes. Retain losses unless reversal is supported.",
            "Tie stock compensation, proceeds and buybacks to period-end common shares. Check dilution separately.",
            "Compare reinvestment, acquisitions and intangible spending with incremental returns through the cycle.",
        ]
    statement = result.get("statement", {})
    if statement and result.get("forecast") and "anchors" in result:
        forecast = result["forecast"]
        reported = statement["reported"]
        note.update(
            reported=reported,
            units=statement["units"],
            source=statement["url"],
            normalized=forecast["normalized"],
            forward=forecast["earnings"],
            rationale=result["anchors"]["policy"]["reason"],
            next="Test persistence against the next interim and check dilution and spending.",
            dilution_vs_basic=reported["diluted"] - reported["basic"],
            warning="Weighted dilution is not the change in period-end shares.",
        )
        years = result.get("challenge", {}).get("years", [])
        if len(years) > 1:
            note["capital"] = [
                {
                    k: y[k]
                    for k in (
                        "start",
                        "end",
                        "acc",
                        "capex",
                        "intensity",
                        "goodwill_added",
                        "net_cash",
                        "roe",
                    )
                }
                for y in years[-2:]
            ]
    return note


def trace(result):
    """Carry existing versioned decisions without turning rejected candidates into rules."""
    from .bundles import check
    from .history import digest

    company = result.get("knowledge", {}).get("company")
    if not company:
        return None
    check(company.get("review") == "assisted", "review required")
    actions = company.get("actions", {})
    applied = []
    for name, action in sorted(actions.get("applied", {}).items()):
        check(
            action["id"] in company["interventions"]
            and digest({k: v for k, v in action.items() if k != "id"}) == action["id"]
            and action["since"] <= result["cutoff"] <= action["through"]
            and action["review"] == "assisted"
            and action["treatment"] == name
            and action["security"] == company["security"],
            "revalidate decision",
        )
        applied.append(action)
    return dict(
        version=company["version"],
        scope=company["scope"],
        source=result["knowledge"]["vintage"],
        applied=applied,
        rejected=actions.get("rejected", []),
        rollback="Restore the prior reviewed file and receipts in a separate output folder. Recheck the original snapshot.",
    )


def listing_gap(item):
    """Only the existing domestic common basis has a verified economic bridge."""
    if item.get("instrument") != "share" or "ordinary_per_receipt" in item:
        return "Reconcile dated depositary agreement, ratio, underlying shares, fees and changes."
    if item.get("claim") != "common" or item.get("venue") not in ("Nasdaq", "NYSE"):
        return (
            "Confirm equivalent dividend, voting and liquidation rights and the listing calendar."
        )
    if any(k in item and item[k] != "USD" for k in ("reporting_currency", "trading_currency")):
        return "Verify currencies, unit scale and contemporaneous FX. No parity assumed."
    if "standard" in item and item["standard"] != "US-GAAP":
        return "Reconcile reporting standard and policy differences."
    return None


def exposures(rows):
    """Link exposures for review only. Economic aggregation is deliberately unavailable."""
    by_exposure = {}
    for row in rows:
        item = row.get("identity", {})
        groups = {item.get("issuer"), *row.get("review", {}).get("exposures", [])} - {None, ""}
        for group in groups:
            by_exposure.setdefault((row["cutoff"], group), []).append(row["input"])
    for row in rows:
        row["related"] = sorted(
            {
                s
                for (at, _), members in by_exposure.items()
                if at == row["cutoff"] and row["input"] in members
                for s in members
                if s != row["input"]
            }
        )


def listing_review(row):
    """Route private research leads to checks. Never certify a claim from intake text."""
    review = row.get("review", {})
    lead = review.get("classification", {})
    item = row.get("identity", {})
    claim = lead.get("claim")
    ratio = lead.get("ordinary_per_receipt", item.get("ordinary_per_receipt"))
    basis = lead.get("basis")
    quote = review.get("quote_currency")
    questions = {}
    if not item or row.get("catalog", {}).get("venue_conflict"):
        questions["calendar"] = (
            "Confirm the dated exchange, symbol changes, local session and corporate actions."
        )
    if claim == "depositary receipt" or ratio is not None or item.get("instrument") == "receipt":
        questions["conversion"] = (
            "Verify the effective agreement, ordinary shares per receipt, underlying count, fees, splits and distribution rights."
        )
    if (claim and claim not in ("common candidate", "common")) or (
        item and item.get("claim") != "common"
    ):
        questions["class"] = (
            "Tie voting, conversion, dividend and liquidation rights to the actual class and period-end count."
        )
    if (basis and basis != "US GAAP / USD") or item.get("standard", "US-GAAP") != "US-GAAP":
        questions["policy"] = (
            "Verify reporting standard, consolidation scope and accounting policy differences."
        )
    if (
        "conversion" in questions
        or (quote and quote != "USD")
        or (basis and not basis.endswith(" / USD"))
        or any(item.get(k, "USD") != "USD" for k in ("reporting_currency", "trading_currency"))
    ):
        questions["FX"] = (
            "Check reported and traded units, currency and dated FX source, time and direction. Never assume parity."
        )
    if questions:
        return dict(
            claim_lead=claim,
            ratio_lead=ratio,
            basis_lead=basis,
            quote_lead=quote,
            questions=questions,
        )


def operating_gap(listing, classification=None):
    """Known restrictions veto ordinary modeling. A lead can never authorize it."""
    problem = listing_gap(listing)
    if problem:
        return problem
    for lead in (listing.get("classification", {}), classification):
        if lead is None:
            continue
        if not isinstance(lead, dict):
            return "Verify the dated business classification and common claim."
        route = lead.get("route")
        if not isinstance(route, (str, type(None))):
            return "Verify the business model and ownership structure."
        if route in SPECIAL:
            return " ".join(SPECIAL[route])
        if route and route != "operating review":
            return "Verify the business model before using operating-company assumptions."
        details = listing_review(dict(identity=listing, review=dict(classification=lead)))
        if details:
            for category in ("conversion", "class", "policy", "FX"):
                if category in details["questions"]:
                    return details["questions"][category]
    return None
