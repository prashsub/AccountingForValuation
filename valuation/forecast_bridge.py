"""Build dated common inputs from a pinned analyst thesis and reverified statements."""

import re
from datetime import datetime
from decimal import Context, localcontext
from decimal import Decimal as D

from .annual_notes import primary_xml, text
from .bundles import check
from .common_book import registered
from .coverage import pinned
from .edgar import available
from .filing_history import FilingGap, amendments, window
from .forecast import dated_stub, scenarios
from .history import digest
from .inline_inventory import IX, X, contexts, units
from .observations import amount
from .quarter_roles import day_label, number, primary, rows, unique


def distribution(tree, end, cutoff):
    table = unique(
        tree, "declaration date record date payment date dividend per share amount fiscal year"
    )
    header, scale, tr, *_ = rows(table)
    check("(in millions)" in text(scale) and text(header[11]) == "dividend per share", "note units")
    dates = [datetime.strptime(text(tr[k]), "%B %d, %Y").date().isoformat() for k in (0, 3, 7)]
    days = dated_stub(end, cutoff, *dates)
    statement = f"the dividend declared on {text(tr[0])} was included in other current liabilities as of {day_label(end)}."
    check(statement in text(tree) and text(tr[10]) == text(tr[14]) == "$", "unverified liability")
    check(D(text(tr[11])) > 0 and number(text(tr[15]), "") > 0, "entitlement")
    return dict(
        role=digest(text(table)),
        dates=dates,
        days=days,
        per_share=text(tr[11]),
        note=number(text(tr[15]), ""),
    )


def shares(tree, issuer, end, available_day):
    (n,) = [
        n
        for n in tree.iter(IX + "nonFraction")
        if n.get("name") == "dei:EntityCommonStockSharesOutstanding"
    ]
    c = contexts(tree)[n.get("contextRef")]
    check(
        c["entity"] == issuer
        and c["scheme"] == "http://www.sec.gov/CIK"
        and c["scope"] == "undimensioned"
        and end < c["instant"] < available_day
        and n.get("decimals") == "0"
        and n.get("scale", "0") == "0"
        and not n.get("sign")
        and n.get("id")
        and units(tree)[n.get("unitRef")] == [(X + "unit", X + "shares")]
        and re.fullmatch(r"[0-9]{1,3}(?:,[0-9]{3})+", text(n)),
        "interim shares",
    )
    return dict(date=c["instant"], locator=n.get("id"), shares=int(text(n).replace(",", "")))


def events(sub, end, cutoff):
    if not hasattr(sub, "sha"):
        raise FilingGap("Require original submissions with verified history.")
    covered = window(sub, str(sub.get("cik", "")).zfill(10), end, cutoff, sub.sha)
    return selected_events(covered, end)


def selected_events(covered, end):
    records = []
    for acc, row in covered.rows.items():
        form = row["form"]
        if form.startswith(("8-K", "424", "FWP", "S-3", "S-1", "10-")):
            day = available(row["filingDate"], row["acceptanceDateTime"])
            if day > end:
                records.append(
                    dict(
                        form=form, day=day, acc=acc, items=row["items"], name=row["primaryDocument"]
                    )
                )
    return records


def evidence(doc, claim, q, info, annual, path, exports):
    check(
        claim["opening"] and claim["closing"] and q["issuer"] and q["equity"],
        "common or interim evidence",
    )
    ident = claim["snapshot"]["identity"]
    issuer, cutoff, period = ident["issuer"], ident["cutoff"], q["period"]
    meta = info["interim"]["quarter"]
    _, tree, item, _ = primary(path, issuer, exports, meta["acc"], cutoff)
    check(
        item == q["roles"]["source"] and meta["end"] == period and meta["available"] <= cutoff,
        "wrong quarter",
    )
    cover = registered(tree, doc)
    original = claim["snapshot"]["evidence"]["cover"]
    check(cover["title"].replace(" ", "") == original["title"].replace(" ", ""), "common identity")
    equity = q["equity"]
    check(
        sum(c["opening"] for c in equity["components"].values()) == int(claim["closing"]),
        "interim opening",
    )
    awards = unique(primary_xml(annual), "stock awards nonvested balance, beginning of year")
    check(
        "nonvested balance, end of year" in text(awards)
        and "anti-dilutive stock-based awards excluded from the calculations of diluted eps were immaterial"
        in text(tree),
        "review awards",
    )
    rights = amendments(claim["snapshot"], claim["review"], exports, cutoff)
    _, sub, ids = exports[issuer]
    covered = window(sub, issuer, period, cutoff, ids[1])
    filings = selected_events(covered, period)
    check(
        [e["acc"] for e in filings if e["form"].startswith("10-")] == [meta["acc"]],
        "intervening financials",
    )
    return dict(
        claim=claim["id"],
        quarter=q["id"],
        identity=ident,
        cover=cover,
        award_role=digest(text(awards)),
        stock=shares(tree, issuer, period, meta["available"]),
        distribution=distribution(tree, period, cutoff),
        period=period,
        declared=equity["declared"],
        paid=equity["paid"],
        events=filings,
        filing_coverage=covered.proof,
        rights_coverage=rights,
    )


def interim(review, snapshot, folder=None, exports=None):
    from .event_evidence import require, review_events

    check(
        review["resolution"] == "same-common" and review["evidence"] == digest(snapshot),
        "unreviewed changes",
    )
    for k in (
        "class_scope",
        "awards",
        "events",
        "financing",
        "persistence",
        "distributions",
        "reinvestment",
        "uncertainty",
    ):
        check(isinstance(review[k], str) and review[k].strip(), "incomplete judgment")
    if review["policy"]["stub"] == "reporting-anchor":
        return None
    require(
        review.get("event_review"),
        "unverified interim terms. Supply dated approval, incorporated plan and financing terms.",
    )
    return review_events(snapshot, review, folder, exports)


def value(snapshot, claim, q, ownership, path, exports=None, annual_raw=None, quarter_path=None):
    from .event_evidence import EventGap

    check(
        claim["closing"]
        and claim["id"] == snapshot["claim"]
        and q["id"] == snapshot["quarter"]
        and ownership["id"] == snapshot["identity"]["parent"],
        "wrong snapshot",
    )
    review = pinned(path)[digest(snapshot)]
    effects = interim(review, snapshot, path.parent, exports)
    annual = ownership["equity"]
    shares = ownership["shares"]
    capital = claim["snapshot"]["evidence"]["roll"]["components"][
        "CommonStocksIncludingAdditionalPaidInCapital"
    ]

    def v(name):
        return int(annual[name]["value"])

    current, prior = q["issuer"]["values"]
    with localcontext(Context(prec=50)):
        cost = D(v("buybacks")) / D(shares["repurchased_shares"]["value"])
    inputs = dict(
        annual=v("net"),
        declared=-v("dividends"),
        proceeds=v("issues"),
        credit=int(capital[3]["value"]),
        other=int(capital[4]["value"]),
        unit_cost=amount(cost),
        issued=int(shares["issued_shares"]["value"]),
        stock=q["equity"]["closing_shares"],
        cover=snapshot["stock"]["shares"],
        book=q["equity"]["reported"],
        days=snapshot["distribution"]["days"],
        current_adjustment=current[1],
        prior_adjustment=prior[1],
        current_core=current[2],
        prior_core=prior[2],
        trailing=q["common"],
        adjusted=q["adjustment"]["sensitivity"] if q["adjustment"] else None,
    )
    if review["policy"]["stub"] == "reporting-anchor":
        inputs.pop("days")
        inputs["cover"] = inputs["stock"]
        return dict(
            snapshot=snapshot,
            review=review,
            forward=scenarios(inputs, review["policy"]),
            model=None,
            status="retrospective",
        )
    if effects and review.get("economics"):
        from .common_forecast import run
        from .purchase import VALUES
        from .quarter_roles import primary
        from .settlement import settlement

        identity = snapshot["identity"]
        cutoff = identity["cutoff"]
        _, tree, item, _ = primary(
            quarter_path, identity["issuer"], exports, q["roles"]["source"]["accession"], cutoff
        )
        check(item == q["roles"]["source"], "changed quarter")
        with localcontext(Context(prec=50)):
            awards = settlement(
                annual_raw,
                tree,
                snapshot,
                inputs,
                effects["plan"],
                review["policy"]["years"],
                -int(shares["repurchased_shares"]["value"]),
                -v("buybacks"),
            )
        forward = run(inputs, review["policy"], review["economics"], effects, awards, cutoff)
        reversal = None
        if review["policy"]["investment"] == "strip":
            # Re-run only the persistence election before opening the market evidence.
            try:
                alternative = run(
                    inputs,
                    dict(review["policy"], investment="retain"),
                    review["economics"],
                    effects,
                    awards,
                    cutoff,
                )
                reversal = dict(
                    election="retain",
                    id=alternative["id"],
                    **{k: alternative["paths"][k]["value"] for k in VALUES},
                )
            except (ValueError, ArithmeticError):
                reversal = None
        model = dict(
            method="residual-equity",
            session=cutoff,
            security=identity["security"],
            claim="common",
            split=identity["split"],
            currency=identity["currency"],
            basis="raw",
            source=digest([snapshot, effects["sources"]]),
            judgments=digest([claim["review"]["id"], review]),
            forecast=forward["id"],
            assumptions=digest([review["policy"], review["economics"]]),
            supported=True,
            available=True,
            unresolved=False,
            **{k: forward["paths"][k]["value"] for k in VALUES},
        )
        return dict(
            snapshot=snapshot,
            review=review,
            forward=forward,
            model=model,
            status="conditional",
            reversal=reversal,
            effects=effects,
        )
    if effects:
        return dict(
            snapshot=snapshot,
            review=review,
            forward=scenarios(inputs, review["policy"]),
            model=None,
            status="experiment",
            effects=effects,
            recovery="Reconcile withholding and net share replacement separately before screening.",
        )
    raise EventGap("Require verified interim effects for a dated model.")
