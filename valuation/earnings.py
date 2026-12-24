"""Offline earnings evidence and optional common equity research. No trade execution."""

import argparse
import hashlib
import re
from datetime import date
from decimal import (
    ROUND_HALF_EVEN,
    Context,
    DivisionByZero,
    InvalidOperation,
    Overflow,
    localcontext,
)
from decimal import Decimal as D
from functools import wraps
from pathlib import Path

from . import entry_report
from .annual_adapter import adapt, recheck
from .annual_feed import release
from .assessment import load, store
from .bundles import check
from .context_evidence import validate_chain
from .coverage import index, pinned
from .history import digest, revision
from .inline_inventory import READER, address, key, member
from .purchase import evaluate
from .purchase import lines as screen_lines
from .report import h, table
from .review import parse

POLICY = "annual-repeat-1"
ASSUMPTION = (
    "Repeat annual common earnings once as next year's level, then hold flat. "
    "Fixed ending shares, no new dilution, full net payout and no other book movements. "
    "Investment gains, taxes and future awards can change earnings. No sustainability estimate."
)
COMPONENTS = (
    "CommonStocksIncludingAdditionalPaidInCapital",
    "RetainedEarningsAccumulatedDeficit",
    "AccumulatedOtherComprehensiveIncomeLossNetOfTax",
)


def isolated(function):
    """Keep historical 28-digit divisions and formatting independent of the caller."""

    @wraps(function)
    def run(*args, **kwargs):
        with localcontext(
            Context(
                prec=28,
                rounding=ROUND_HALF_EVEN,
                Emin=-999999,
                Emax=999999,
                capitals=1,
                clamp=0,
                traps=[InvalidOperation, DivisionByZero, Overflow],
            )
        ):
            return function(*args, **kwargs)

    return run


def rates(values):
    from .observations import LIMIT, exact_amounts

    with exact_amounts() as ctx:
        ctx.capitals = 1
        result = []
        for value in values:
            check(
                isinstance(value, (str, D, int)) and not isinstance(value, bool),
                "use a decimal equity rate",
            )
            try:
                r = D(value)
            except InvalidOperation as exc:
                raise ValueError("invalid equity rate") from exc
            check(
                r.is_finite()
                and r > 0
                and len(r.as_tuple().digits) <= LIMIT
                and -LIMIT <= r.as_tuple().exponent <= LIMIT
                and r.adjusted() <= LIMIT,
                "unsupported equity rate",
            )
            result.append(str(r.normalize()))
        check(result and len(set(result)) == len(result), "supply distinct positive equity rates")
        return result


@isolated
def repeat(earnings, closing, hurdles):
    from .observations import exact_amounts

    check(closing > 0 and earnings > 0, "positive earnings and ending shares required")
    with exact_amounts():
        denominators = {r: closing * D(r) for r in rates(hurdles)}
    return {r: str(earnings / divisor) for r, divisor in denominators.items()}


def restore(doc, entry, base, inventory, reviews, *, statements_only=False):
    """Rebuild against the separately pinned row, reviewed rights and inventory."""
    validate_chain(entry)
    proof = doc["normalization"]["proof"]
    source = key(entry)
    link = parse((inventory / address(entry)).read_text(encoding="utf8"))
    check(
        source == link["source"] == proof["source"]
        and link["reader"] == proof["reader"] == READER
        and link["accessions"] == entry["accessions"],
        "source link",
    )
    (report,) = entry["chain"]
    (uid,) = link["inventories"]
    check(
        re.fullmatch("[0-9a-f]{64}", uid) and uid == proof["reports"][0]["inventory"], "inventory"
    )
    blob = (inventory / (uid + ".json")).read_bytes()
    check(hashlib.sha256(blob).hexdigest() == uid, "inventory hash")
    data = parse(blob.decode())
    raw = member(base, report["files"][report["primary"]])
    cutoff = entry["cutoff"]
    check(
        data["accession"] == doc["accession"] == report["acc"] and release(doc) <= cutoff,
        "availability",
    )
    check(
        entry["cik"] == doc["issuer"] and cutoff == doc["valid_from"] == doc["valid_until"], "scope"
    )
    if not statements_only or doc["normalization"]["review"]:
        recheck(doc, cutoff)
    restored, ledger = adapt(entry, proof, data, reviews.get(source), primary=raw, with_ledger=True)
    check(restored == doc, "restage")
    return ledger, raw


def component_tie(ledger):
    parts = [ledger.read(k, stock=ledger.end) for k in COMPONENTS]
    book = ledger.fields.get("book")
    if not book or not all(parts):
        return None
    return dict(
        components=[str(x.value) for x in parts],
        ordinals=[list(x.ids) for x in parts],
        reported=str(book.value),
        residual=str(sum(x.value for x in parts) - book.value),
    )


def history(doc, ledger):
    a = doc["normalization"]
    role = a["basic_role"]
    check(role and role == ledger.basic_role and role["claim"] == "common", "basic presentation")
    rows = role["roles"]
    f = ledger.fields
    for k, label in (("income", "numerator"), ("basic", "basic"), ("diluted", "diluted")):
        check(
            rows[label]["ordinal"] in f[k].ids and D(rows[label]["row"]["value"]) == f[k].value,
            "role",
        )
    earnings = f["income"].value
    weighted = f["basic"].value
    eps = rows["basic_eps"]["row"]
    digits = int(eps["decimals"])
    check(
        0 < weighted <= f["diluted"].value
        and (earnings / weighted).quantize(D(1).scaleb(-digits)) == D(eps["value"]),
        "EPS tie",
    )
    allocation = rows.get("allocation")
    if allocation:
        check(a["residuals"]["participation"] == "0", "participating allocation")
    else:
        check(a["residuals"]["common_income"] == "0", "attribution")
    return dict(
        start=doc["start"],
        end=doc["end"],
        available=release(doc),
        observed=doc["observed"],
        accession=doc["accession"],
        source=a["proof"]["source"],
        role=role["id"],
        days=(date.fromisoformat(doc["valid_from"]) - date.fromisoformat(doc["end"])).days,
        common=str(earnings),
        gross=str(f["net"].value),
        weighted=str(weighted),
        diluted=str(f["diluted"].value),
        basic_eps=format(D(eps["value"]), f".{digits}f"),
        allocation=allocation["row"]["value"] if allocation else None,
        locators={k: [v["row"]["locator"], v["row"]["decimals"]] for k, v in rows.items()},
        component_tie=component_tie(ledger),
        assisted=True,
    )


def reference(doc, ledger, hist, hurdles, code):
    a = doc["normalization"]
    check(hist["allocation"] is None and "common_income" not in a["issues"], "participation")
    check(not (set(a["issues"]) - {"note_less_declared", "payable"}), "unresolved evidence")
    check(
        all(
            a["residuals"].get(k) == "0"
            for k in ("reported_counts", "reported_equity", "comprehensive", "common_income")
        ),
        "roll",
    )
    check(not hist["component_tie"] or D(hist["component_tie"]["residual"]) == 0, "equity")
    shares = ledger.fields["shares"]
    check(shares.value > 0 and ledger.fields["opening_shares"].value > 0, "denominator")
    result = dict(
        policy=POLICY,
        code=code,
        scope=a["scope_id"],
        basis="raw",
        currency="USD",
        closing=str(shares.value),
        ordinals=list(shares.ids),
        assumption=ASSUMPTION,
        values=repeat(D(hist["common"]), shares.value, hurdles),
    )
    return dict(result, id=digest(result))


def reverse(close, hurdles):
    from .observations import exact_amounts

    with exact_amounts() as ctx:
        ctx.capitals = 1
        p = D(close)
        check(p.is_finite() and p > 0, "positive raw close required")
        result = {}
        for rate in rates(hurdles):
            eps = p * D(rate)
            check(eps / D(rate) == p, "repricing")
            result[rate] = str(eps)
        return result


def permitted_market(feed, market):
    if (
        market is None
        or feed.get("metrics_allowed") is not True
        or feed.get("price_allowed") is not True
    ):
        return {}
    try:
        return index(pinned(market))
    except (ValueError, TypeError, KeyError, OSError):
        return {}


def resolved_close(entry, markets, market):
    from .market_observations import TERMS, join, resolve

    symbol, issuer, session = entry["symbol"], entry["cik"], entry["cutoff"]
    try:
        item = markets[symbol, session]
        check(item["local_only"] is True and item["terms"] == TERMS, "local terms")
        q = join([item], symbol, issuer, "common", session, "raw")
        if not q:
            return None
        proof = load(market.parent.parent, "market_sources", item["source"])
        check(q == resolve(proof), "evidence changed")
        instrument = proof["instrument"]
        return dict(
            session=session,
            source=item["source"],
            security_id=issuer + ":" + instrument["exchange"] + ":common",
            last_split=instrument["last_split"],
            observed=q["observed"],
            basis="raw",
            currency="USD",
            close=q["close"],
        )
    except (KeyError, ValueError, TypeError, OSError, ArithmeticError, AttributeError):
        return None


def questions(entry, markets, market, hurdles):
    evidence = resolved_close(entry, markets, market)
    if not evidence:
        return None, None
    close = evidence.pop("close")
    quote = dict(
        session=evidence["session"],
        source=evidence["source"],
        claim="common",
        security=evidence["security_id"],
        currency=evidence["currency"],
        basis=evidence["basis"],
        split=evidence["last_split"],
        permitted=True,
        available=True,
        close=close,
    )
    try:
        return dict(evidence, version="required-eps-1", required=reverse(close, hurdles)), quote
    except (ArithmeticError, ValueError, TypeError):
        return None, quote


def price_question(entry, markets, market, hurdles):
    return questions(entry, markets, market, hurdles)[0]


@isolated
def research(
    feed,
    manifest,
    inventory,
    reviews,
    hurdles,
    market=None,
    operating=None,
    exports=None,
    margin=None,
    claims=None,
    primary=None,
    thesis=None,
    trial=False,
    attribute_change=False,
    challenge_economics=False,
    measure_fields=False,
    statements=None,
    portable=False,
    blockers=False,
    annual_anchors=False,
    residual_growth=False,
    fiscal_thesis=None,
    annual_provider=None,
):
    check(
        fiscal_thesis is None or annual_anchors,
        "Require unpriced annual anchors for a fiscal thesis.",
    )
    challenge_economics = challenge_economics or residual_growth
    check(
        not annual_anchors or (portable and market is None),
        "Use the annual control without prices.",
    )
    hurdles = rates(hurdles)
    check(
        feed.get("synthetic") is False and feed.get("schema") == "annual-feed-1",
        "actual staged evidence required",
    )
    docs = index([dict(d, cutoff=d["valid_from"]) for d in feed["filings"]])
    sources = index(pinned(manifest))
    check(docs.keys() <= sources.keys(), "unexpected record")
    measuring = measure_fields or statements or portable
    prepared = {}
    seal = None
    if statements and feed.get("metrics_allowed") is True:
        from .statement_comparison import verified_export

        seal = verified_export(statements, manifest, sources)
    if annual_provider is not None:
        from .annual_provider import authorize, consume

        check(
            annual_anchors and not statements and docs.keys() == sources.keys(),
            "Use an unpriced annual run without the field comparator.",
        )
        annual_seal = authorize(feed, annual_provider, manifest, sources)
    claim_exports = exports
    exports = {k: v for k, v in (exports or {}).items() if v[0] is not None} or None
    identities = {}
    code = revision()
    rows = []
    for pair, entry in sorted(sources.items()):
        symbol, cutoff = pair
        row = dict(
            symbol=symbol,
            cutoff=cutoff,
            screen=evaluate(margin=margin),
            history=None,
            reference=None,
            reverse=None,
            operating="withheld",
            reason="No staged annual evidence.",
        )
        rows.append(row)
        if pair not in docs:
            continue
        if feed.get("metrics_allowed") is not True:
            row["reason"] = "Research permission required."
            continue
        doc = docs[pair].copy()
        del doc["cutoff"]
        row["reason"] = "Verify source, annual role, rights and split evidence."
        a = doc["normalization"]
        if measuring:
            from .field_audit import prepare

            ledger, raw = restore(
                doc, entry, manifest.parent, inventory, reviews, statements_only=True
            )
            prepared[pair] = prepare(doc, entry, ledger, statements, seal, blockers)
        try:
            if not measuring:
                if not a["review"]:
                    continue
                ledger, raw = restore(doc, entry, manifest.parent, inventory, reviews)
            if a["review"]:
                identities[pair] = (doc["security_id"], a["review"]["last_split"])
                row["unresolved"] = sorted(set(a["missing"]) | set(a["issues"]))
                try:
                    hist = history(doc, ledger)
                except (
                    ValueError,
                    KeyError,
                    IndexError,
                    ArithmeticError,
                    TypeError,
                    AttributeError,
                ):
                    if not portable:
                        raise
                else:
                    from .ownership import reconcile

                    row["history"] = hist
                    row["ownership"] = reconcile(doc, ledger, hist)
            if portable and not row["history"]:
                from .field_audit import portable_result

                row["additional_common"] = portable_result(
                    doc, ledger, raw, prepared[pair].get("trial")
                )
            if annual_provider is not None and not consume(
                row, doc, entry, annual_provider, annual_seal
            ):
                continue
            if claims is not None or portable:
                from .annual_evidence import allocate

                allocate(
                    row,
                    doc,
                    ledger,
                    raw,
                    claims,
                    claim_exports,
                    manifest.parent,
                    entry,
                    annual_anchors,
                )
            if annual_anchors and row.get("annual_input"):
                from .fiscal import assess as fiscal_assess

                row["fiscal"] = fiscal_assess(row, raw, fiscal_thesis)
            if not row["history"]:
                continue
            from .materiality import assess

            try:
                row["impact"] = assess(doc, ledger, raw, operating)
            except (ValueError, ArithmeticError, StopIteration, KeyError, TypeError):
                row["impact"] = None
            from .operating_review import review as operating_review

            try:
                row["crosscheck"] = operating_review(doc, ledger, raw, exports)
            except (ValueError, KeyError, IndexError, TypeError, StopIteration, ArithmeticError):
                row["crosscheck"] = None
            row["reason"] = (
                "Participating securities require a separate forecast."
                if hist["allocation"]
                else "Reconcile share and equity movements or resolve conflicting evidence."
            )
            row["reference"] = reference(doc, ledger, hist, hurdles, code)
            row["reason"] = None
            from .quality import quality

            try:
                row["quality"] = quality(doc, hist, row["reference"], raw, exports)
                if primary and row["quality"]["interim"]:
                    from .quarter_roles import ERRORS, normalize

                    try:
                        row["quality"]["primary"] = normalize(
                            doc, hist, raw, row["ownership"], row["quality"], primary, exports
                        )
                    except ERRORS:
                        row["quality"]["primary"] = None
                        row["quality"]["primary_gap"] = (
                            "Verify the primary receipt, filing date, period columns, units and common EPS roles."
                        )
            except (ValueError, KeyError, IndexError, TypeError, StopIteration, ArithmeticError):
                row["quality"] = None
            if thesis is not None:
                from .event_evidence import EventGap
                from .filing_history import FilingGap, window
                from .forecast_bridge import evidence, selected_events, value
                from .quarter_roles import ERRORS

                try:
                    q = row["quality"]["primary"]
                    claim = row["claim"]
                    issuer = doc["issuer"]
                    _, sub, ids = exports[issuer]
                    audit = window(sub, issuer, q["period"], cutoff, ids[1])
                    row["event_search"] = dict(
                        proof=audit.proof, events=selected_events(audit, q["period"])
                    )
                    if not claim.get("closing"):
                        raise FilingGap(claim["reason"])
                    snapshot = evidence(doc, claim, q, row["quality"], raw, primary, exports)
                    row["thesis_key"] = digest(snapshot)
                    result = value(
                        snapshot, claim, q, row["ownership"], thesis, exports, raw, primary
                    )
                    row["intrinsic"] = result
                    row["forecast_status"] = result["status"]
                except (EventGap, FilingGap) as gap:
                    row["forecast_status"] = "withheld"
                    row["forecast_gap"] = str(gap)
                except ERRORS:
                    row["forecast_status"] = "withheld"
                    row["forecast_gap"] = (
                        "Verify common book, award and entitlement terms, intervening filings, dated thesis and scenario checks."
                    )
        except (
            ValueError,
            KeyError,
            TypeError,
            ArithmeticError,
            IndexError,
            AttributeError,
            OSError,
        ):
            continue
    if attribute_change or challenge_economics:
        from .common_attribution import annotate

        check(thesis is not None, "Attribution requires a thesis.")
        annotate(rows)
        if challenge_economics:
            from .challenge import challenge

            for r in rows:
                if "analysis" in r:
                    r["challenge"] = challenge(r)
                    if residual_growth:
                        from .residual_growth import finite

                        try:
                            r["finite"] = finite(r["intrinsic"]["forward"])
                        except (KeyError, ArithmeticError, ValueError, TypeError):
                            r["finite"] = {
                                "gap": "Review business residual, financing and finite payout ties."
                            }
    # Market observations cannot participate in the thesis or cash flows.
    markets = permitted_market(feed, market)
    observations = {}
    for row in rows:
        key = row["symbol"], row["cutoff"]
        question, quote = questions(sources[key], markets, market, hurdles)
        if (
            question
            and key in identities
            and (question["security_id"], question["last_split"]) != identities[key]
        ):
            continue
        observations[key] = (question, quote)
    if thesis is not None or portable:
        check(not trial or thesis is not None, "The demonstration requires an explicit thesis.")
        rows = entry_report.assess(rows, observations, margin, trial)
        report = dict(
            version="fiscal-research-1"
            if annual_anchors
            else "annual-metrics-1"
            if thesis is None
            else "common-growth-1"
            if residual_growth
            else "common-challenge-1"
            if challenge_economics
            else "common-attribution-1"
            if attribute_change
            else "common-screen-2",
            code=code,
            hurdles=hurdles,
            rows=rows,
            counts=entry_report.counts(rows),
        )
        if annual_provider is not None:
            from .annual_provider import summary

            report["annual_provider"] = summary(rows, annual_provider)
        if measure_fields or statements or portable:
            from .field_audit import measure

            report["measurement"] = measure(feed, manifest, rows, prepared, statements)
        return report
    check(
        not measure_fields and not statements and not portable,
        "Field coverage requires the thesis workflow.",
    )
    check(not trial, "The demonstration requires an explicit thesis.")
    for row in rows:
        row["reverse"] = observations.get((row["symbol"], row["cutoff"]), (None, None))[0]
    return dict(version=POLICY, code=code, hurdles=hurdles, rows=rows)


STYLE = """*{box-sizing:border-box}body{margin:0;background:#f4f5f1;color:#172d33;font:16px/1.52 system-ui;overflow-wrap:anywhere}main{max-width:68rem;margin:auto;padding:clamp(12px,3vw,34px)}
header{background:#12343b;color:white;padding:1.45rem;border-radius:14px}h1,h2,h3,p{margin:.45em 0}h1{line-height:1.12;font-size:clamp(26px,5vw,44px)}small{letter-spacing:.1em;text-transform:uppercase;font-weight:bold}
article{background:white;padding:clamp(14px,2vw,26px);border:1px solid #ccd6d2;border-radius:12px;margin:1rem 0}
table{width:100%;font-variant-numeric:tabular-nums;border-collapse:collapse}th,td{text-align:right;padding:.45em;border-bottom:1px solid #cedada}th:first-child,td:first-child{text-align:left}
th{background:#e3eeeb}summary{cursor:pointer;padding:.65em 0;font-weight:600}summary:focus-visible,.scroll:focus-visible{outline:3px solid #16796c}.scroll{overflow:auto}aside{color:#6d3907;background:#fff3df;border-left:4px solid #bb7c35;padding:.7em;margin-top:.8em}h3{color:#165e57}"""


def show(row):
    hist, ref = row["history"], row["reference"]
    out = [f"<article><small>{h(row['cutoff'])} · USD</small><h2>{h(row['symbol'])}</h2>"]
    if "annual_provider" in row:
        from .annual_provider import describe as describe_source

        out.append("<p>" + h(describe_source(row["annual_provider"])) + "</p>")
    if row.get("annual_input"):
        from .annual_evidence import describe as describe_input

        out.append(
            "<h3>Annual claim review</h3><p>" + h(describe_input(row["annual_input"])) + "</p>"
        )
    if row.get("annual_anchor"):
        from .annual_anchor import describe as explain_anchor

        out.append("<h3>Annual evidence</h3><p>" + h(explain_anchor(row["annual_anchor"])) + "</p>")
    if row.get("fiscal"):
        from .fiscal import lines as annual_lines

        out.append(
            "<section><h3>Fiscal-end forecast · "
            + h(row["fiscal"]["status"])
            + "</h3>"
            + "".join(f"<p>{h(t)}</p>" for t in annual_lines(row["fiscal"]))
            + "</section>"
        )
    if row.get("additional_common"):
        from .common_metrics import describe

        out.append(
            "<h3>Annual common earnings check</h3><p>"
            + h(describe(row["additional_common"]))
            + "</p>"
        )
    if "assessment" in row:
        out.append(entry_report.render(row))
        if "challenge" in row:
            from .challenge import grid

            out.append(
                "<details><summary>Compare reinvestment, hurdle and competition</summary>"
                + table(*grid(row["challenge"]))
                + "</details>"
            )
    if row.get("intrinsic"):
        from .forecast_report import render as forecast_html

        out.append(forecast_html(row["intrinsic"]))
    elif row.get("forecast_gap"):
        out.append(f"<aside>{h(row['forecast_gap'])}</aside>")
    if hist:
        out.append(
            f"<h3>Reported basic EPS · ${h(hist['basic_eps'])}</h3>"
            f"<p>Year ended {h(hist['end'])} · available {h(hist['available'])} · {hist['days']} days since close of fiscal year</p>"
            f"<p>Common earnings ${D(hist['common']):,.0f} / {D(hist['weighted']):,.0f} basic weighted shares. "
            f"Diluted weighted shares {D(hist['diluted']):,.0f}.</p>"
        )
        if hist["allocation"]:
            out.append(
                f"<p>Gross ${D(hist['gross']):,.0f} less ${D(hist['allocation']):,.0f} allocated to participants.</p>"
            )
    if ref:
        out.append(
            f"<h3>Conditional reference · {h(hist['end'])}</h3><p>Common earnings / (equity rate × {D(ref['closing']):,.0f} ending shares).</p>"
        )
        out.append(
            table(
                ["Equity rate", "USD per closing share"],
                [(f"{D(k):g}", f"{D(v):,.2f}") for k, v in ref["values"].items()],
            )
        )
        out.append(f"<p>{h(ref['assumption'])}</p>")
    else:
        out.append(f"<p>Reference withheld · {h(row['reason'])}</p>")
    if row.get("screen") and "assessment" not in row:
        out.append(
            "<h3>Intrinsic value and entry rule</h3><aside>"
            + "".join(f"<p>{h(x)}</p>" for x in screen_lines(row["screen"]))
            + "</aside>"
        )
    if row.get("event_search"):
        audit = row["event_search"]
        out.append(
            f"<p>Interim filing candidates through {h(audit['proof']['cutoff'])} · {len(audit['events'])}. Review effects separately.</p>"
        )
    if row.get("claim"):
        from .common_book import lines as claim_lines

        out.append(
            "<details><summary>Common allocation at reporting precision</summary>"
            + "".join(f"<p>{h(x)}</p>" for x in claim_lines(row["claim"]))
            + "</details>"
        )
    if row.get("ownership"):
        from .ownership import lines as ownership_lines

        out.append(
            "<details><summary>Parent equity and class rights</summary>"
            + "".join(
                f"<p>{h(x)}</p>"
                for x in ownership_lines(
                    row["ownership"], allocated=bool((row.get("claim") or {}).get("closing"))
                )
            )
            + "</details>"
        )
    if row.get("quality"):
        from .quality import lines as quality_lines

        out.append(
            "<details><summary>Earnings quality</summary>"
            + "".join(f"<p>{h(x)}</p>" for x in quality_lines(row["quality"]))
            + "</details>"
        )
    if row.get("crosscheck"):
        from .operating_review import lines as operating_lines

        out.append(
            "<details><summary>Investments and operating reconciliation</summary>"
            + "".join(f"<p>{h(x)}</p>" for x in operating_lines(row["crosscheck"]))
            + "</details>"
        )
    if row.get("impact"):
        from .materiality import lines

        out.append(
            "<details><summary>Accounting uncertainty</summary>"
            + "".join(f"<p>{h(x)}</p>" for x in lines(row["impact"]))
            + "</details>"
        )
    question = row["reverse"]
    if question:
        out.append(
            f"<h3>Required forward EPS · {h(question['session'])}</h3><p>Verified raw close × equity hurdle. Annual USD per common share at the session. No growth or return inference.</p>"
        )
        out.append(table(["Equity rate", "Required USD"], list(question["required"].items())))
        out.append(
            f"<details><summary>Market evidence · local only</summary><p>Corroborated public filings · {h(question['source'])}</p></details>"
        )
    else:
        out.append("<p>Price question unavailable · require a permitted matching session.</p>")
    if hist:
        out.append(
            f"<details><summary>Assisted evidence · {h(hist['accession'])}</summary><p>Observed {h(hist['observed'])} · EPS role {h(hist['role'])}</p><p>Unresolved · {h(', '.join(row['unresolved']))}</p></details>"
        )
    out.append(
        "<aside>Full operating assessment withheld in this trial. No intrinsic value or purchase verdict follows from earnings alone.</aside></article>"
    )
    return "".join(out)


def development_html(info):
    from .development import render

    return render(info)


def gap_html(report):
    if "blockers" not in report:
        return ""
    from .blockers import explain

    return (
        "<details><summary>What evidence could change coverage?</summary>"
        + "".join("<p>" + h(line) + "</p>" for line in explain(report["blockers"]))
        + "</details>"
    )


def research_summary(report):
    caption = entry_report.summary(report["counts"])
    if report["version"] == "fiscal-research-1":
        candidates = [r["fiscal"] for r in report["rows"] if r.get("fiscal")]
        accepted = sum(r["status"] == "conditional" for r in candidates)
        caption = (
            f"{accepted} of {len(candidates)} fiscal studies supported · Dated workflow · "
            + caption
        )
    if any("additional_common" in row for row in report["rows"]):
        extra = sum(
            bool((row.get("additional_common") or {}).get("common"))
            for row in report["rows"]
            if not row.get("history")
        )
        caption = f"{extra} additional annual EPS results · " + caption
    return caption


def measurement_html(measurement):
    from .field_audit import lines

    return (
        "<section><h2>Input checks by use</h2><p>Statement ties are arithmetic controls only. Missing evidence remains in the denominator.</p>"
        + "".join(f"<p>{h(line)}</p>" for line in lines(measurement))
        + "</section>"
    )


@isolated
def render(report):
    rows = report["rows"]
    n = sum(bool(x["history"]) for x in rows)
    m = sum(bool(x["reference"]) for x in rows)
    heading = "Common earnings review"
    extra = ""
    caption = (
        f"{n} historical presentations · {m} conditional references · {len(rows)} observations"
    )
    if "counts" in report:
        heading = "Common equity research"
        extra = entry_report.STYLE
        caption = research_summary(report)
    return (
        '<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">'
        f"<title>{heading}</title><style>{STYLE}{extra}</style><main><header><small>Accounting for Valuation · Private research</small>"
        f"<h1>{heading}</h1><p>{caption}</p></header>"
        + (development_html(report["development"]) if "development" in report else "")
        + gap_html(report)
        + (measurement_html(report["measurement"]) if "measurement" in report else "")
        + "".join(show(r) for r in sorted(rows, key=lambda r: not r["history"]))
        + "</main></html>"
    )


@isolated
def publish(report, out, replay):
    uid = digest(report)
    if replay:
        check(
            uid == replay and load(out, "earnings", uid) == report,
            "replay requires unchanged inputs, permissions and implementation",
        )
    else:
        store(out, "earnings", report)
    page = out / "earnings" / (uid + ".html")
    content = render(report).encode()
    if not page.exists():
        with page.open("xb") as f:
            f.write(content)
    check(page.read_bytes() == content, "report changed")
    print(page)
    if "development" in report:
        from .development import lines

        print(*lines(report["development"]), sep="\n")
        for case in report["development"]["dates"]:
            print(case["symbol"], case["cutoff"], case["highest"], case["reason"])
    if "blockers" in report:
        from .blockers import explain

        print(*explain(report["blockers"]), sep="\n")
    if "measurement" in report:
        from .field_audit import lines as metric_lines

        print(*metric_lines(report["measurement"]), sep="\n")
    if "counts" in report:
        print(research_summary(report))
    for row in report["rows"]:
        q = (row.get("quality") or {}).get("primary")
        detail = ""
        if q:
            from .quarter_roles import lines as primary_lines

            detail = " · ".join(primary_lines(q))
        if "assessment" in row:
            print(
                row["symbol"],
                row["cutoff"],
                row["screen"]["outcome"],
                "Maximum whole-cent entry",
                row["screen"].get("whole_cent", "unset"),
            )
            print(*entry_report.explain(row), sep="\n")
            if "challenge" in row:
                from .challenge import grid

                header, tests = grid(row["challenge"])
                print(*header)
                for test in tests:
                    print(*test)
        if row.get("intrinsic"):
            from .forecast_report import lines as forecast_lines
            from .forecast_report import schedules

            print(*forecast_lines(row["intrinsic"]), sep="\n")
            print("USD and shares in millions")
            for headings, rows in schedules(row["intrinsic"]):
                print(*headings)
                for items in rows:
                    print(*items)
        elif row.get("forecast_gap"):
            print(row["forecast_gap"], row.get("thesis_key", ""))
        if "annual_provider" in row:
            from .annual_provider import describe as describe_source

            print(row["symbol"], describe_source(row["annual_provider"]))
        if row.get("annual_input"):
            from .annual_evidence import describe as describe_input

            print(row["symbol"], describe_input(row["annual_input"]))
        if row.get("annual_anchor"):
            from .annual_anchor import describe as explain_anchor

            print(row["symbol"], explain_anchor(row["annual_anchor"]))
        if row.get("fiscal"):
            from .fiscal import lines as annual_lines

            print(
                row["symbol"], *annual_lines(row["fiscal"]), row["fiscal"].get("key", ""), sep=" "
            )
        if row.get("additional_common"):
            from .common_metrics import describe

            print(row["symbol"], row["cutoff"], describe(row["additional_common"]))
        allocation = ""
        if row.get("claim"):
            from .common_book import lines as claim_lines

            allocation = " · ".join(claim_lines(row["claim"]))
        print(
            row["symbol"],
            row["cutoff"],
            row["reason"] or "Conditional reference",
            " · ".join(screen_lines(row["screen"])),
            allocation,
            detail,
        )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("inputs", "manifest", "inventory", "reviews"):
        p.add_argument(name, type=Path)
    p.add_argument("--rates", required=True, nargs="+")
    p.add_argument("--out", required=True, type=Path)
    p.add_argument("--replay")
    p.add_argument(
        "--operating", nargs=2, metavar=("RATE", "TAX"), help="Only for conditional lease exposure"
    )
    p.add_argument("--market", type=Path, help="Private permitted market manifest")
    p.add_argument(
        "--quarterly", nargs=2, action="append", type=Path, metavar=("FACTS", "SUBMISSIONS")
    )
    p.add_argument(
        "--attribute",
        action="store_true",
        help="Reconcile reviewed paths and separate changes across comparable dates.",
    )
    p.add_argument(
        "--residual-growth",
        action="store_true",
        help="Add a finite reinvestment check and optional price-implied business residual growth to the challenge.",
    )
    p.add_argument(
        "--challenge",
        action="store_true",
        help="Include attribution and predeclared sensitivities before any price-implied question.",
    )
    p.add_argument(
        "--measure",
        action="store_true",
        help="Recheck a segregated development manifest and count required inputs by use.",
    )
    p.add_argument(
        "--statements",
        type=Path,
        help="Compare a pinned private standardized statement export with the original annual evidence.",
    )
    p.add_argument(
        "--fiscal-thesis",
        type=Path,
        help="Pinned fiscal economic assumptions, requires --annual-anchors.",
    )
    p.add_argument(
        "--annual-provider",
        type=Path,
        help="Check and use signed observations from a sealed export with --annual-anchors.",
    )
    p.add_argument(
        "--annual-anchors",
        action="store_true",
        help="Review annual equity and gross shares separately without prices.",
    )
    p.add_argument(
        "--portable",
        action="store_true",
        help="Check alternate annual common presentations without inferring forward eligibility.",
    )
    p.add_argument(
        "--development",
        nargs=4,
        metavar=("PANEL", "RESERVED", "FIRST", "SECOND"),
        help="Check segregated identities and report both dates.",
    )
    p.add_argument(
        "--blockers",
        action="store_true",
        help="Diagnose missing inputs in a complete development comparison.",
    )
    p.add_argument(
        "--baseline",
        type=Path,
        help="Pinned private development field report for a like-for-like check.",
    )
    choice = p.add_mutually_exclusive_group()
    choice.add_argument(
        "--demo-margin", action="store_true", help="Use 20%% on downside for demonstration only."
    )
    choice.add_argument(
        "--margin", help="Explicit decimal margin for the research entry policy. Unset by default."
    )
    p.add_argument(
        "--claims",
        type=Path,
        help="Pinned private class review manifest. Use a directory for diagnostics only.",
    )
    p.add_argument(
        "--primary",
        type=Path,
        help="Digest-named quarterly receipt manifest beside the private objects store.",
    )
    p.add_argument(
        "--thesis",
        type=Path,
        help="Digest-named dated analyst judgments. A directory emits evidence keys only.",
    )
    p.add_argument(
        "--filing-history",
        type=Path,
        help="Digest-named submissions receipts and local history pages.",
    )
    p.add_argument(
        "--annual-submissions",
        action="append",
        type=Path,
        help="Local submissions index for fiscal ownership review without quarterly exports.",
    )
    args = p.parse_args()
    from .annual_checks import load_exports

    feed = parse((args.inputs / "feed.json").read_text(encoding="utf8"))
    check(
        not args.blockers or (args.development and args.statements),
        "Require development and statement inputs.",
    )
    check(not args.baseline or args.development, "Specify the panel to use a baseline.")
    if args.development:
        from .development import compare, guard

        population = guard(args, feed)
    exports = load_exports(args.quarterly or [], args.filing_history)
    for path in args.annual_submissions or []:
        from .filing_history import Submissions

        sub = Submissions(path.read_bytes(), args.filing_history)
        issuer = str(int(sub["cik"])).zfill(10)
        check(args.annual_anchors and issuer not in exports, "Use one annual source per issuer.")
        exports[issuer] = (None, sub, [None, sub.sha])
    report = research(
        feed,
        args.manifest,
        args.inventory,
        parse(args.reviews.read_text(encoding="utf8")),
        args.rates,
        args.market,
        args.operating,
        exports or None,
        args.margin,
        args.claims,
        args.primary,
        args.thesis,
        args.demo_margin,
        args.attribute,
        args.challenge,
        args.measure,
        args.statements,
        bool(args.portable or args.development or args.annual_anchors),
        args.blockers,
        args.annual_anchors,
        args.residual_growth,
        args.fiscal_thesis,
        args.annual_provider,
    )
    if args.development:
        report["development"] = compare(report, population, args.baseline)
    if args.blockers:
        from .blockers import analyze

        report["blockers"] = analyze(report)
    publish(report, args.out, args.replay)


if __name__ == "__main__":
    main()
