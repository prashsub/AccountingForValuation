"""Price-independent filing inputs for the optional bulk Penman refresh."""
import math
from collections import Counter
from datetime import timedelta

from . import index_assessment as assessment
from . import index_financial as financial
from . import index_recovery as recovery
from . import issuer_profiles
from .index_annual import FIELDS, unit
from .index_claims import require
from .index_events import comparable
from .index_implied import solve
from .index_market import frozen
from .index_model import screen
from .index_screen import digest
from .index_sources import day, encoded

VERSION = "bulk-penman-1"
# Allow equivalent combined captions only. Never treat every same-unit fact as an alias.
ALIASES = {"basic_eps": "EarningsPerShareBasicAndDiluted",
           "basic_shares": "WeightedAverageNumberOfSharesOutstandingBasicAndDiluted"}


def profile(roots, stock, cutoff):
    """Use only an exact issuer, symbol and dated security. Ledger elections stay in the ledger."""
    cik = stock["cik"]
    matches = []
    for root in roots:
        path = issuer_profiles.path(root, cik)
        if path.is_file():
            matches.append(issuer_profiles.envelope(path, cik))
    if not matches:
        return {}, {}
    require(len(matches) == 1, "duplicate issuer profile")
    doc = matches[0]["versions"][matches[0]["current"]]
    cases = [c for c in doc["cases"].values() if c["alias"].upper() == stock["symbol"]
             and c["cutoff"] < cutoff and c["security"]]
    if not cases:
        require("bulk" not in doc["classification"], "bulk profile lacks matching case")
        return {}, {"profile_status": "no applicable dated case"}
    latest = max(c["cutoff"] for c in cases)
    securities = {c["security"] for c in cases if c["cutoff"] == latest}
    require(len(securities) == 1, "ambiguous profile security")
    security = securities.pop()
    classification = doc["classification"]
    require(classification.get("ordinary_per_receipt", 1) == 1, "receipt needs conversion")
    require(classification.get("route") != "holding / look-through", "holding company profile")
    rule = classification.get("bulk", {})
    if "bulk" in classification:
        require(isinstance(rule, dict) and set(rule) <= {
            "symbol", "security", "since", "through", "aliases", "allow_average",
            "allow_parent", "hold"} and rule.get("symbol") == stock["symbol"]
            and rule.get("security") == security
            and day(rule["since"]) <= day(cutoff) <= day(rule["through"]),
            "invalid or expired bulk profile")
        require(all(type(rule.get(k, True)) is bool for k in ("allow_average", "allow_parent", "hold")),
                "invalid bulk controls")
        aliases = rule.get("aliases", {})
        require(isinstance(aliases, dict) and all(
            k in ALIASES and ALIASES[k] == v for k, v in aliases.items()), "invalid profile alias")
    return rule, dict(profile_id=matches[0]["current"], security=security,
                      profile_cutoff=latest,
                      profile_status="scoped policy" if rule else "matched identity only")


def points(doc, period, form):
    group = {}
    for tag, concept in doc["facts"].get("us-gaap", {}).items():
        for units, facts in concept.get("units", {}).items():
            for p in facts:
                if (p["accn"] == period["accession"] and p["form"] == form
                        and p["filed"] == period["filed"] and p["end"] <= p["filed"]):
                    key = tag, p.get("start"), p["end"]
                    group.setdefault(key, set()).add((units, p["val"]))
    return group


def amount(group, tags, start, end, units):
    values = set().union(*(group.get((tag, start, end), set()) for tag in tags))
    if not values:
        return None
    require(len(values) == 1, "conflicting " + tags[0])
    u, value = values.pop()
    require(u == units and type(value) in (float, int) and math.isfinite(value),
            "invalid units or amount for " + tags[0])
    return value


def reader(group, aliases, used):
    def read(field, start, end):
        value = amount(group, FIELDS[field], start, end, unit(field))
        if value is None and field in aliases:
            tag = aliases[field]
            value = amount(group, (tag,), start, end, unit(field))
            if value is not None:
                used.add(field + "=" + tag)
        return value
    return read


def bridge(year, quarter, read, prior_ends):
    """Match current and comparative YTD to the fiscal year. No quarterly annualization."""
    end = quarter["end"]
    start = str(day(year["end"]) + timedelta(days=1))
    days = (day(end) - day(year["end"])).days
    require(any(abs(days - n) <= 12 for n in (91, 182, 273, 252)), "unmatched fiscal quarter")
    dates = [p for p in prior_ends if comparable(end, p)
             and abs((day(p) - day(year["start"])).days + 1 - days) <= 8]
    require(len(dates) == 1, "no unique comparative YTD")
    prior = dates[0]

    def series(key):
        return (year["values"].get(key), read(key, start, end), read(key, year["start"], prior))

    eps = series("basic_eps")
    means = series("basic_shares")
    require(all(v is not None for v in eps), "missing EPS for rolling year")
    require(all(n and n > 0 and int(n) == n for n in means)
            and min(means) / max(means) >= .75, "missing or incompatible YTD shares")
    result = dict(annual_eps=eps[0], current_ytd_eps=eps[1], prior_ytd_eps=eps[2],
                  current_ytd_start=start, prior_ytd_end=prior, current_mean=means[1],
                  prior_mean=means[2], annual_mean=means[0])
    # Retain net income separately even when common earnings differ.
    net = series("net_income")
    if None not in net:
        result["ttm_net_income"] = net[0] + net[1] - net[2]
    common = series("common_income")
    income = common if None not in common else net
    compatible = all(c is None or c == n for c, n in zip(common, income))
    if compatible and None not in income and all(
            abs(i / m - e) <= .005 + .005 * abs(e) for i, m, e in zip(income, means, eps)):
        lengths = ((day(year["end"]) - day(year["start"])).days + 1, days,
                   (day(prior) - day(year["start"])).days + 1)
        weights = (lengths[0], lengths[1], -lengths[2])
        average = sum(m * w for m, w in zip(means, weights)) / sum(weights)
        require(average > 0 and .75 < average / means[1] < 1.25, "rolling share change")
        earnings = income[0] + income[1] - income[2]
        result.update(eps=earnings / average, rolling_average=average, ttm_income=earnings,
                      income_basis="common" if income is common else "net tied to EPS",
                      annual_income=income[0], current_ytd=income[1], prior_ytd=income[2])
    else:
        require(min(means) / max(means) >= .95, "EPS bridge share change")
        result.update(eps=eps[0] + eps[1] - eps[2], income_basis="basic EPS bridge proxy")
    return result


def cover(doc, period, form):
    concept = doc["facts"].get("dei", {}).get("EntityCommonStockSharesOutstanding", {})
    items = {(p["end"], u, p["val"]) for u, facts in concept.get("units", {}).items()
             for p in facts if p["form"] == form and p["accn"] == period["accession"]
             and p["filed"] == period["filed"] and not p.get("start")
             and period["end"] <= p["end"] <= period["filed"]
             and (day(p["end"]) - day(period["end"])).days <= 90}
    if not items:
        return None
    require(len(items) == 1, "multiple cover counts")
    stamp, units, count = items.pop()
    require(units == "shares" and type(count) in (float, int)
            and count > 0 and int(count) == count, "invalid cover shares")
    return stamp, count


def capital(doc, period, form, group, read, average, rule):
    end = period["end"]
    def instant(k):
        return amount(group, (k,), None, end, "shares" if k in recovery.SHARES else "USD")
    parent = read("parent_equity", None, end)
    total, minority = instant(recovery.TOTAL), instant("MinorityInterest")
    if total is not None and minority is not None:
        require(parent in (None, total - minority), "parent equity conflict")
        parent = total - minority
    require(parent is not None and parent > 0, "missing or nonpositive parent equity")
    a = {}
    for k in sorted(financial.CAPITAL | financial.VALUE | recovery.SHARES):
        value = instant(k)
        if value is not None:
            a[k] = value
    pref = financial.carrying(a)
    senior = any(tag.startswith(("PreferredStock", "RedeemablePreferredStock",
                                 "DividendsPreferredStock", "PaymentsOfDividendsPreferredStock"))
                 and "Authorized" not in tag and "ParOrStated" not in tag
                 and stop == end and any(n for _, n in values)
                 for (tag, _, stop), values in group.items())
    zero = any(a.get(k) == 0 for k in ("PreferredStockSharesOutstanding", "PreferredStockSharesIssued"))
    if pref:
        require(not zero and pref < parent, "preferred allocation conflict")
        equity, basis = parent - pref, "parent less preferred carrying value"
    else:
        require(not senior, "unresolved preferred claim")
        equity = parent
        basis = "reported zero preferred shares" if zero else "parent proxy"
        if not zero:
            try:
                items = {k: instant(k) for k in recovery.DOLLARS if (k, None, end) in group}
                if recovery.components(a | items, parent):
                    basis = "common components"
            except ValueError:
                pass  # A component conflict cannot establish common equity.
        require(basis != "parent proxy" or rule.get("allow_parent", True), "parent proxy disabled")

    observed = cover(doc, period, form)
    shares = read("closing_shares", None, end)
    source, stamp = "reported", end
    if shares is not None:
        require(shares > 0 and recovery.share_check(a, shares, observed) != "unresolved share discrepancy",
                "conflicting closing shares")
    elif "CommonStockSharesIssued" in a and "TreasuryStockCommonShares" in a:
        shares = a["CommonStockSharesIssued"] - a["TreasuryStockCommonShares"]
        source = "issued less treasury"
    elif observed:
        stamp, shares = observed
        source = "cover proxy"
    else:
        require(rule.get("allow_average", True), "average shares disabled")
        shares, source = average, "weighted average proxy"
    require(shares and shares > 0 and int(shares) == shares, "missing or invalid shares")
    if observed:
        require(.95 <= observed[1] / shares <= 1.05, "cover share conflict")
    require(average and .75 < average / shares < 1.25, "missing or incompatible share scale")
    return dict(parent_equity=parent, preferred_amount=pref, equity_basis=basis,
                common_equity_proxy=equity, shares=shares, share_basis=source, share_date=stamp,
                book_per_share=equity / shares, book_end=end, book_accession=period["accession"])


def financials(stock, record, doc, roots, cutoff):
    year, q = record.get("annual"), record.get("quarter")
    output = dict(stock, as_of=cutoff, annual_end=year and year["end"],
                  annual_accession=year and year["accession"], quarter_end=q and q["end"],
                  quarter_accession=q and q["accession"], annual_filed=year and year["filed"],
                  quarter_filed=q and q["filed"], annual_eps=year and year["values"].get("basic_eps"),
                  snapshot_quarter_eps=q and q["values"].get("basic_eps"), earnings_hold="", book_hold="",
                  ttm_hold="", profile_status="default", earnings_basis="unavailable")
    annual = screen(stock, [year] if year else [])
    output.update(annual_screen_reason=annual["reason"], annual_screen_eps=annual.get("eps"),
                  annual_screen_book=annual.get("book_proxy"),
                  annual_screen_anchor_10=next((b.get("anchor") for b in annual["benchmarks"]
                                                if b["rate"] == .10), None),
                  snapshot_quarter_parent_equity=q and q["values"].get("parent_equity"),
                  snapshot_quarter_net_income=q and q["values"].get("net_income"),
                  latest_period=max((x["end"] for x in (year, q) if x), default=None))
    used = set()
    try:
        require("REIT" not in stock["industry"].upper(), "REIT paused")
        require(stock["classes"] == 1, "multiple indexed classes")
        rule, info = profile(roots, stock, cutoff)
        output.update(info)
        require(not rule.get("hold"), "issuer profile hold")
        require(year and doc, "missing annual report")
        require(year["filed"] < cutoff and (not q or q["filed"] < cutoff), "filing after cutoff")
        require(not year["flags"], ", ".join(year["flags"]))
        group = points(doc, year, "10-K")
        aliases = rule.get("aliases", {})
        read = reader(group, aliases, used)
        values = dict(year["values"])
        for k in ("basic_eps", "basic_shares", "common_income", "net_income"):
            if k in aliases and k not in values:
                values[k] = read(k, year["start"], year["end"])
        year = dict(year, values=values)
        eps = values.get("basic_eps")
        output.update(annual_eps=eps, annual_net_income=values.get("net_income"),
                      annual_parent_equity=values.get("parent_equity"))
        period, form, average = year, "10-K", values.get("basic_shares")
        if q and q["end"] > year["end"]:
            try:
                require(q["form"] == "10-Q" and q["filed"] > year["filed"]
                        and not any(f in q["flags"] for f in (
                            "review filing", "competing or revised quarter", "stale quarter")),
                        "unusable newer quarter")
                quarterly = points(doc, q, "10-Q")
                qread = reader(quarterly, aliases, used)
                # An unrelated subsequent event can be the last date in a 10-Q.
                # Identify the reporting date by fiscal YTD plus the balance sheet.
                start = str(day(year["end"]) + timedelta(days=1))
                candidates = {end for tag, begin, end in quarterly
                              if begin == start and tag in FIELDS["basic_eps"]
                              and ("Assets", None, end) in quarterly}
                if len(candidates) == 1 and q["end"] not in candidates:
                    actual = candidates.pop()
                    require(actual < q["end"] and (day(cutoff) - day(actual)).days <= 200,
                            "ambiguous quarter end")
                    q = dict(q, end=actual, values={"parent_equity": qread("parent_equity", None, actual)})
                    output.update(latest_period=actual)
                output["selected_quarter_end"] = q["end"]
                tags = set(FIELDS["basic_eps"]) | {aliases.get("basic_eps")}
                ends = {end for tag, start, end in quarterly if tag in tags and start == year["start"]}
                rolling = bridge(year, q, qread, ends)
                eps, average = rolling["eps"], rolling["current_mean"]
                group, read, period, form = quarterly, qread, q, "10-Q"
                output.update(rolling)
                output["earnings_basis"] = "TTM"
            except ValueError as exc:
                output["ttm_hold"] = str(exc)
        if period is year:
            output["earnings_basis"] = "annual fallback" if output["ttm_hold"] else "annual"
        output.update(earnings_end=period["end"], earnings_filed=period["filed"],
                      earnings_accession=period["accession"], eps=eps,
                      reported_parent_equity=period["values"].get("parent_equity"))
        if eps is None or eps <= 0:
            output["earnings_hold"] = "missing basic EPS" if eps is None else "nonpositive EPS"
        try:
            book = capital(doc, period, form, group, read, average, rule)
            require(not (book["equity_basis"] == "parent proxy" and year["senior_evidence"]),
                    "prior preferred claim unresolved")
            output.update(book)
        except ValueError as exc:
            output["book_hold"] = str(exc)
        if "book_per_share" in output and eps is not None:
            output["roe_end_proxy"] = eps / output["book_per_share"]
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        reason = str(exc) if isinstance(exc, ValueError) else "invalid input"
        output["earnings_hold"] = output["book_hold"] = reason
        output["profile_status"] = "invalid" if roots and "profile" in output["book_hold"] else output["profile_status"]
    output["aliases_used"] = ", ".join(sorted(used))
    return output


def assess(row, quote=None):
    """A missing market input cannot remove a supported standalone result."""
    eps = None if row["earnings_hold"] else row.get("eps")
    book = row.get("book_per_share") if eps else None
    price = None
    evidence = {}
    result = dict(row, close=None, price_session=None, price_hold="no compatible permitted close")
    if eps and quote and quote.get("close") and (quote.get("book") or quote.get("ceiling_per_share")):
        if (all(quote[k] == row[k] for k in ("symbol", "cik", "company"))
                and quote["session"] == row["as_of"] and quote["accession"] == row["annual_accession"]
                and not quote.get("factor") and not row["ttm_hold"]
                and quote.get("denominator") != "converted units"
                and (not quote.get("interim") or quote["interim"] == row.get("quarter_accession"))
                and (not row.get("shares") or (quote.get("shares")
                     and .75 < float(quote["shares"]) / row["shares"] < 1.25))):
            price = float(quote["close"])
            require(math.isfinite(price) and price > 0, "invalid price")
            result.update(price_session=quote["session"], close=price, price_hold="",
                          price_file=quote["file"], price_line=quote["line"],
                          price_basis="indicative SEC settlement")
    if price and book:
        approximate = "proxy" in row["share_basis"] or row["equity_basis"] == "parent proxy"
        width = "cover" if approximate else "annual"
        if quote.get("ceiling_per_share"):
            width = "cover bound"
            result["interval_basis"] = "current book proxy as conditional ceiling"
        for n in assessment.RATES:
            solution = solve(book, eps, price, n, width)
            evidence.update({f"{key}_{n}": value for key, value in solution.items()})
    else:
        evidence["hold_10"] = row["earnings_hold"] or row["book_hold"] or result["price_hold"]
    result.update(assessment.scenarios(eps, book, price, evidence))
    result["quality"] = ("held" if not eps else "earnings only" if not book else
                         "proxy" if "proxy" in row["share_basis"] or row["equity_basis"] == "parent proxy"
                         or row["earnings_basis"] != "annual" or row["aliases_used"] else "annual derived")
    return result


def publish(folder, facts, snapshot, out, entries, packet):
    from .index_refresh import read_snapshot
    snap = read_snapshot(snapshot)
    raw = encoded(entries)
    require(snap["cohort"] == folder.name and snap["records"].keys() == entries.keys(),
            "different valuation cohort")
    prices, key = {}, None
    if packet and packet.is_file():
        require(snap["facts"] == frozen(folder)[0]["companyfacts_sha256"],
                "market packet requires its original archive")
        prices, key = assessment.replay(packet, folder, facts, snap["as_of"], snapshot)
    rows = [assess(row, prices.get(cik)) for cik, row in sorted(entries.items())]
    front = ("symbol company cik sector as_of latest_period earnings_end earnings_basis eps "
             "book_per_share roe_end_proxy capitalization_10 anchor_10 residual_10 price_session close "
             "premium_fraction_10 growth_10 low_10 high_10 quality earnings_hold book_hold "
             "ttm_hold price_hold hold_10 equity_basis share_basis").split()
    rows = [{**dict.fromkeys(front), **row} for row in rows]

    def count(k):
        return sum(row.get(k) is not None for row in rows)

    coverage = dict(issuers=len(rows), ttm=sum(r["earnings_basis"] == "TTM" for r in rows),
        earnings=count("capitalization_10"), anchors=count("anchor_10"),
        prices=count("close"), growth=count("growth_10"), profiles=count("profile_id"),
        intervals=sum(r["growth_10"] is None and r["low_10"] is not None for r in rows),
        quality=Counter(r["quality"] for r in rows),
        limitations=Counter(r["earnings_hold"] or r["book_hold"] or "calculated" for r in rows),
        fallback=Counter(r["ttm_hold"] for r in rows if r["ttm_hold"]))
    meta = dict(version=VERSION, snapshot=snapshot.name, cohort=folder.name,
                roster_date=snap["roster_date"], cutoff=snap["as_of"], facts=snap["facts"],
                standalone=digest(raw), comparison=key, rates=assessment.RATES)
    files = {"manifest.json": encoded(meta), "coverage.json": encoded(coverage),
             "inputs.json": raw, "valuations.csv": assessment.table(rows)}
    return dict(id=assessment.commit(out, files), coverage=coverage)
