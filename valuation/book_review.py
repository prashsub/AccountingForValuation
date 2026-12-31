"""Opt-in review of reported earnings-only cases. Never modify the baseline or ranks."""
from collections import defaultdict
from itertools import product
from math import isfinite
from zipfile import ZipFile

from . import index_valuation as iv
from .index_claims import require
from .index_scenarios import Policy, values
from .index_sources import load_member, members
from .model import project

VERSION = "book-review-1"
FIELDS = ("parent_equity", "minority", "total_equity", "closing_shares",
          "issued_shares", "treasury_shares", "basic_shares")
CONFLICT = "parent equity conflict"
MISSING = "missing or nonpositive parent equity"
SHARES = "conflicting closing shares"
PREFERRED = {"prior preferred claim unresolved", "unresolved preferred claim"}


def equity(lines, reason, senior):
    parent, total, minority = (lines.get(k) for k in ("parent_equity", "total_equity", "minority"))
    derived = total - minority if total is not None and minority is not None else None
    if parent is None and derived is None:
        require(total is not None and total > 0, "no positive consolidated ceiling")
        # Conditional on nonnegative minority and senior allocations. No point estimate.
        return dict(approach="consolidated ceiling", ceiling=total)
    if parent is None:
        parent = derived
    if derived is not None and parent != derived:
        require(reason == CONFLICT and parent != 0 and abs(derived - parent) * 200 <= abs(parent),
                "material equity discrepancy")
    if senior or reason in PREFERRED:
        require(parent > 0, "deficit with unresolved senior claim")
        return dict(approach="parent ceiling", ceiling=parent)
    require(parent != 0, "zero equity")
    if parent < 0:
        return dict(approach="signed deficit", equity=parent)
    return dict(approach="parent proxy", equity=parent)


def shares(lines, cover, reason):
    mean, direct, issued, treasury = (lines.get(k) for k in (
        "basic_shares", "closing_shares", "issued_shares", "treasury_shares"))
    for count in (mean, direct, issued, treasury):
        require(count is None or (count >= 0 and count == int(count)), "invalid share observation")
    require(mean and mean > 0, "missing comparable average")
    derived = issued - treasury if issued is not None and treasury is not None else None
    require(derived is None or derived > 0, "invalid net issuance")
    if direct is not None:
        require(direct > 0, "invalid closing shares")
    if reason == SHARES:
        # A gross count may have been tagged as outstanding. Require both corroborators.
        require(direct == issued and derived and cover and abs(cover / derived - 1) <= .05
                and abs(mean / derived - 1) <= .05 and abs(cover / direct - 1) > .05,
                "unresolved closing counts")
        return derived, "net issuance corroborated by cover and average"
    if direct and derived and abs(derived - direct) * 20 > direct:
        require(cover and abs(cover / direct - 1) <= .05, "conflicting counts")
    count = direct or derived or cover
    if count is None:
        annual, rolling = lines.get("annual_mean"), lines.get("rolling_mean")
        require(annual and annual > 0 and rolling and rolling > 0
                and .90 <= mean / annual <= 1.10 and .95 <= mean / rolling <= 1.05,
                "no comparable endpoint")
        return mean, "stable quarterly average sensitivity"
    require(.75 < mean / count < 1.25, "no comparable endpoint")
    require(not cover or .95 <= cover / count <= 1.05, "cover discrepancy")
    return count, "closing" if direct else "issued less treasury" if derived else "dated cover"


def checks(doc, row):
    """Recheck hidden evidence skipped by the initial early return on equity."""
    end = str(row["earnings_end"])
    period = dict(end=end, accession=row["accession"], filed=str(row["filed"]))
    require(row["filed"] < row["cutoff"] and row["earnings_end"] <= row["filed"],
            "unavailable statement")
    observed = iv.cover(doc, period, row["form"])
    tags = set()
    for tag, concept in doc["facts"]["us-gaap"].items():
        if not tag.startswith(("PreferredStock", "RedeemablePreferredStock",
                               "DividendsPreferredStock", "PaymentsOfDividendsPreferredStock")):
            continue
        if "Authorized" in tag or "ParOrStated" in tag:
            continue
        for facts in concept["units"].values():
            if any(p["val"] and p["filed"] < str(row["cutoff"]) and (
                    p["accn"] == row["annual"] or
                    (p["accn"] == row["accession"] and p["end"] == end)) for p in facts):
                tags.add(tag)
    return observed, ",".join(sorted(tags))


def assess(row, lines, doc):
    reason = row["book_hold"]
    record = {}
    try:
        require(reason in PREFERRED | {CONFLICT, MISSING, SHARES}, "retain original hold")
        require(row["profile_status"] in ("default", "matched identity only", "no applicable dated case"),
                "requires issuer rule review")
        require(row["form"] in ("10-K", "10-Q") and row["classes"] == 1, "unsupported filing or claim")
        observed, tags = checks(doc, row)
        record.update(senior_tags=tags, cover_date=observed and observed[0], cover_count=observed and observed[1])
        require(not lines.get("conflict"), "conflicting or invalid statement inputs")
        lines = dict(lines, annual_mean=row["annual_mean"], rolling_mean=row["rolling_shares"])
        count, basis = shares(lines, record["cover_count"], reason)
        require(row["annual_mean"] and row["annual_mean"] > 0
                and .75 < count / row["annual_mean"] < 1.25, "annual scale change")
        record.update(shares=count, share_basis=basis)
        capital = equity(lines, reason, bool(tags))
        if basis == "stable quarterly average sensitivity":
            require("ceiling" in capital, "average only supports conditional bounds")
        record.update(capital)
        if "equity" in capital:
            record["book"] = float(capital["equity"]) / count
        else:
            record["upper_book"] = float(capital["ceiling"]) / count
    except ValueError as exc:
        record.update(approach="held", hold=str(exc))
    return record


def deficit_range(book, eps, price, rate):
    """Algebraic sensitivity for negative book, outside the positive-book model."""
    require(all(isfinite(x) for x in (book, eps, price, rate)) and book < 0
            and min(eps, price) > .005 and 0 < rate < 1, "invalid deficit inputs")
    rates = []
    for b, e, p in product((book * 1.05, book * .95), (eps - .005, eps + .005),
                           (price - .005, price + .005)):
        residual = e - rate * b
        g = rate - residual / (p - b)
        require(-.5 <= g <= .2 and rate - g > 1e-6 and
                abs(b + residual / (rate - g) - p) <= .01, "unstable deficit sensitivity")
        rates.append(g)
    return min(rates), max(rates)


def sensitivity(review, case):
    """Use only the compatible capitalization comparison, never the raw price."""
    if review["approach"] == "held":
        return dict(hold=review["hold"])
    factor = case["unit_factor"]
    require(factor and factor > 0, "invalid price units")
    eps, price, n = case["input_eps"] / factor, case["close_usd"], case["hurdle"]
    rate = n / 100
    book = review.get("book")
    result = {}
    if book is not None:
        book /= factor
        residual = eps - rate * book
        result["residual"] = residual
        if book > 0 and not case["restricted"]:
            result.update(anchor=project(book, [(eps, eps)], rate).value,
                          fade=values(book, eps, rate, Policy().years, None)["fade"])
    if case["price_hold"] or price is None:
        return dict(result, hold=case["price_hold"] or "no compatible price")
    if book is not None and book < 0:
        if case["restricted"]:
            return dict(result, hold="price requires positive book bound")
        try:
            low, high = deficit_range(book, eps, price, rate)
            return dict(result, deficit_low=low, deficit_high=high)
        except ValueError as exc:
            return dict(result, hold=str(exc))
    upper = book if book is not None else review["upper_book"] / factor
    bounded = case["restricted"] or book is None
    solve = iv.solve(upper, eps, price, n, "cover bound" if bounded else "cover")
    return dict(result, growth=solve.get("growth"), low=solve.get("low"),
                high=solve.get("high"), hold=solve.get("hold"))


def records(db, query):
    cursor = db.execute(query)
    names = [c[0] for c in cursor.description]
    return [dict(zip(names, item)) for item in cursor.fetchall()]


def write_rows(db, name, rows):
    fields = [c[0] for c in db.execute(f"SELECT * FROM {name} LIMIT 0").description]
    if rows:
        db.executemany(f"INSERT INTO {name} VALUES ({','.join('?' for _ in fields)})",
                       [[row.get(k) for k in fields] for row in rows])


def populate(db, archives, ceilings):
    db.execute("""CREATE TEMP VIEW gaps AS
        SELECT p.financial_id,p.valuation_id,a.valuation_id AS reference_id,p.hurdle,p.input_eps,
               a.unit_factor,a.close_usd,a.price_hold
        FROM screening p JOIN screening a USING(financial_id,hurdle,treatment)
        WHERE p.method_name='penman' AND NOT p.eligible AND a.method_name='capitalization'
          AND a.eligible AND p.treatment='reported'""")
    db.execute("""CREATE TEMP VIEW selected AS
        SELECT DISTINCT f.financial_id,f.earnings_end,f.cutoff,f.book_hold,f.profile_status,
          f.rolling_shares,means.amount::DOUBLE AS annual_mean,
          s.cik,s.classes,src.member_hash,src.archive_hash,a.accession AS annual,
          d.filing_id,d.accession,d.filed,d.form,
          CASE WHEN f.earnings_basis='TTM' THEN 'quarter' ELSE 'annual' END AS slot
        FROM gaps JOIN fact_snapshot f USING(financial_id)
        JOIN dim_security s USING(security_id) JOIN dim_source src USING(source_id)
        LEFT JOIN fact_statement means ON means.financial_id=f.financial_id
          AND means.slot='annual' AND means.metric='basic_shares'
        JOIN dim_filing a ON a.filing_id=f.annual_filing_id
        JOIN dim_filing d ON d.filing_id=CASE WHEN f.earnings_basis='TTM'
            THEN f.quarter_filing_id ELSE f.annual_filing_id END""")
    selected = records(db, "SELECT * FROM selected")
    by_archive = defaultdict(lambda: defaultdict(list))
    for row in selected:
        by_archive[row["archive_hash"]][row["cik"]].append(row)
    lines = defaultdict(dict)
    for key, metric, value, missing in db.execute("""
        SELECT l.financial_id,l.metric,l.amount,l.missing_reason
        FROM selected s JOIN fact_statement l USING(financial_id,slot,filing_id)
        JOIN dim_period p USING(period_id)
        WHERE p.end_date=s.earnings_end AND l.metric IN (SELECT unnest(?))""", [list(FIELDS)]).fetchall():
        require(metric not in lines[key], "ambiguous statement line")
        # Preserve exact decimal amounts for lineage. Convert only per-share model inputs.
        if value is not None and metric not in {"parent_equity", "minority", "total_equity"}:
            value = float(value)
        lines[key][metric] = value
        if missing and missing != "absent":
            lines[key]["conflict"] = True

    reviews = {}
    for source, issuers in by_archive.items():
        with ZipFile(archives[source]) as z:
            index = members(z, issuers)
            for cik, rows in issuers.items():
                doc, member = load_member(z, index, cik)
                for row in rows:
                    key = row["financial_id"]
                    require(doc and member == row["member_hash"], "wrong review member")
                    require(key not in reviews and lines[key].keys() >= set(FIELDS),
                            "incomplete statement projection")
                    review = assess(row, lines[key], doc)
                    reviews[key] = dict(review, financial_id=key, filing_id=row["filing_id"],
                                        slot=row["slot"], policy=VERSION, original_hold=row["book_hold"])
    cases = []
    for case in records(db, "SELECT * FROM gaps"):
        key = case["financial_id"]
        case["restricted"] = key in ceilings
        outcomes = sensitivity(reviews[key], case)
        cases.append(dict(outcomes, valuation_id=case["valuation_id"], reference_id=case["reference_id"],
                          financial_id=key, restricted=case["restricted"]))
    db.execute("""CREATE TABLE fact_book_review(
        financial_id VARCHAR PRIMARY KEY, filing_id VARCHAR, slot VARCHAR, policy VARCHAR,
        original_hold VARCHAR, approach VARCHAR, senior_tags VARCHAR, cover_date DATE, cover_count BIGINT,
        shares BIGINT, share_basis VARCHAR, equity DECIMAL(38,10), ceiling DECIMAL(38,10),
        book DOUBLE, upper_book DOUBLE, hold VARCHAR)""")
    db.execute("""CREATE TABLE fact_book_case(
        valuation_id VARCHAR PRIMARY KEY, reference_id VARCHAR, financial_id VARCHAR,
        restricted BOOLEAN, anchor DOUBLE, residual DOUBLE, fade DOUBLE, growth DOUBLE,
        low DOUBLE, high DOUBLE, deficit_low DOUBLE, deficit_high DOUBLE, hold VARCHAR)""")
    write_rows(db, "fact_book_review", list(reviews.values()))
    write_rows(db, "fact_book_case", cases)
    db.execute("""INSERT INTO dim_date
        SELECT DISTINCT cover_date,year(cover_date),quarter(cover_date),month(cover_date)
        FROM fact_book_review WHERE cover_date IS NOT NULL AND cover_date NOT IN
        (SELECT date_day FROM dim_date) ORDER BY cover_date""")
    db.execute("""CREATE VIEW book_screening AS
        SELECT p.cik,p.symbol,p.cutoff,p.hurdle,p.earnings_basis,p.earnings_end,p.input_eps,
            p.eligible AS baseline_eligible,p.reason AS baseline_hold,p.tier AS baseline_tier,
            p.session_date,p.age_days,p.age_band,p.later_filing,p.intervening_events_unconfirmed,
            CASE WHEN r.approach='held' THEN NULL WHEN b.valuation_id IS NULL
                 THEN p.close_usd ELSE a.close_usd END AS comparable_close,
            CASE WHEN b.valuation_id IS NULL THEN p.price_hold ELSE a.price_hold END AS price_hold,
            p.financial_id,p.valuation_id,r.approach,r.share_basis,r.upper_book,
            coalesce(p.statement_book,r.book) AS statement_book,p.unit_factor,
            coalesce(p.flat,b.anchor) AS anchor,coalesce(p.fade,b.fade) AS fade,
            coalesce(p.growth,b.growth) AS growth,coalesce(c.low_growth,b.low) AS low_growth,
            coalesce(c.high_growth,b.high) AS high_growth,b.deficit_low,b.deficit_high,
            CASE WHEN b.valuation_id IS NULL THEN p.growth_hold ELSE b.hold END AS growth_hold
        FROM screening p JOIN fact_comparison c USING(valuation_id)
        LEFT JOIN fact_book_case b USING(valuation_id)
        LEFT JOIN fact_book_review r ON r.financial_id=p.financial_id
        LEFT JOIN screening a ON a.valuation_id=b.reference_id
        WHERE p.method_name='penman' AND p.treatment='reported'""")
    matched = db.execute("""SELECT count(*) FROM gaps g JOIN fact_book_case b
        USING(valuation_id,reference_id,financial_id) JOIN fact_book_review r USING(financial_id)
        WHERE (g.close_usd IS NOT NULL AND g.price_hold IS NULL OR
               (b.growth IS NULL AND b.low IS NULL AND b.deficit_low IS NULL))
        AND (r.approach='parent proxy' OR (b.anchor IS NULL AND b.fade IS NULL AND b.growth IS NULL))
        AND (r.approach='signed deficit' OR b.deficit_low IS NULL)""").fetchone()[0]
    require(matched == len(cases) == db.execute("SELECT count(*) FROM gaps").fetchone()[0],
            "inconsistent book cases")
    return {"fact_book_review": "financial_id", "fact_book_case": "valuation_id"}
