"""Unpriced annual income-per-share sensitivity. Never replaces a reported valuation."""
from collections import defaultdict
from zipfile import ZipFile

from . import bulk_methods, index_valuation
from .book_review import records, write_rows
from .financial_platform import SCHEMA
from .index_claims import require
from .index_sources import load_member, members

POLICY = "annual-common-ratio-1"


def allocation_tag(tag):
    return ("ParticipatingSecurit" in tag or "PreferredStockDividend" in tag
            or (tag.startswith(("PreferredStock", "RedeemablePreferredStock",
                                "DividendsPreferredStock", "PaymentsOfDividendsPreferredStock"))
                and "Authorized" not in tag and "ParOrStated" not in tag))


def warning(doc, row):
    """Check annual allocations and events available by this snapshot, never future filings."""
    start, end = str(row["start_date"]), str(row["earnings_end"])
    annual = index_valuation.points(doc, dict(accession=row["accession"], filed=str(row["filed"])), "10-K")
    for tag, unit, field in (("NetIncomeLossAvailableToCommonStockholdersBasic", "USD", "income"),
                             ("WeightedAverageNumberOfSharesOutstandingBasic", "shares", "average")):
        if annual.get((tag, start, end)) != {(unit, row[field])}:
            return "annual source mismatch"
    for (tag, begin, stop), values in annual.items():
        if stop == end and any(v for _, v in values):
            if allocation_tag(tag):
                return "allocation review"
    for tag, concept in doc["facts"].get("us-gaap", {}).items():
        if tag.startswith("StockholdersEquityNoteStockSplit"):
            for series in concept["units"].values():
                if any(end <= p["end"] and p["filed"] < str(row["cutoff"]) and p["val"] != 1
                       for p in series):
                    return "subsequent split"
    return None


def sensitivities(db, archives):
    db.execute("""CREATE TABLE fact_annual_sensitivity(
        valuation_id VARCHAR PRIMARY KEY, financial_id VARCHAR, policy VARCHAR,
        numerator_line VARCHAR, average_line VARCHAR, earnings_end DATE, fallback_reason VARCHAR,
        equity_basis VARCHAR, hold VARCHAR, ratio DOUBLE, anchor DOUBLE, residual DOUBLE)""")
    # Reuse the actual method, hurdle and eligible book. An annual proxy is never market-linked.
    candidates = records(db, """SELECT v.valuation_id,f.financial_id,h.rate,v.years,
        s.cik,s.security_id,f.cutoff,f.earnings_end,f.ttm_hold,f.book,f.equity_basis,
        src.archive_hash,src.member_hash,g.accession,g.filed,n.start_date,
        n.amount AS income,w.amount AS average,n.line_id AS numerator_line,w.line_id AS average_line
        FROM fact_valuation v JOIN dim_scenario h USING(scenario_id)
        JOIN dim_method m USING(method_id) JOIN fact_snapshot f USING(financial_id)
        JOIN dim_security s USING(security_id) JOIN dim_source src USING(source_id)
        JOIN dim_filing g ON g.filing_id=f.annual_filing_id
        JOIN fact_unified_statement n ON n.financial_id=f.financial_id AND n.slot='annual'
            AND n.measure='common_income'
        JOIN fact_unified_statement w ON w.financial_id=f.financial_id AND w.slot='annual'
            AND w.measure='basic' AND w.start_date=n.start_date AND w.end_date=n.end_date
        JOIN fact_unified_statement e ON e.financial_id=f.financial_id AND e.slot='annual'
            AND e.measure='eps' AND e.start_date=n.start_date AND e.end_date=n.end_date
        JOIN fact_unified_statement c ON c.financial_id=f.financial_id AND c.slot='annual'
            AND c.measure='shares' AND c.end_date=n.end_date
        WHERE h.treatment='reported' AND m.method_name='penman' AND NOT v.eligible
          AND v.reason='missing basic EPS' AND f.earnings_hold=v.reason AND f.eps IS NULL
          AND f.earnings_basis IN ('annual','annual fallback') AND n.end_date=f.earnings_end
          AND f.share_date=f.earnings_end AND g.form='10-K' AND g.cik=s.cik AND g.filed=f.earnings_filed AND s.classes=1
          AND f.equity_basis IN ('parent proxy','common components','reported zero preferred shares')
          AND f.share_basis='reported' AND c.amount=f.shares AND c.amount>0
          AND f.book>0 AND coalesce(f.book_hold,'')='' AND e.state='absent'
          AND n.amount>0 AND w.amount>0 AND w.amount=trunc(w.amount)
          AND n.unit='USD' AND w.unit='shares'
          AND n.state IN ('reported','corroborated') AND w.state IN ('reported','corroborated')
          AND NOT EXISTS (SELECT 1 FROM fact_adjustment a WHERE a.financial_id=f.financial_id)
          AND NOT EXISTS (SELECT 1 FROM fact_unified_statement u WHERE u.financial_id=f.financial_id
                         AND u.slot='annual' AND u.state='source conflict')""")
    sources = defaultdict(lambda: defaultdict(list))
    for row in candidates:
        sources[row["archive_hash"]][row["cik"]].append(row)
    for key, issuers in sources.items():
        with ZipFile(archives[key]) as z:
            index = members(z, issuers)
            for cik, rows in issuers.items():
                doc, member = load_member(z, index, cik)
                for row in rows:
                    require(doc and member == row["member_hash"], "changed annual member")
                    row.update(policy=POLICY, hold=warning(doc, row), fallback_reason=row["ttm_hold"])
                    if row["hold"]:
                        continue
                    ratio = float(row["income"] / row["average"])
                    snap = dict(schema=SCHEMA, financial=row["financial_id"], cutoff=str(row["cutoff"]),
                                identity=dict(security=row["security_id"], cik=cik, cutoff=str(row["cutoff"])),
                                inputs=dict(eps=ratio, book_per_share=row["book"]))
                    result = bulk_methods.execute(bulk_methods.ENGINES["penman"], snap,
                                                  dict(rate=row["rate"], years=row["years"]), POLICY)
                    output = result["output"]
                    row.update(ratio=ratio, anchor=output["value"], residual=output["residual"])
    write_rows(db, "fact_annual_sensitivity", candidates)
