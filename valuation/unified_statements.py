"""Optional quarterly statement layer. Preserve the original selections and economic holds."""
from .book_review import write_rows
from .history import digest
from .index_claims import require
from .index_sources import encoded

VERSION = "unified-statements-1"


def unique_periods(periods):
    keys = [(p["cik"], p["accession"], p["start"], p["end"]) for p in periods]
    require(len(set(keys)) == len(keys), "duplicate document period")


def resolve(gap, original, state, candidate):
    """Never overwrite a selection hold. Suppress conflicting amounts in the combined view."""
    if original is not None:
        if (state in ("conflict", "invalid observation", "undisclosed")
                or candidate is not None and original != candidate):
            return None, "source conflict"
        return original, "corroborated" if candidate is not None else "reported"
    if gap != "absent":
        return None, gap
    if candidate is not None:
        return candidate, "supplemented"
    return None, gap if state == "missing" else state


def status(required, eps, book, reason):
    inputs = {"eps": eps, "book_per_share": book}
    missing = [name for name in required.split(",") if inputs[name] is None]
    return ",".join(missing), None if reason in {f"missing {k}" for k in missing} else reason


def documents(db, batch):
    """Store only in-roster evidence available by the last cutoff. Keep exact fact references."""
    periods = list(batch["periods"].values())
    unique_periods(periods)
    roster = {r[0] for r in db.execute("SELECT cik FROM dim_issuer").fetchall()}
    latest = str(db.execute("SELECT max(cutoff) FROM fact_snapshot").fetchone()[0])
    require(batch["as_of"] <= latest, "document batch after last cutoff")
    db.execute("""CREATE TABLE dim_statement_document(
        document_id VARCHAR PRIMARY KEY, cik VARCHAR, accession VARCHAR, form VARCHAR,
        basis VARCHAR, member VARCHAR, document_role VARCHAR, filed DATE, available DATE,
        fiscal_start DATE, period_end DATE, provenance VARCHAR)""")
    db.execute("""CREATE TABLE fact_document_line(
        document_id VARCHAR, measure VARCHAR, unit VARCHAR, start_date DATE,
        amount DECIMAL(38,10), state VARCHAR, evidence VARCHAR, PRIMARY KEY(document_id,measure))""")
    docs, lines = [], []
    for p in periods:
        if p["cik"] not in roster or p["available"] > latest:
            continue
        key, spec = digest(p), p["source"]
        docs.append(dict(document_id=key, cik=p["cik"], accession=p["accession"], form=p["form"],
                         basis=p["basis"], member=spec["member"], document_role=spec["role"],
                         filed=spec["report"]["filed"], available=p["available"],
                         fiscal_start=p["start"], period_end=p["end"], provenance=encoded(p).decode()))
        for section, group in p["statements"].items():
            for line in group:
                lines.append(dict(document_id=key, measure=line["measure"], unit=line["unit"],
                                  start_date=None if section == "balance" else p["start"],
                                  amount=line["standardized"], state=line["state"],
                                  evidence=encoded(line["facts"]).decode()))
    write_rows(db, "dim_statement_document", docs)
    write_rows(db, "fact_document_line", lines)
    return len(docs)


def combine(db):
    db.execute("""CREATE TEMP VIEW originals AS
        SELECT l.*, g.cik, g.accession, g.form, g.filed, p.start_date, p.end_date,
          CASE m.measure WHEN 'parent' THEN 'book' ELSE m.measure END AS measure,
          CASE m.unit WHEN 'USD/shares' THEN 'USD/share' ELSE m.unit END AS unit
        FROM fact_statement l JOIN dim_filing g USING(filing_id)
        JOIN dim_period p USING(period_id) JOIN dim_metric m USING(metric)""")
    db.execute("""CREATE TEMP VIEW applicable AS
        SELECT s.financial_id, d.document_id, d.cik, d.accession, d.form, d.filed,
               l.start_date, d.period_end AS end_date, l.measure, l.unit, l.amount, l.state
        FROM dim_statement_document d JOIN fact_document_line l USING(document_id)
        JOIN dim_security a USING(cik) JOIN fact_snapshot s USING(security_id)
        WHERE d.available<=s.cutoff AND d.filed<s.cutoff""")
    # Match both boundaries. A September nine-month duration cannot fill a three-month line.
    joined = db.execute("""SELECT a.financial_id,a.document_id,a.measure,a.unit,a.start_date,
        a.end_date,a.amount,a.state,o.line_id,o.amount,o.missing_reason,o.slot,o.form,o.filed,
        a.form,a.filed FROM applicable a LEFT JOIN originals o
        ON a.financial_id=o.financial_id AND a.cik=o.cik AND a.accession=o.accession
        AND a.start_date IS NOT DISTINCT FROM o.start_date AND a.end_date=o.end_date
        AND a.measure=o.measure AND a.unit=o.unit ORDER BY a.financial_id,a.document_id,a.measure""")
    db_rows = joined.fetchall()
    db.execute("""CREATE TABLE fact_unified_statement(
        unified_id VARCHAR PRIMARY KEY, financial_id VARCHAR, line_id VARCHAR, document_id VARCHAR,
        slot VARCHAR, start_date DATE, end_date DATE, measure VARCHAR, unit VARCHAR,
        amount DECIMAL(38,10), state VARCHAR)""")
    rows = []
    for fid, doc, name, unit, start, end, value, state, line, old, gap, slot, form, filed, df, dt in db_rows:
        if line:
            require(form == df and filed == dt, "contradictory document identity")
            value, state = resolve(gap, old, state, value)
        rows.append(dict(unified_id=line or digest([fid, doc, name]), financial_id=fid,
                         line_id=line, document_id=doc, slot=slot or "document",
                         start_date=start, end_date=end, measure=name, unit=unit,
                         amount=value, state=state))
    write_rows(db, "fact_unified_statement", rows)
    db.execute("""INSERT INTO fact_unified_statement
        SELECT line_id,financial_id,line_id,NULL,slot,start_date,end_date,measure,unit,amount,
               coalesce(missing_reason,'reported') FROM originals
        ANTI JOIN fact_unified_statement USING(line_id)""")
    require(db.execute("""SELECT (SELECT count(line_id) FROM fact_unified_statement)
                           = (SELECT count(*) FROM fact_statement)""").fetchone()[0],
            "statement row loss")


def populate(db, batch, archives):
    from .annual_sensitivity import sensitivities

    documents(db, batch)
    combine(db)
    db.execute("""CREATE TABLE fact_method_input(
        valuation_id VARCHAR PRIMARY KEY, missing_inputs VARCHAR, other_reason VARCHAR)""")
    rows = db.execute("""SELECT valuation_id,required_inputs,v.eps,v.book,v.reason
        FROM fact_valuation v JOIN dim_method USING(method_id)""").fetchall()
    db.executemany("INSERT INTO fact_method_input VALUES (?,?,?)",
                   [(key, *status(*values)) for key, *values in rows])
    sensitivities(db, archives)
    return {"dim_statement_document": "document_id", "fact_document_line": "document_id measure",
            "fact_unified_statement": "unified_id", "fact_method_input": "valuation_id",
            "fact_annual_sensitivity": "valuation_id"}
