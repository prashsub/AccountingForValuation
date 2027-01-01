"""Typed local star schema, streamed into DuckDB and mirrored as flat Parquet tables."""
import csv

from .index_claims import require
from .index_sources import sha

# Unqualified columns are strings. CIKs, accessions and release identifiers retain leading zeros.
TYPES = {"s": "VARCHAR", "n": "DOUBLE", "i": "INTEGER", "b": "BOOLEAN", "d": "DATE",
         "a": "DECIMAL(38,10)"}
TABLES = {
    "dim_issuer": ("cik", "cik company sector industry"),
    "dim_security": ("security_id", "security_id cik symbol classes:i roster_date:d"),
    "dim_metric": ("metric", "metric statement measure unit period_type"),
    "dim_method": ("method_id", "method_id method_name method_version required_inputs scenario"),
    "dim_date": ("date_day", "date_day:d calendar_year:i calendar_quarter:i calendar_month:i"),
    "dim_filing": ("filing_id", "filing_id cik accession form filed:d"),
    "dim_period": ("period_id", "period_id start_date:d end_date:d period_type"),
    "dim_source": ("source_id", "source_id source_type archive_hash member_hash locator"),
    "dim_scenario": ("scenario_id", "scenario_id treatment hurdle:i rate:n"),
    "fact_snapshot": ("financial_id", "financial_id security_id cutoff:d source_id input_schema mapping_version "
                      "annual_filing_id quarter_filing_id earnings_end:d earnings_filed:d earnings_basis income_basis "
                      "ttm_income:a rolling_shares:n eps:n book:n shares:n share_date:d common_equity:a share_basis equity_basis "
                      "earnings_hold book_hold ttm_hold profile_id profile_status aliases"),
    "fact_observation": ("observation_id", "observation_id cik member_hash filing_id period_id taxonomy tag "
                         "native_unit amount:a ordinal:i"),
    "fact_statement": ("line_id", "line_id financial_id filing_id period_id slot metric amount:a missing_reason"),
    "bridge_evidence": ("line_id observation_id", "line_id observation_id"),
    "fact_signal": ("financial_id tag", "financial_id tag annual_amt:a current_amt:a comparative_amt:a "
                    "trailing_amt:a conflict:b"),
    "fact_adjustment": ("financial_id", "financial_id adjustment_id treatment deduction_usd:a description source_url"),
    "fact_price": ("quote_id", "quote_id security_id session_date:d currency close_usd:n source_id "
                   "authorization_id unit_factor:i ex_date:d restriction"),
    "fact_valuation": ("valuation_id", "valuation_id financial_id method_id scenario_id policy_id adjustment_id "
                       "eligible:b reason eps:n book:n flat:n residual:n fade:n years:i"),
    "fact_comparison": ("valuation_id", "valuation_id quote_id age_days:i age_band later_filing:b price_hold "
                        "unit_factor:i close_usd:n flat:n fade:n flat_margin:n fade_margin:n growth:n low_growth:n "
                        "high_growth:n growth_hold tier:i rationale"),
    "fact_change": ("from_id to_id", "from_id to_id movement basis_changed:b price_effect:n "
                    "earnings_effect:n flat_gap_change:n fade_gap_change:n growth_change:n"),
}


def columns(name):
    return [tuple((field + ":s").split(":")[:2]) for field in TABLES[name][1].split()]


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


class Sink:
    def __init__(self, folder):
        self.folder = folder
        self.streams = {}
        self.writers = {}
        self.seen = {}

    def put(self, name, *row):
        if name not in self.streams:
            handle = (self.folder / (name + ".csv")).open("x", newline="", encoding="utf8")
            self.streams[name] = handle
            self.writers[name] = csv.writer(handle)
        if name.startswith("dim_") or name == "fact_observation":
            previous = self.seen.setdefault(name, {})
            if row[0] in previous:
                require(previous[row[0]] == row, "inconsistent key in " + name)
                return
            previous[row[0]] = row
        self.writers[name].writerow([r"\N" if x is None else x for x in row])

    def close(self):
        for f in self.streams.values():
            f.close()


def check(db):
    for name, (key, _) in TABLES.items():
        keys = key.split()
        test = " OR ".join(k + " IS NULL" for k in keys)
        require(not db.execute(f"SELECT 1 FROM {name} WHERE {test} LIMIT 1").fetchone(), "null key " + name)
        require(not db.execute(f"SELECT 1 FROM {name} GROUP BY {','.join(keys)} "
                               "HAVING count(*)>1 LIMIT 1").fetchone(), "duplicate " + name)
    owners = {key: name for name, (key, _) in TABLES.items() if " " not in key and name not in
              {"fact_adjustment", "fact_comparison"}}
    aliases = dict(annual_filing_id="filing_id", quarter_filing_id="filing_id",
                   from_id="valuation_id", to_id="valuation_id")
    for name in TABLES:
        for field, kind in columns(name):
            key = "date_day" if kind == "d" else aliases.get(field, field)
            owner = owners.get(key)
            if owner and name != owner:
                sql = (f"SELECT 1 FROM {name} c LEFT JOIN {owner} p ON c.{field}=p.{key} "
                       f"WHERE c.{field} IS NOT NULL AND p.{key} IS NULL LIMIT 1")
                require(not db.execute(sql).fetchone(), f"orphan {name}.{field}")
    require(not db.execute("SELECT 1 FROM fact_valuation v LEFT JOIN fact_adjustment a "
                           "USING(financial_id,adjustment_id) WHERE v.adjustment_id IS NOT NULL "
                           "AND a.financial_id IS NULL LIMIT 1").fetchone(), "orphan adjustment")
    require(not db.execute("SELECT 1 FROM fact_statement s JOIN fact_snapshot f USING(financial_id) "
                           "JOIN dim_filing g USING(filing_id) WHERE g.filed>=f.cutoff LIMIT 1").fetchone(),
            "future filing")
    require(not db.execute("SELECT 1 FROM fact_comparison c JOIN fact_price p USING(quote_id) "
                           "JOIN fact_valuation v USING(valuation_id) JOIN fact_snapshot s USING(financial_id) "
                           "WHERE p.security_id<>s.security_id OR p.session_date>s.cutoff OR "
                           "s.cutoff-p.session_date<>c.age_days OR (c.age_days>60 AND c.close_usd IS NOT NULL) "
                           "LIMIT 1").fetchone(), "invalid price context")


def publish(folder, book_options=None, attachments=None):
    import duckdb

    tables = folder / "parquet"
    tables.mkdir()
    stats = {}
    with duckdb.connect(str(folder / "platform.duckdb")) as db:
        db.execute("SET threads=4")
        db.execute("SET memory_limit='2GB'")
        for name in TABLES:
            fields = ",".join(f"{k} {TYPES[t]}" for k, t in columns(name))
            db.execute(f"CREATE TABLE {name} ({fields})")
            path = folder / (name + ".csv")
            if path.exists():
                db.execute(f"COPY {name} FROM {literal(path)} (FORMAT CSV, HEADER false, "
                           r"AUTO_DETECT false, NULL '\N', PARALLEL false)")
                path.unlink()
        dates = " UNION ".join(f"SELECT {field} AS dt FROM {name}" for name in TABLES
                               for field, typ in columns(name) if typ == "d" and name != "dim_date")
        db.execute("INSERT INTO dim_date SELECT dt,year(dt),quarter(dt),month(dt) FROM (" +
                   dates + ") WHERE dt IS NOT NULL")
        check(db)
        db.execute("""CREATE VIEW screening AS
            SELECT s.cik,s.symbol,f.cutoff,m.method_name,m.method_version,h.treatment,h.hurdle,
                   f.earnings_end,f.earnings_basis,v.eligible,v.reason,v.eps AS input_eps,v.eps/c.unit_factor AS eps_per_traded_unit,
                   v.book AS statement_book,v.book/c.unit_factor AS book_per_traded_unit,c.unit_factor,c.flat,c.fade,p.session_date,c.age_days,c.age_band,
                   c.later_filing,(c.age_days>0) AS intervening_events_unconfirmed,c.price_hold,c.close_usd,c.flat_margin,c.fade_margin,c.growth,
                   c.growth_hold,c.tier,c.rationale,v.valuation_id,v.financial_id
            FROM fact_valuation v JOIN dim_method m USING(method_id)
            JOIN dim_scenario h USING(scenario_id) JOIN fact_snapshot f USING(financial_id)
            JOIN dim_security s USING(security_id) JOIN fact_comparison c USING(valuation_id)
            LEFT JOIN fact_price p USING(quote_id)""")
        keys = {name: key for name, (key, _) in TABLES.items()}
        if book_options is not None:
            from . import book_review
            db.execute("BEGIN TRANSACTION")
            keys.update(book_review.populate(db, *book_options))
            db.execute("COMMIT")
        if attachments is not None:
            from . import unified_statements
            db.execute("BEGIN TRANSACTION")
            keys.update(unified_statements.populate(db, *attachments))
            db.execute("COMMIT")
        for name, key in keys.items():
            dest = tables / (name + ".parquet")
            db.execute(f"COPY (SELECT * FROM {name} ORDER BY {','.join(key.split())}) "
                       f"TO {literal(dest)} (FORMAT PARQUET, COMPRESSION SNAPPY)")
            query = f"SELECT * FROM read_parquet({literal(dest)})"
            for left, right in [(f"SELECT * FROM {name}", query), (query, f"SELECT * FROM {name}")]:
                require(not db.execute(f"({left} EXCEPT ALL {right}) LIMIT 1").fetchone(),
                        "Parquet mismatch " + name)
            stats[name] = dict(rows=db.execute(f"SELECT count(*) FROM {name}").fetchone()[0],
                               key=key.split(), sha256=sha(dest))
        db.execute("CHECKPOINT")
    return stats
