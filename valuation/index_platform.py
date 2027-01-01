"""Build one private DuckDB and Parquet release from a local quarterly configuration."""
import argparse
import json
import tempfile
from pathlib import Path

from . import bulk_financials as foundation
from . import bulk_methods as methods
from . import index_quarterly as quarterly
from . import local_star as star
from . import screening_price as market
from .index_claims import require
from .index_screen import digest
from .index_sources import atomic, encoded, sha

VERSION = "local-platform-1"


def uid(*fields):
    return digest(encoded(fields))


def statements(put, snapshot, row, archive, roster_date):
    key = snapshot["financial"]
    identity = snapshot["identity"]
    c, security = identity["cik"], identity["security"]
    member = snapshot["sources"]["member"]
    source = uid(archive, c, member)
    put("dim_source", source, "SEC Companyfacts", archive, member, f"CIK{c}.json")
    put("dim_issuer", c, row["company"], row["sector"], row["industry"])
    put("dim_security", security, c, row["symbol"], row["classes"], roster_date)
    filings = {}

    def period(start, end, kind):
        pid = uid(start, end, kind)
        put("dim_period", pid, start, end, kind)
        return pid

    for slot, p in snapshot["periods"].items():
        acc = p["accession"]
        fid = uid(c, acc)
        filings[acc] = fid
        forms = {point["form"] for point in snapshot["facts"].values() if point["accession"] == acc}
        require(len(forms) <= 1, "ambiguous form")
        put("dim_filing", fid, c, acc, next(iter(forms), None), p["available"])
        for section, lines in p["statements"].items():
            for line in lines:
                field = line["field"]
                kind = "flow" if field in foundation.FLOW else "instant"
                pid = period(p["start"] if kind == "flow" else None, p["end"], kind)
                put("dim_metric", field, section, line["measure"], line["unit"], kind)
                put("fact_statement", line["id"], key, fid, pid, slot, field, line["standardized"], line["gap"])
                for link in line["facts"]:
                    put("bridge_evidence", line["id"], link)
    for oid, fact in snapshot["facts"].items():
        pid = period(fact["start"], fact["end"], "flow" if fact["start"] else "instant")
        put("fact_observation", oid, c, member, filings[fact["accession"]], pid, fact["taxonomy"],
            fact["tag"], fact["unit"], fact["value"], fact["ordinal"])
    fields = ("earnings_end earnings_filed earnings_basis income_basis ttm_income rolling_average eps "
              "book_per_share shares share_date common_equity_proxy share_basis equity_basis earnings_hold "
              "book_hold ttm_hold profile_id profile_status aliases_used")
    put("fact_snapshot", key, security, row["as_of"], source, snapshot["schema"], snapshot["version"],
        filings.get(row["annual_accession"]), filings.get(row["quarter_accession"]),
        *(row.get(k) for k in fields.split()))


def receipt(put, panel, c, view, security):
    quote = panel["quotes"].get(c)
    if not quote:
        return None
    spec, row = panel["spec"], view["row"]
    exact = panel["rows"][c]
    export = bool(spec["review"])
    source = "reviewed export" if export else "SEC settlement"
    authorization = panel["authorization"]
    locator = quote["locator"] if export else f'{quote["file"]}#{quote["line"]}'
    sid = uid(authorization, locator)
    sha256 = panel["hashes"][quote["file"]] if not export else panel["receipt_hash"]
    put("dim_source", sid, source, sha256, None, locator)
    qid = uid(security, quote["session"], sid, quote)
    factor = quote.get("split", 1)
    put("fact_price", qid, security, quote["session"], "USD", quote["close"], sid, authorization,
        factor, quote.get("ex_date"), exact["price_hold"])
    return dict(quote, quote_id=qid, hold=exact["price_hold"], factor=factor,
                filing=row.get("earnings_accession"), source_shares=row.get("shares"),
                block_from=panel["blocks"].get(c))


def compare(put, row, result, treatment, n, inputs, quote, link, policy, item):
    method = result["method"]
    name = method["name"]
    mid, scenario = uid(method), uid(treatment, n)
    put("dim_method", mid, name, method["version"], ",".join(method["required"]), method["scenario"])
    put("dim_scenario", scenario, treatment, n, n / 100)
    out = result["output"] or {}
    rid, value, fade = result["record"], out.get("value"), out.get("fade")
    eps, book = inputs["eps"], inputs["book_per_share"]
    put("fact_valuation", rid, result["financial"], mid, scenario, result["policy"],
        digest(encoded(item)) if treatment != "reported" else None, result["eligible"],
        result["reason"], eps, book, value, out.get("residual"), fade, result["assumptions"].get("years"))
    price, factor = link["price"], link["factor"]
    hold = link["price_hold"] or result["reason"]
    if hold:
        price = None
    bound = bool(quote and quote.get("ceiling"))
    if value is not None:
        value /= factor
    if fade is not None:
        fade = None if bound else fade / factor
    flat_margin = 1 - price / value if price and value else None
    fade_margin = 1 - price / fade if price and fade else None
    solution, tier = {}, None
    if price and name == "penman":
        proxy = "proxy" in row["share_basis"] or row["equity_basis"] == "parent proxy"
        width = "cover bound" if bound else "cover" if proxy else "annual"
        solution = quarterly.investment.iv.solve(book / factor, eps / factor, price, n, width)
        tier = quarterly.scenarios.research(dict(fade_margin=fade_margin, flat_margin=flat_margin,
                                                earnings_basis=row["earnings_basis"], margin=policy.margin))
    growth = solution.get("growth")
    put("fact_comparison", rid, quote and quote["quote_id"], link["age"], link["band"],
        link["later_filing"], hold, factor, price, value, fade, flat_margin, fade_margin, growth,
        solution.get("low"), solution.get("high"), (solution.get("hold") or hold) if name == "penman" else "not applicable", tier and tier[0], tier and tier[1])
    return dict(id=rid, flat=value, fade=fade, growth=growth, price=price, factor=factor,
                tier=tier and tier[0], hold=hold, shares=row.get("shares"), basis=row["earnings_basis"],
                cutoff=row["as_of"], ex_date=quote and quote.get("ex_date"))


def transition(put, old, new, name):
    def convert(x):
        return dict(as_of=x["cutoff"], close=x["price"], tier=x["tier"],
                    scenario_hold=x["hold"] or (name == "penman" and not x["fade"]))
    split = new["factor"] if new["ex_date"] and old["cutoff"] < new["ex_date"] else 1
    aligned = bool(old["shares"] and new["shares"] and
                   .75 < new["shares"] * new["factor"] / (old["shares"] * old["factor"] * split) < 1.25)
    move = quarterly.movement(convert(old), convert(new), aligned) if name == "penman" else "reference"

    def delta(key):
        if aligned and old[key] is not None and new[key] is not None:
            return new[key] - old[key] / (1 if key == "growth" else split)

    price = delta("price")
    flat, fade = delta("flat"), delta("fade")
    put("fact_change", old["id"], new["id"], move, old["basis"] != new["basis"],
        -price if price is not None else None, flat if price is not None else None,
        flat - price if flat is not None and price is not None else None,
        fade - price if fade is not None and price is not None else None, delta("growth"))


def supplements(roster, path):
    """Reopen an optional previously reviewed SEC export. Its grant is checked again before publication."""
    if path is None:
        return {}, None
    from . import index_market

    control = quarterly.bulk.parse(path.read_text(encoding="utf8"))
    require(control["private"] is True and control["roster"] == roster.name
            and control["enabled"] is True, "disabled supplemental evidence")
    raw, grant = [(path.parent / control[k]).read_bytes() for k in ("items", "grants")]
    require(digest(raw) == control["items_hash"] and digest(grant) == control["grants_hash"],
            "changed supplemental evidence")
    items, grants = [quarterly.bulk.parse(x.decode("utf8")) for x in (raw, grant)]
    manifest, stocks, _ = index_market.frozen(roster)
    tickers = {s["symbol"]: s for s in stocks}
    result = {}
    for item in items:
        stock = tickers[item["symbol"]]
        session = item["date"]
        available = item["instrument"]["reviewed"][:10]
        c = stock["cik"]
        require(c not in result and quarterly.prices.last_session(quarterly.day(session)) == quarterly.day(session),
                "duplicate issuer or closed market")
        row = index_market.match(stock, item, grants, session, quarterly.day(manifest["cutoff"]))
        require(row.get("close") or row.get("hold") == "unresolved distribution", "unsupported export")
        checked = quarterly.bulk.resolve(item, grants, policy=quarterly.bulk.POLICY)
        require(checked.get("close"), "no supported close")
        source = item["receipts"][0]["locator"]
        result[c] = dict(cik=c, symbol=stock["symbol"], company=stock["company"], session=session,
                         available=available, close=checked["close"], factor=1, source_shares=None,
                         hold="" if row.get("close") else "unresolved distribution",
                         quote_id=uid(item), source_id=uid(control, source), locator=source,
                         archive=control["items_hash"], authorization=uid(control))
    return result, digest(encoded(control))


def available(candidates, withdrawn, direct, stamp):
    if withdrawn:
        candidates.clear()
    if direct:
        candidates.append(direct)
    return market.choose(candidates, stamp)


def project(sink, panels, raw_cache, registry, supplemental=None, ceilings=None):
    put = sink.put
    policy = quarterly.scenarios.Policy()
    # Members sharing a source archive are decompressed once across all cutoffs.
    by_source = {}
    for panel in panels:
        by_source.setdefault(panel["source"], panel)
    iterators = {}
    for source, p in by_source.items():
        members = {c: entry["source"] for c, entry in p["inputs"].items()}
        iterators[source] = foundation.observations(p["spec"]["facts"], raw_cache, members)
    for c in panels[0]["inputs"]:
        raw = {}
        for source, it in iterators.items():
            cik, points = next(it)
            require(cik == c, "different issuer sequence")
            raw[source] = foundation.index_points(points)
        candidates, previous = [], {}
        extra = (supplemental or {}).get(c)
        for panel in panels:
            data = panel["inputs"][c]
            stamp = panel["spec"]["cutoff"]
            view = data["views"][stamp]
            row = view["row"]
            indexed = raw[panel["source"]]
            snap = foundation.snapshot(view, data["source"], data["profiles"], indexed)
            key = snap["financial"]
            statements(put, snap, row, panel["source"], panel["roster_date"])
            for flag in panel["flags"][c]:
                amounts = [flag[k] for k in ("annual", "current", "comparative", "ttm")]
                put("fact_signal", key, flag["tag"], *(None if x == "conflict" else x for x in amounts),
                    "conflict" in amounts)
            item = panel["items"].get(c)
            if item:
                put("fact_adjustment", key, digest(encoded(item)), item["kind"], item["usd"],
                    item["description"], item["source"])
            if extra and extra["available"] <= stamp:
                put("dim_source", extra["source_id"], "SEC reviewed", extra["archive"], None, extra["locator"])
                put("fact_price", extra["quote_id"], snap["identity"]["security"], extra["session"], "USD",
                    extra["close"], extra["source_id"], extra["authorization"], 1, None, extra["hold"])
                candidates.append(extra)
                extra = None
            # Never resurrect an older price through a withdrawn review or settlement grant.
            direct = receipt(put, panel, c, view, snap["identity"]["security"])
            quote = available(candidates, panel.get("withdrawn"), direct, stamp)
            splits = {end for (_, filed, end), group in indexed.items() if filed < stamp and
                      any(x["tag"].startswith("StockholdersEquityNoteStockSplit") and x["value"] != 1
                          for x in group)}
            link = market.link(view, quote, splits)
            if ceilings is not None and quote and quote.get("ceiling"):
                ceilings.add(key)
            for treatment, n, inputs, result in methods.run(snap, item, quarterly.RATES, policy, registry):
                name = result["method"]["name"]
                comparison = compare(put, row, result, treatment, n, inputs, quote, link, policy, item)
                if treatment == "reported":
                    if (name, n) in previous:
                        transition(put, previous[name, n], comparison, name)
                    previous[name, n] = comparison


def build(config, out, selection=None, supplement=None, *, book_review=False, statements_config=None):
    batch = None
    if statements_config is not None:
        from . import statement_intake, unified_statements
        document_plan = quarterly.bulk.parse(statements_config.read_text(encoding="utf8"))
        batch = statement_intake.build(document_plan, lambda name: (statements_config.parent / name).read_bytes())
    registry = methods.ENGINES
    if selection is not None:
        require(selection and len(selection) == len(set(selection)) and set(selection) <= registry.keys(),
                "unknown or repeated method")
        registry = {k: registry[k] for k in sorted(selection)}
    if book_review:
        require({"penman", "capitalization"} <= registry.keys(), "book review needs both methods")
    require(not out.exists() or not any(out.iterdir()) or (out / VERSION).is_file(),
            "use a dedicated private platform directory")
    quarterly.investment.refresh.persist(out / VERSION, VERSION.encode())
    panels = []
    plan = quarterly.bulk.parse(config.read_text(encoding="utf8"))
    roster = config.parent / plan["roster"]
    extra, supplemental_key = supplements(roster, supplement)
    roster_date = quarterly.investment.frozen(roster)[0]["roster_as_of"]

    def collect(spec, inputs, source, quotes, items, approval, flags, rows):
        blocks, hashes, receipt_hash = {}, {}, None
        if quotes and spec["permission"]:
            hashes = approval["files"]
            signed = quarterly.prices.read_policy(spec["permission"], roster.name, hashes, spec["cutoff"][:7])
            require(signed and digest(encoded(signed[0])) == approval["approval"], "changed price approval")
            blocks = {a["cik"]: a.get("block_from") for a in signed[1]["entries"].values()}
        elif quotes:
            grant = quarterly.bulk.parse(spec["review"].read_text(encoding="utf8"))
            require(digest(encoded(grant)) == approval, "changed export approval")
            receipt_hash = grant["digest"]
        withdrawn = bool(spec["permission"] or spec["review"]) and not approval
        panels.append(dict(spec=spec, inputs=inputs, source=source, quotes=quotes, items=items, withdrawn=withdrawn,
                           authorization=digest(encoded(approval)), flags=flags, rows=rows, blocks=blocks,
                           hashes=hashes, receipt_hash=receipt_hash, roster_date=roster_date))

    with tempfile.TemporaryDirectory(dir=out) as tmp:
        folder = Path(tmp) / "release"
        folder.mkdir()
        stats = {}

        def stage():
            sink = star.Sink(folder)
            ceilings = set() if book_review else None
            try:
                project(sink, panels, out / "raw", registry, extra, ceilings)
            finally:
                sink.close()
            options = None
            if book_review:
                options = ({p["source"]: p["spec"]["facts"] for p in panels}, ceilings)
            attachments = None
            if batch is not None:
                attachments = (batch, {p["source"]: p["spec"]["facts"] for p in panels})
            stats.update(star.publish(folder, options, attachments))

        strict = quarterly.run(config, out / "quarterly", collect=collect, stage=stage)
        require(quarterly.bulk.parse(config.read_text(encoding="utf8")) == plan, "configuration changed")
        require(supplements(roster, supplement)[1] == supplemental_key, "changed supplemental grant")
        manifest = dict(version=VERSION, roster=roster.name, roster_date=roster_date, supplement=supplemental_key,
                        quarterly=strict["id"], price_policy="dated-screen-1", tables=stats,
                        methods=sorted(registry), periods=list(strict["periods"]))
        if book_review:
            from .book_review import VERSION as review_version
            manifest["book_review"] = review_version
        if batch is not None:
            require(quarterly.bulk.parse(statements_config.read_text(encoding="utf8")) == document_plan,
                    "changed statement configuration")
            for item in document_plan["packages"].values():
                for role, path in item["files"].items():
                    require(sha(statements_config.parent / path) == item["spec"]["hashes"][role],
                            "changed statement bytes")
            manifest["statements"] = dict(version=unified_statements.VERSION,
                                          batch=digest(encoded(batch)), supplied=len(batch["periods"]))
        key = digest(encoded(manifest))
        target = out / "runs" / key
        target.parent.mkdir(exist_ok=True)
        if target.exists():
            saved = json.loads((target / "manifest.json").read_bytes())
            require(saved.pop("database_sha256") == sha(target / "platform.duckdb") and saved == manifest
                    and all(sha(target / "parquet" / (name + ".parquet")) == row["sha256"]
                            for name, row in stats.items()), "corrupt existing release")
        else:
            atomic(folder / "manifest.json", encoded(dict(manifest, database_sha256=sha(folder / "platform.duckdb"))))
            folder.rename(target)
        atomic(out / "latest", (key + "\n").encode())
    return target


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--methods", nargs="+", choices=sorted(methods.ENGINES))
    parser.add_argument("--supplement", type=Path)
    parser.add_argument("--book-review", action="store_true",
                        help="Add separately labeled book proxies, bounds and deficit sensitivities")
    parser.add_argument("--statements", type=Path,
                        help="Join a pinned statement-intake manifest and add unpriced annual sensitivities")
    args = parser.parse_args()
    print(build(args.config, args.out, args.methods, args.supplement,
                book_review=args.book_review, statements_config=args.statements))


if __name__ == "__main__":
    main()
