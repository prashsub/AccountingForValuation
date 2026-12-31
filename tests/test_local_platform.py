"""Contract tests for the private analytical projection."""
import pytest

from valuation import bulk_financials as financial
from valuation import bulk_methods as methods
from valuation import screening_price as market


def test_missing_and_conflicting_facts_never_become_zero():
    assert financial.select([], "USD") == (None, "absent")
    a = dict(unit="USD", value=0, start=None)
    assert financial.select([a, a], "USD") == (0, "reported")
    assert financial.select([a, dict(a, value=1)], "USD")[0] is None
    assert financial.select([a], "shares")[0] is None


def test_age_boundaries_and_future_quotes():
    for days, category in [(0, "recent"), (7, "recent"), (8, "acceptable"), (30, "acceptable"),
                           (31, "indicative"), (60, "indicative"), (61, "historical"),
                           (90, "historical"), (91, "refresh")]:
        assert market.band(days) == category
    with pytest.raises(ValueError):
        market.band(-1)

def test_price_preference_preserves_dates_and_never_hides_an_event():
    identity = dict(cik="1", symbol="X", company="Example")
    row = dict(identity, as_of="2026-12-30", annual_filed="2026-11-20", shares=100,
               classes=1, earnings_hold="", book_hold="", ttm_hold="")
    view = dict(row=row, years=[dict(end="2026-09-30", values={"basic_shares": 100})], counts=[])
    quote = dict(identity, session="2026-11-12", close="50.00", source_shares=100, hold="", factor=1)
    future = dict(quote, session="2026-12-31")
    assert market.choose([quote, future], row["as_of"]) == quote
    assert market.choose([future], row["as_of"]) is None
    with pytest.raises(ValueError):
        market.choose([quote, quote], row["as_of"])
    assert market.link(view, quote, set()) == dict(
        age=48, band="indicative", price=50., price_hold="", factor=1, later_filing=True)
    assert market.link(view, quote, {"2026-11-20"})["price"] is None
    for changed in [dict(block_from="2026-12-02"), dict(source_shares=20), dict(hold="detached"),
                    dict(session="2026-10-30"), dict(session="2026-09-28")]:
        assert market.link(view, dict(quote, **changed), set())["price"] is None
    held = dict(quote, session=row["as_of"], hold="detached")
    assert market.link(view, market.choose([quote, held], row["as_of"]), set())["price"] is None
    assert quote["session"] == "2026-11-12"


def test_bulk_method_selection_and_missing_book():
    snap = dict(schema=financial.SCHEMA, financial="sample", cutoff="2026-12-30",
                identity=dict(security="1:X", cutoff="2026-12-30"),
                inputs=dict(eps=8, book_per_share=40, earnings_hold="", book_hold=""))
    params = dict(rate=.10, years=5)
    result = methods.execute(methods.ENGINES["penman"], snap, params)
    cap = methods.execute(methods.ENGINES["capitalization"], snap, dict(rate=.10))
    assert result["record"] != cap["record"] and result["financial"] == cap["financial"]
    assert result["output"]["value"] == pytest.approx(cap["output"]["value"])
    assert 40 < result["output"]["fade"] < 80
    snap["inputs"].update(book_per_share=None, book_hold="unknown")
    assert methods.execute(methods.ENGINES["penman"], snap, params)["reason"] == "unknown"
    assert cap == methods.execute(methods.ENGINES["capitalization"], snap, dict(rate=.10))
    with pytest.raises(ValueError):
        methods.execute(methods.ENGINES["capitalization"], snap, params)


def test_scoped_caption_rejects_later_context_and_retains_locator():
    row = dict(cik="1", symbol="X", as_of="2026-12-30", quarter_accession="q",
               quarter_filed="2026-11-12", quarter_end="2026-09-30", earnings_basis="annual",
               aliases_used="basic_eps=EarningsPerShareBasicAndDiluted")
    facts = [["us-gaap", "EarningsPerShareBasicAndDiluted", "USD/shares", 1, "q", "10-Q",
              "2026-11-12", "2026-07-01", "2026-09-30", 2, "Q3"]]
    source = financial.index_points(facts)
    snap = financial.snapshot(dict(row=row, years=[]), "raw", [], source)
    lines = snap["periods"]["quarter"]["statements"]["income"]
    line = next(x for x in lines if x["measure"] == "eps")
    assert line["standardized"] == 2 and snap["facts"][line["facts"][0]]["ordinal"] == 1
    with pytest.raises(ValueError):
        financial.snapshot(dict(row=dict(row, as_of="2026-11-12"), years=[]), "raw", [], source)


def test_parquet_roundtrip_and_orphan_rejection(tmp_path):
    import duckdb
    from valuation import local_star

    sink = local_star.Sink(tmp_path)
    sink.put("dim_issuer", "0000000001", "Test, Inc.", "A", "B")
    sink.put("dim_security", "1:X", "0000000001", "X", 1, "2026-11-12")
    sink.close()
    metadata = local_star.publish(tmp_path)
    assert metadata["dim_issuer"]["rows"] == metadata["dim_date"]["rows"] == 1
    with duckdb.connect(str(tmp_path / "platform.duckdb")) as db:
        assert db.execute("select cik from dim_issuer").fetchone()[0] == "0000000001"
        db.execute("delete from dim_issuer")
        with pytest.raises(ValueError, match="orphan"):
            local_star.check(db)

def test_custom_engine_isolated_and_versioned():
    from valuation.method_contract import Method
    from valuation.index_scenarios import Policy

    def example(snapshot, options):
        price = snapshot["inputs"].pop("eps") / options["rate"]
        return {"value": price}

    spec = Method("test", "1", ("eps",), ("rate",), "reference")
    engines = {"test": methods.Engine(spec, example), "capitalization": methods.ENGINES["capitalization"]}
    snap = dict(schema=financial.SCHEMA, financial="test-id", cutoff="2026-11-12",
                identity=dict(security="1:X", cutoff="2026-11-12"), inputs=dict(eps=8))
    a, b = list(methods.run(snap, None, [10], Policy(), engines))
    assert a[-1]["output"] == b[-1]["output"] and a[-1]["record"] != b[-1]["record"]
    assert snap["inputs"] == {"eps": 8}


def test_cover_date_and_inconsistent_earnings_fail_closed():
    row = dict(cik="1", symbol="X", as_of="2026-12-30", quarter_accession="q",
               quarter_filed="2026-11-12", quarter_end="2026-09-30", earnings_basis="annual",
               earnings_filed="2026-11-12", book_accession="q", share_basis="cover proxy",
               share_date="2026-10-31")
    facts = [["dei", "EntityCommonStockSharesOutstanding", "shares", 0, "q", "10-Q",
              "2026-11-12", None, "2026-10-31", 100, "Q3"]]
    snap = financial.snapshot(dict(row=row, years=[]), "id", [], financial.index_points(facts))
    assert snap["periods"]["cover"]["end"] == row["share_date"]
    assert snap["periods"]["cover"]["statements"]["balance"][0]["standardized"] == 100
    data = dict(earnings_basis="annual", eps=8)
    periods = dict(annual=dict(statements=dict(income=[dict(field="basic_eps", standardized=7)])))
    with pytest.raises(ValueError, match="earnings mismatch"):
        financial.reconcile({}, periods, data)


def test_aged_price_cannot_cross_a_withdrawn_grant_or_duplicate():
    from valuation import index_platform

    old = dict(session="2026-11-12", close="10.00")
    assert index_platform.available([old], False, None, "2026-12-30") == old
    pool = [old]
    assert index_platform.available(pool, True, None, "2026-12-30") is None and not pool
    assert index_platform.available(pool, False, None, "2027-01-04") is None
