import pytest

from valuation import book_review as review
from valuation.index_platform import build


def test_does_not_assume_a_zero_minority():
    result = review.equity({"total_equity": 100}, review.MISSING, False)
    assert result == {"approach": "consolidated ceiling", "ceiling": 100}
    with pytest.raises(ValueError):
        review.equity({"total_equity": -10}, review.MISSING, False)


def test_reported_parent_and_discrepancy_limit():
    facts = dict(total_equity=110.5, minority=10, parent_equity=100)
    assert review.equity(facts, review.CONFLICT, False)["equity"] == 100
    assert review.equity(facts, review.CONFLICT, True)["ceiling"] == 100
    with pytest.raises(ValueError, match="discrepancy"):
        review.equity(dict(facts, minority=9.99), review.CONFLICT, False)


def test_prior_claim_survives_absent_current_observations():
    for hold in review.PREFERRED:
        result = review.equity({"parent_equity": 100}, hold, False)
        assert result == {"approach": "parent ceiling", "ceiling": 100}
    with pytest.raises(ValueError):
        review.equity({"parent_equity": -1}, review.MISSING, True)


def test_net_count_needs_both_corroborators():
    facts = dict(closing_shares=130, issued_shares=130, treasury_shares=30, basic_shares=101)
    assert review.shares(facts, 102, review.SHARES)[0] == 100
    for cover in (None, 120):
        with pytest.raises(ValueError):
            review.shares(facts, cover, review.SHARES)
    with pytest.raises(ValueError):
        review.shares(dict(facts, basic_shares=130), 102, review.SHARES)
    with pytest.raises(ValueError):
        review.shares(dict(facts, basic_shares=100.25), 102, review.SHARES)


def test_stable_average_never_replaces_conflicting_observations():
    facts = dict(basic_shares=100, annual_mean=99, rolling_mean=101)
    assert review.shares(facts, None, review.MISSING)[0] == 100
    for change in (dict(rolling_mean=None), dict(annual_mean=75), dict(rolling_mean=120),
                   dict(issued_shares=10, treasury_shares=20)):
        with pytest.raises(ValueError):
            review.shares(dict(facts, **change), None, review.MISSING)


def case(**changes):
    return dict(dict(input_eps=4, close_usd=50, unit_factor=1, price_hold=None,
                     hurdle=10, restricted=False), **changes)


def test_bound_never_becomes_a_point_or_a_fade():
    for record, restricted in [({"approach": "parent ceiling", "upper_book": 10}, False),
                               ({"approach": "parent proxy", "book": 10}, True)]:
        result = review.sensitivity(record, case(restricted=restricted))
        assert result["low"] < result["high"] and result["growth"] is None
        assert "anchor" not in result and "fade" not in result
        assert review.sensitivity(record, case(close_usd=10, restricted=True))["hold"]
    assert review.sensitivity(dict(approach="parent ceiling", upper_book=60), case())["hold"]


def test_signed_stockholders_deficit_stays_out_of_positive_model():
    record = dict(approach="signed deficit", book=-10)
    result = review.sensitivity(record, case())
    assert result["residual"] == 5
    assert result["deficit_low"] < .10 - 5 / 60 < result["deficit_high"]
    assert not {"growth", "anchor", "low", "fade"} & result.keys()
    assert review.sensitivity(record, case(restricted=True))["hold"]
    assert review.sensitivity(record, case(close_usd=.001))["hold"]


def test_hold_or_missing_price_blocks_all_inversions():
    for record in [dict(approach="signed deficit", book=-10), dict(approach="parent proxy", book=10),
                   dict(approach="parent ceiling", upper_book=10)]:
        for values in [case(price_hold="blocked"), case(close_usd=None)]:
            result = review.sensitivity(record, values)
            assert result["hold"] and not {"growth", "low", "deficit_low"} & result.keys()


def test_price_units_and_strict_positive_book_calculation():
    record = dict(approach="parent proxy", book=10)
    one = review.sensitivity(record, case())
    two = review.sensitivity(record, case(close_usd=25, unit_factor=2))
    assert two["anchor"] == one["anchor"] / 2 == 20
    assert two["growth"] == pytest.approx(one["growth"])
    assert 5 + two["residual"] / (.1 - two["growth"]) == pytest.approx(25)


def test_requires_comparison_method_before_accessing_inputs(tmp_path):
    with pytest.raises(ValueError, match="both methods"):
        build(tmp_path / "missing", tmp_path, ["penman"], book_review=True)

def test_no_receipt_or_override_fallback():
    row = dict(book_hold=review.MISSING, profile_status="scoped policy")
    assert review.assess(row, {}, {})["hold"] == "requires issuer rule review"
    row["book_hold"] = "cover share conflict"
    assert review.assess(row, {}, {})["approach"] == "held"


def test_recheck_uses_dated_cover_and_wider_senior_evidence():
    point = dict(accn="q", form="10-Q", filed="2026-11-12", end="2026-10-31", val=100)
    evidence = dict(units={"shares": [point]})
    senior = dict(units={"USD": [dict(point, end="2026-09-30", val=1)]})
    doc = {"facts": {"us-gaap": {"PreferredStockDividendsIncomeStatementImpact": senior},
                     "dei": {"EntityCommonStockSharesOutstanding": evidence}}}
    row = dict(annual="a", form="10-Q", accession="q", filed="2026-11-12",
               cutoff="2026-11-13", earnings_end="2026-09-30")
    assert review.checks(doc, row) == (("2026-10-31", 100), "PreferredStockDividendsIncomeStatementImpact")
    with pytest.raises(ValueError, match="unavailable"):
        review.checks(doc, dict(row, cutoff=row["filed"]))
    evidence["units"]["shares"].append(dict(point, val=200))
    with pytest.raises(ValueError, match="multiple cover"):
        review.checks(doc, row)


def test_empty_extension_is_opt_in_and_queryable(tmp_path):
    import duckdb
    from valuation import local_star

    tables = local_star.publish(tmp_path, ({}, set()))
    assert tables["fact_book_review"]["rows"] == tables["fact_book_case"]["rows"] == 0
    with duckdb.connect(str(tmp_path / "platform.duckdb"), read_only=True) as db:
        assert db.execute("SELECT * FROM book_screening").fetchall() == []

def test_balance_amounts_survive_database_binding_exactly():
    from decimal import Decimal
    import duckdb

    with duckdb.connect() as db:
        db.execute("CREATE TABLE amounts(equity DECIMAL(38,10))")
        raw = Decimal("123456789012.0100000000")
        result = review.equity(dict(parent_equity=raw), review.CONFLICT, False)
        review.write_rows(db, "amounts", [result])
        assert db.execute("SELECT equity FROM amounts").fetchone()[0] == raw
