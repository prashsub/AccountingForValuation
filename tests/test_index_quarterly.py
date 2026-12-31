"""Offline regression tests for period boundaries and opportunity attribution."""
import pytest

from valuation import index_quarterly as quarterly


def example():
    return dict(cik="1", symbol="X", as_of="2026-09-30", annual_accession="a",
                quarter_accession="q", earnings_accession="q", earnings_basis="TTM",
                earnings_end="2026-06-30", shares=100, split=1, close=60, eps=8, flat=80,
                book=40, fade=50, flat_limit=64, fade_limit=40, tier=3,
                growth_10=.01, fade_margin=-.2, scenario_hold="", treatment="reported",
                tested_tier=3, tested_hold="", price_hold="")


def test_price_loss_is_not_a_shortlist_exit():
    old = example()
    new = dict(old, as_of="2026-12-30", close=None, price_hold="no quote", tier=None,
               fade_margin=None, growth_10=None, fade_limit=45)
    change = quarterly.change(old, new)
    assert change["movement"] == "lost comparison"
    assert change["price_effect"] is None and change["fade_limit_change"] == 5
    assert quarterly.change(dict(new, as_of=old["as_of"]), dict(old, as_of=new["as_of"]))[
        "movement"] == "gained comparison"
    with pytest.raises(ValueError):
        quarterly.change(new, old)


def test_align_units_and_reconcile_gap():
    old = example()
    new = dict(old, as_of="2026-12-30", quarter_accession="next", earnings_accession="next",
               earnings_end="2026-09-30", close=26, split=2, flat=45, eps=4.5, book=22,
               fade=28, fade_margin=1-26/28, flat_limit=36, fade_limit=22.4, tier=2,
               shares=200, ex_date="2026-11-20")
    result = quarterly.change(old, new)
    assert result["movement"] == "improved" and result["filing_changed"]
    assert result["price_effect"] == 4 and result["earnings_effect"] == 5
    assert result["flat_gap_change"] == 9 and result["fade_gap_change"] == 7
    assert quarterly.change(old, dict(new, split=1))["movement"] == "unit review"
    assert quarterly.change(old, dict(new, tier=None))["movement"] == "exited"
    assert quarterly.change(old, dict(new, tier=None, scenario_hold="held"))[
        "movement"] == "lost comparison"

def test_earnings_signal_only_uses_exact_statement_contexts():
    from valuation.index_income_checks import signals

    annual = dict(accession="a", start="2025-01-01", end="2025-12-31", filed="2026-02-02")
    row = dict(example(), earnings_hold="", current_ytd_start="2026-01-01",
               earnings_filed="2026-08-01", prior_ytd_end="2025-06-30")
    fy = dict(accn="a", start=annual["start"], end=annual["end"], filed=annual["filed"],
              form="10-K", val=12)
    ytd = dict(accn="q", start=row["current_ytd_start"], end=row["earnings_end"],
               filed=row["earnings_filed"], form="10-Q", val=40)
    prior = dict(ytd, start=annual["start"], end=row["prior_ytd_end"], val=16)

    def screen(points):
        return signals(row, [annual], {"GainLossOnSaleOfBusiness": {"units": {"USD": points}}})

    assert screen([dict(ytd, accn="later"), dict(ytd, filed=row["as_of"])]) == []
    assert screen([fy, ytd])[0]["ttm"] is None
    assert screen([fy, ytd, prior, dict(prior, val=17)])[0]["comparative"] == "conflict"
    assert screen([fy, ytd, prior, prior])[0]["ttm"] == 36
    assert row["eps"] == 8


def test_transition_distinguishes_scenario_and_coverage_changes():
    old = example()
    new = dict(old, as_of="2026-12-30", treatment="net", tested_tier=None)
    change = quarterly.change(old, new)
    assert change["movement"] == "retained" and change["tested_movement"] == "treatment changed"
    assert quarterly.change(dict(old, tier=None), new)["movement"] == "entered"
    assert quarterly.change(dict(old, tier=1), new)["movement"] == "weakened"
    assert quarterly.change(dict(old, tier=None), dict(new, tier=None))["movement"] == "outside"
    with pytest.raises(ValueError):
        quarterly.change(old, dict(new, cik="2"))


def test_configuration_rejects_mixed_sources_and_unpinned_adjustments(tmp_path):
    spec = quarterly.inputs_for(tmp_path, dict(cutoff="2026-12-30", facts="zip",
                                              review="export", permission="settlement"))
    with pytest.raises(ValueError, match="pricing path"):
        quarterly.evidence(None, spec, {}, "id")
    source = tmp_path / "items.json"
    source.write_text("{}")
    with pytest.raises(ValueError, match="income evidence"):
        quarterly.evidence(None, dict(spec, review=None, permission=None, adjustments=source), {}, "id")


def test_signal_artifact_does_not_depend_on_cache_key_order():
    fresh = dict(cik="0000001234", symbol="A", annual=1, tag="test")
    cached = dict(sorted(fresh.items()))
    expected = quarterly.assessment.table([cached])
    assert quarterly.signal_table({"A": [fresh]}) == expected
    assert quarterly.signal_table({"A": [cached]}) == expected
    assert quarterly.signal_table({"A": []}) == quarterly.assessment.table([])
