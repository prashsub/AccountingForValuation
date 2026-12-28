from valuation.output_dependencies import LEAVES, evaluate, experiment, quarter


def test_price_and_settlement_do_not_change_frozen_anchor():
    audit = experiment(LEAVES, ["close", "settlement"])
    assert "anchor" not in audit["joint"]
    assert "settlement_trace" in audit["joint"]
    assert "inversion" in audit["joint"]
    assert "matched" in audit["single"]["close"]
    assert audit["restored"]


def test_shared_gaps_and_unknown_endpoints():
    result = evaluate(LEAVES - {"book", "units"})
    assert set(result["duration"]) == {"book", "units"}
    assert "units" not in result["charge"]
    assert quarter(None, [], None)["state"] == "unmeasured"
    assert quarter(None, [None], None)["residual"] is None
