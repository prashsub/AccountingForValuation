"""Behavioral tests for method selection over missing or unsupported inputs."""

import pytest


@pytest.mark.parametrize("bad", ["0", "-0.01", "NaN", "Infinity", "not a rate"])
def test_capitalization_requires_positive_finite_rate(bad):
    from valuation.capitalization import required_return

    with pytest.raises(ValueError):
        required_return(bad)


def test_unknown_version_does_not_replace_other_method():
    from valuation.platform_methods import select

    evaluate = select(["capitalization@unknown", "penman"], None, None)
    results = evaluate(None, {}, {"cutoff": "2025-12-19"}, {"issues": []}, {}, None, None)
    assert results["capitalization"]["reason"] == "Unsupported method version."
    assert results["penman"]["reason"] == "No financial snapshot."
    assert not any(x["eligible"] or x["record"] for x in results.values())


def test_reference_selection_is_explicit():
    from valuation.platform_methods import select

    with pytest.raises(ValueError):
        select(["penman", "penman"], None, None)
    with pytest.raises(ValueError):
        select(["unregistered"], None, None)


def test_reference_rejects_nonfinancial_and_partial_inputs():
    from valuation.capitalization import calculate

    for field in ("price", "market", "forecast", "anchors", "quote"):
        with pytest.raises(ValueError, match="non-financial"):
            calculate({field: None}, {})
    with pytest.raises(ValueError, match="Reconcile"):
        calculate(dict(schema="statements-1", status="partial"), {})


def test_selected_reference_requires_no_valuation_or_parser_imports():
    import subprocess
    import sys

    subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
from valuation.platform_methods import select
select(["capitalization"],None,None)
for name in sys.modules:
    if name.startswith('valuation.'):
        assert name.split('.')[1] in {'platform_methods','financial_inventory','financial_platform','financial_reader','financial_store','onboarding','capitalization','method_contract','history','intake_coverage'},name
""",
        ],
        check=True,
    )
