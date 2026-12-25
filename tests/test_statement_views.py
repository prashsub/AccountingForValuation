"""Format, context and representation tests only. No invented financial balances."""

import pytest

from valuation import ledger_facts


def test_registry_is_scoped_and_explicit_zero_is_not_missing():
    registry = "http://www.xbrl.org/inlineXBRL/transformation/2022-02-16"
    assert ledger_facts.supported(registry, "num-dot-decimal", True)
    assert not ledger_facts.supported(registry, "num-dot-decimal", False)
    assert not ledger_facts.supported(registry + "-other", "num-dot-decimal", True)
    assert not ledger_facts.supported(registry, "num-comma-decimal", True)
    assert ledger_facts.numeric("—", "fixed-zero", None, "0") == "0"
    with pytest.raises(ValueError):
        ledger_facts.numeric("", "fixed-zero", None, "0")


def test_unit_representation_and_exact_concept_names():
    from valuation.annual_notes import USD, X
    from valuation.statement_views import gaap, same_units

    unit = X + "unit"
    assert same_units([(unit, USD)], [[unit, USD]])
    assert not same_units([(unit, USD)], [[unit, X + "shares"]])
    assert not same_units(None, [[unit, USD]])
    assert gaap("{http://fasb.org/us-gaap/2024}Assets") == "Assets"
    assert not gaap("{http://fasb.org/us-gaap/extension}Assets")
    assert not gaap("{http://example.org/2024}Assets")
