"""Observed annual role metadata. No issuer authorization or eligible feed."""

import pytest

from valuation.annual_provider import authorize, select


def test_signed_outside_loss_is_consumed_only_at_original_scope():
    # FY 2024, 0000018230-25-000008. Negative outside profit increases parent earnings.
    doc = dict(start="2024-01-01", end="2024-12-31", facts=[])
    source = dict(
        field="outside",
        start=doc["start"],
        end=doc["end"],
        concept="us-gaap_NetIncomeLossAttributableToNoncontrollingInterest",
        label="MinorityInterestIncomeExpense",
        scope="entity",
        basis="raw",
        unit="USD",
        role="IncomeStatement",
        value="-4000000",
        sign=1,
        scale=0,
        decimals=-6,
        refs=["0000018230-25-000008"],
    )
    expected = dict(outside="-4000000")
    values, trace = select(doc, [source], expected)
    assert values == expected and trace["outside"]["observations"] == [source]
    assert select(doc, [], expected)[1]["outside"]["status"] == "filing"
    for change in (
        dict(scope="segment"),
        dict(sign=-1),
        dict(sign=True),
        dict(unit="shares"),
        dict(decimals=None),
        dict(start=doc["end"]),
        dict(role="CashFlowStatement"),
        dict(refs=[]),
        dict(value="4000000"),
        dict(label="NetIncome"),
        dict(concept="us-gaap_NetIncomeLoss"),
    ):
        with pytest.raises(ValueError):
            select(doc, [dict(source, **change)], expected)
    with pytest.raises(ValueError):
        select(doc, [source, dict(source, value="4000000")], expected)


def test_revocation_precedes_annual_export_lookup():
    with pytest.raises(ValueError, match="permission"):
        authorize(dict(metrics_allowed=False), None, None, None)
