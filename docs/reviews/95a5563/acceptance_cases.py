"""Independent checks on the public disclosures in README.md. No eligible feed."""

from decimal import Decimal, localcontext

import pytest

from valuation.earnings import rates, repeat
from valuation.edgar import trailing
from valuation.ownership import tie
from valuation.quality import millions

HURDLES = ("0.08", "0.10", "0.12")


def test_rate_identity_survives_callers_decimal_context():
    with localcontext() as ctx:
        ctx.prec = 1
        observed = rates(HURDLES)
    assert observed == ["0.08", "0.1", "0.12"]


def test_reference_replays_in_another_decimal_context():
    args = Decimal(133749000000), Decimal(7427000000), HURDLES
    with localcontext() as ctx:
        ctx.prec = 28
        original = repeat(*args)
        ctx.prec = 9
        replay = repeat(*args)
        assert ctx.prec == 9
    assert len(original) == 3
    assert replay == original


@pytest.mark.parametrize(
    ("parts", "reported"),
    [
        ([100923, 173144, -5590], 268477),
        ([109095, 237731, -3347], 343479),
        ([117406, 328265, -3284], 442387),
    ],
)
def test_parent_presentation_is_complete_only_with_oci(parts, reported):
    assert tie(parts, reported)
    assert not tie(parts[:-1] + [None], reported)


def bridge(year, annual, current, prior):
    def usd(start, end, value):
        return dict(
            cik="0000789019",
            field="net",
            scope="parent",
            unit="USD",
            start=start,
            end=end,
            val=value,
        )

    return trailing(
        usd(f"{year - 1}-07-01", f"{year}-06-30", annual),
        usd(f"{year}-07-01", f"{year}-09-30", current),
        usd(f"{year - 1}-07-01", f"{year - 1}-09-30", prior),
    )


def test_earlier_parent_income_without_later_adjustment():
    assert bridge(2025, 101832000000, 27747000000, 24667000000) == 104912000000


def test_later_issuer_sensitivity_removes_prior_loss_addback():
    # Arithmetic on disclosed rows only. The live parser must bind the columns.
    annual = millions(["investment", "(4,963", ")", "3,620", "1,126"])
    current = millions(["investment", "(207", ")", "3,086"])
    prior = millions(["investment", "3,086", "523"])
    assert (annual, current, prior) == (-4963000000, -207000000, 3086000000)
    amounts = (133749000000, 36629000000, 27747000000)
    reported = bridge(2026, *amounts)
    adjusted = bridge(2026, amounts[0] + annual, amounts[1] + current, amounts[2] + prior)
    assert reported == 142631000000
    assert adjusted == 134375000000
    assert adjusted - reported == -8256000000


@pytest.mark.parametrize(
    ("opening", "capital", "retained", "oci", "end", "cash_paid"),
    [
        (343479, (689, -1801, 2983, -2), (27747, -6764, -3841), 586, (110964, 254873, -2761), 6169),
        (
            442387,
            (598, -1566, 3134, -1),
            (36629, -7277, -2822),
            -573,
            (119571, 354795, -3857),
            6757,
        ),
    ],
)
def test_september_equity_movement_cannot_use_cash_paid(
    opening, capital, retained, oci, end, cash_paid
):
    closing = opening + sum(capital) + sum(retained) + oci
    assert tie(end, closing)
    assert not tie(end, closing - retained[1] - cash_paid)
