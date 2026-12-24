"""Real annual inputs from the Microsoft FY25 equity statement, in USD millions."""

from valuation.business import terminal_income


def test_installed_and_incremental_advantages_are_distinct():
    book = 343479
    income = 101832
    previous = 268477
    earlier_income = 88136
    legacy = earlier_income - previous * 0.1
    # Compare policies on observed earnings changes as an arithmetic control only.
    premium = income - book * 0.1
    assert terminal_income("expiry", 1, 5, book, 0.1, legacy, premium) == book * 0.1
    assert terminal_income("finite", 5, 5, book, 0.1, legacy, premium) == book * 0.1
    assert terminal_income("persistent", 5, 5, book, 0.1, legacy, premium) == income
    assert terminal_income("incremental", 5, 5, book, 0.1, legacy, premium) == book * 0.1 + legacy


def test_business_parity_on_filed_annual_inputs():
    import pytest

    from valuation.business import POLICIES, price_free

    # FY25 Form 10-K, 0000950170-25-100235 and earlier annual income statements.
    inputs = dict(
        sales=281724,
        book=343479,
        shares=7434,
        plant=204966,
        credit=11974,
        proceeds=2056,
        withheld=18424 - 13000,
        replacement=13000,
        carry=107787 - 109433,
        issued=31,
        debt=40152 + 2999,
        plant_intensity=(204966 - 74398) / (281724 - 198270),
        depreciation_rate=22000 / 135591,
    )
    cases = []
    for policy in POLICIES:
        path = price_free(
            inputs,
            rate=0.1,
            policy=policy,
            duration=5,
            tax=(16950 + 19651 + 21795) / (89311 + 107787 + 123627),
            capital=(343479 - 166542) / (281724 - 198270),
            retention=1 - 24677 / 101832,
            margin=(88523 + 109433 + 128528) / (211915 + 245122 + 281724),
        )
        assert abs(path["value"] - path["distribution_check"]) < 0.01
        assert path["opening"] + path["explicit_pv"] + path["pv_tail"] == pytest.approx(
            path["value"] * 7434
        )
        for a, b in zip(path["operating"], path["operating"][1:]):
            assert a["closing"] == pytest.approx(b["opening"])
            assert a["payout"] + a["reinvestment"] == pytest.approx(a["owner"])
            assert a["gross_plant"] - a["dep"] + a["other_investment"] == pytest.approx(
                a["reinvestment"]
            )
            assert b["owner"] - a["owner"] == pytest.approx(
                a["incremental_return"] * a["reinvestment"]
            )
        cases.append(path["value"])
    expiry, finite, persistent, incremental = cases
    assert expiry < finite < incremental < persistent


def test_expectations_reprice_without_revising_the_explicit_path():
    from copy import deepcopy

    from valuation.evaluate import scenario
    from valuation.expectations import growth

    # FY25 screen arithmetic. Exercise the inverse on its own undiscounted fiscal value.
    path = scenario(343479, 101832, 7434, 0.1, 0.4, 0.18)
    snapshot = deepcopy(path)
    result = growth(path, 7434, path["value"], 1, 0)
    assert abs(result["growth"]) < 1e-12
    assert abs(result["repriced"] - path["value"]) < 0.01 and path == snapshot


def test_growth_scope_excludes_nonpositive_close():
    import pytest

    from valuation.evaluate import scenario
    from valuation.expectations import growth

    path = scenario(343479, 101832, 7434, 0.1, 0.4, 0.18)
    with pytest.raises(ValueError):
        growth(path, 7434, -path["value"], 1, 0)
