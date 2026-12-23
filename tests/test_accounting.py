from pytest import approx, raises

from valuation.accounting import bridge, operating_value, operations, roll_forward


def test_operating():
    a = operations(210, 60, 60, 10, 100, 300, 18, 3, 0.08)
    assert a == approx(
        dict(
            noa=150,
            nfo=50,
            rnoa=0.12,
            margin=0.06,
            turnover=2,
            borrowing_cost=0.06,
            leverage=0.5,
            roe=0.15,
            financing_effect=0.03,
            other_effect=0,
            residual=6,
        ),
        abs=1e-12,
    )
    assert a["roe"] == approx(a["rnoa"] + a["leverage"] * (a["rnoa"] - a["borrowing_cost"]))
    assert a["margin"] * a["turnover"] == approx(a["rnoa"])
    with raises(ValueError):
        operations(210, 60, 60, 10, 101, 300, 18, 3, 0.08)
    p = operating_value(150, [(18, 5), (18.4, 0)], 0.08)
    assert p.value == approx(225, abs=1e-10)
    assert p.dividend_value == approx(13 / 1.08 + (18.4 + 230) / 1.08**2, abs=1e-10)


def test_write_down():
    for base in (200, 175):
        p = operating_value(base, [(230 - base, -base)], 0.15, expire=True)
        assert p.value == approx(200, abs=1e-10)


def test_sign_and_units():
    for scale in [1, 1000]:
        assert bridge(500 * scale, 120 * scale, 30 * scale, 10 * scale) == 41
        assert bridge(500 * scale, 30 * scale, 120 * scale, 10 * scale) == 59
    assert bridge(500, 120, 30, 20) == 20.5
    assert bridge(500, 120, 30, 10, 10) == 40


def test_roll():
    assert roll_forward(80, 20, -1, 3, 1, 6, 2, 93, 0) == 0
    with raises(ValueError):
        roll_forward(80, 20, -1, 3, 1, 6, 2, 94, 0.5)
