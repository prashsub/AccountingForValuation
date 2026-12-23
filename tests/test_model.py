import pytest
from pytest import approx

from valuation.model import chapter3, compare, implied, per_share, project


def test_investment():
    base = project(100, [(10, 10)], 0.1)
    assert base.value == 100 and base.years[0].residual == 0
    with pytest.raises(ValueError, match="multiple"):
        implied(base, 100)
    assert project(100, [(10, 0), (11, 11)], 0.1).value == 100
    assert project(100, [(15, 5), (16, 16)], 0.1).value == approx(
        project(100, [(15, 15), (15, 15)], 0.1).value, abs=1e-10
    )


def test_inverse():
    p = project(40, [(10, 10)], 0.1)
    assert p.value == 100 and 150 - p.value == 50 and p.years[0].residual == 6
    g = implied(p, 150)
    assert g == approx(0.04545454545, abs=1e-10)
    assert project(40, [(10, 10)], 0.1, g).value == approx(150, abs=1e-10)
    for x in [40, 40 + 1e-10, 39, 41, 1e7]:
        with pytest.raises(ValueError):
            implied(p, x)


def test_chapter3():
    p = project(80, [(12, 2), (15, 3)], 0.1)
    for g in [-0.03, 0, 0.04]:
        expected = 80 + 4 / 1.1 + 6 / (1.1 * (0.1 - g))
        assert chapter3(80, 12, 2, 15, 0.1, g) == approx(expected, abs=1e-10)
        assert implied(p, expected) == approx(g, abs=1e-10)


def test_bridge():
    flows = [(15, 5), (16, 6)]
    p = project(100, flows, 0.1)
    assert [y.closing for y in p.years] == [110, 120]
    assert [y.residual for y in p.years] == [5, 5]
    assert p.cv == 50 and p.cv + 120 == 170
    assert project(100, flows + [(17, 17)], 0.1).years[-1].residual == 5
    for result in [p.value, p.dividend_value, 5 / 1.1 + 176 / 1.1**2]:
        assert result == approx(150, abs=1e-10)
    assert project(100, flows, 0.1, expire=True).value == approx(100 + 5 / 1.1 + 5 / 1.21)
    loss = project(100, [(8, 8)], 0.1)
    assert loss.value == approx(80) and implied(loss, 80) == approx(0, abs=1e-10)


def test_price():
    assert compare(110, 100, 0.2)["margin"] == approx(-0.1)
    assert compare(75, 100, 0.2) == approx(dict(margin=0.25, upside=1 / 3, review=80))


@pytest.mark.parametrize("bad", [None, float("nan"), float("inf"), 0, -1])
def test_reject(bad):
    with pytest.raises(ValueError):
        per_share(10, bad)
    with pytest.raises(ValueError):
        project(bad, [(1, 0)], 0.1)
    with pytest.raises(ValueError):
        project(10, [(1, 0)], 0.1, 0.1)
    with pytest.raises(ValueError):
        project(10, [(None, 0)], 0.1)
    with pytest.raises(ValueError):
        project(10, [], 0.1)
