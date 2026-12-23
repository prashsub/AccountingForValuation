"""Pure two-year common-share forecast, grid, inversion and policy."""

from dataclasses import asdict, dataclass

from .history import digest
from .model import Projection, Year, chapter3, compare, implied, numbers, project
from .returns import implied_return


@dataclass(frozen=True)
class Forecast:
    book: float
    e1: float
    d1: float
    e2: float
    d2: float

    @classmethod
    def from_row(cls, row):
        return cls(*(float(row[k]) for k in ("book", "e1", "d1", "e2", "d2")))

    @property
    def id(self):
        return digest(["annual-common-v1", asdict(self)])


def projection_record(projection):
    # Match the cached JSON representation on the first run as well.
    data = asdict(projection)
    data["years"] = list(data["years"])
    return data


def forward(forecast, rates, shocks):
    b, a, d, e, f = forecast.book, forecast.e1, forecast.d1, forecast.e2, forecast.d2
    numbers(b, a, d, e, f, *rates, *shocks)
    if b <= 0 or min(a, e) <= 0 or not 0 <= d <= a or not 0 <= f <= e:
        raise ValueError("check positive book, earnings and covered payouts")
    if (
        len(rates) != 3
        or not 0 < rates[0] < rates[1] < rates[2] < 1
        or len(shocks) != 3
        or not -1 < shocks[0] < shocks[1] == 0 < shocks[2]
    ):
        raise ValueError("check rate, shock and cushion grid")
    grid = []
    for r in rates:
        for s in shocks:
            flows = [(a * (1 + s), d * (1 + s)), (e * (1 + s), f * (1 + s))]
            flat = project(b, flows, r)
            end = project(b, flows, r, expire=True)
            grid.append(
                dict(
                    rate=r,
                    shock=s,
                    flat=flat.value,
                    expire=end.value,
                    earnings=[y.earnings for y in flat.years],
                )
            )
    p = project(b, [(a, d), (e, f)], rates[1])
    if abs(chapter3(b, a, d, e, rates[1]) - p.value) > 1e-8 * p.book:
        raise ValueError("two-year identity failed")
    vals = [case[key] for case in grid for key in ("flat", "expire")]
    if min(vals) <= 0:
        raise ValueError("nonpositive sensitivity – review distress")
    return dict(
        grid=grid,
        projection=projection_record(p),
        expiry_projection=projection_record(project(b, [(a, d), (e, f)], rates[1], expire=True)),
        low=min(vals),
        high=max(vals),
    )


def classify(price, low, high, review):
    if price <= review:
        return "Review cushion met"
    if price < low:
        return "Below range · cushion unmet"
    if price <= high:
        return "Inside range"
    return "Above range"


def threshold(low, cushion):
    numbers(cushion)
    if not 0 <= cushion < 1:
        raise ValueError("check rate, shock and cushion grid")
    return low * (1 - cushion)


def inverse(values, price):
    p = values["projection"]
    model = Projection(**dict(p, years=tuple(Year(**y) for y in p["years"])))
    if model.years[-1].residual < 0:
        raise ValueError("negative terminal residual – extend the forecast before inference")
    result = dict(growth=implied(model, price))
    try:
        result["flat_return"] = implied_return(
            model.book, [(y.earnings, y.payout) for y in model.years], price, 0.0
        )
    except ValueError as exc:
        result["return_warning"] = f"Flat-tail return unavailable: {exc}"
    return result


def policy(values, price, cushion):
    review = threshold(values["low"], cushion)
    ref = values["projection"]["value"]
    comparison = compare(price, ref, cushion)
    comparison.pop("review")
    comparison["low_margin"] = 1 - price / values["low"]
    return dict(
        review=review,
        premium=price - ref,
        comparison=comparison,
        status=classify(price, values["low"], values["high"], review),
    )
