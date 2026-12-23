"""Solve for a return conditional on growth, separate from inferring growth."""

from math import copysign, isclose, sqrt

from .model import MIN_SPREAD, numbers, project


def implied_return(book, flows, price, growth, bounds=(0.01, 0.40)):
    """All real roots of the two-year model, then check feasibility and reprice."""
    (e1, d1), (e2, d2) = flows
    lo, hi = bounds
    numbers(book, e1, d1, e2, d2, price, growth, lo, hi)
    if not (0 < lo < hi and price > 0 and -1 < growth < hi):
        raise ValueError("invalid return interval, growth or price")
    # Multiply through by (1+r)(r-g) and scale the quadratic to monic form.
    b = 1 - growth - d1 / price
    c = (growth * (book + e1 - price) - e2) / price
    disc = b * b - 4 * c
    if disc < 0:
        raise ValueError("no real return")
    if disc < 1e-12:
        raise ValueError("unstable repeated root")
    q = -0.5 * (b + copysign(sqrt(disc), b))
    roots = [r for r in (q, c / q) if lo <= r <= hi and r - growth > MIN_SPREAD]
    if len(roots) != 1:
        raise ValueError("multiple feasible returns" if roots else "no feasible return")
    r = roots[0]
    check = project(book, [(e1, d1), (e2, d2)], r, growth)
    if not isclose(price, check.value, rel_tol=1e-10, abs_tol=1e-9):
        raise ValueError("return failed repricing")
    return r
