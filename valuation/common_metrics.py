"""Historical common metrics, independent of any forward method or price."""

from decimal import ROUND_HALF_EVEN, Context, localcontext
from decimal import Decimal as D

from .bundles import check
from .history import digest
from .purchase import operand


def check_basic(gross, outside, common, basic, diluted, eps, decimals):
    with localcontext(Context(prec=70, rounding=ROUND_HALF_EVEN)):
        total, other, numerator, weight, fully, stated = map(
            operand, (gross, outside, common, basic, diluted, eps)
        )
        check(type(decimals) is int and 0 <= decimals <= 12, "Unsupported EPS precision.")
        check(
            total - other == numerator,
            "Reconcile profit less signed noncontrolling interest to basic common earnings.",
        )
        check(0 < weight <= fully, "Verify basic and diluted weighted shares.")
        value = (numerator / weight).quantize(D(1).scaleb(-decimals))
        check(value == stated, "Basic EPS does not reproduce at source precision.")
        return format(value, "f")


def reconcile(evidence, comparison=None):
    """Comparison can corroborate historical amounts, never infer a missing class."""
    check(
        D(evidence["common"]) == D(evidence["parent"]),
        "Separate competing claims before attributing parent earnings.",
    )
    used = {}
    observed = dict(evidence)
    if comparison:
        check("arms" in comparison, "Resolve the requested provider comparison.")
        arm = comparison["arms"]["C"]["cells"]
        for k, field in (
            ("gross", "gross"),
            ("outside", "outside"),
            ("common", evidence["source"]),
            ("basic", "basic"),
            ("diluted", "diluted"),
        ):
            cell = arm[field]
            check(
                "value" in cell and D(cell["value"]) == D(observed[k]),
                "Resolve the standardized field discrepancy.",
            )
            observed[k] = cell["value"]
            used[k] = dict(status=cell["status"], refs=cell["refs"])
    eps = check_basic(
        *(
            observed[k]
            for k in ("gross", "outside", "common", "basic", "diluted", "eps", "decimals")
        )
    )
    result = dict(
        version="historical-basic-1",
        evidence=evidence,
        used=used,
        common=observed["common"],
        weighted=observed["basic"],
        eps=eps,
        forecast_eligible=False,
    )
    return dict(result, id=digest(result))


def describe(info):
    if "gap" in info:
        return "Additional common metric withheld · " + info["gap"]
    e = info["evidence"]
    return (
        f"Historical basic common earnings · USD {D(info['common']):,.0f} / {D(info['weighted']):,.0f} weighted shares = {info['eps']} per share. "
        f"Fiscal year ended {e['end']} · {e['accession']} · {e['rule']}. "
        "No closing common book, forecast or purchase eligibility follows."
    )
