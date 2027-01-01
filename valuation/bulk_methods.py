"""Price-free engines on one immutable issuer selection. No provider or engine dispatch in storage."""
from copy import deepcopy
from dataclasses import dataclass
from math import isfinite

from .financial_platform import SCHEMA
from .index_claims import require
from .index_sources import encoded
from .index_screen import digest
from .method_contract import Method


@dataclass(frozen=True)
class Engine:
    method: Method
    evaluate: object


def capitalization(snapshot, parameters):
    return {"value": snapshot["inputs"]["eps"] / parameters["rate"]}


def penman(snapshot, parameters):
    from .model import project
    from .index_scenarios import values

    eps, book = (snapshot["inputs"][k] for k in ("eps", "book_per_share"))
    rate = parameters["rate"]
    anchor = project(book, [(eps, eps)], rate)
    fade = values(book, eps, rate, parameters["years"], None)["fade"]
    return dict(value=anchor.value, residual=eps - rate * book, fade=fade)


ENGINES = {
    "penman": Engine(Method("penman", "bulk-residual-1", ("eps", "book_per_share"),
                            ("rate", "years"), "flat and fade"), penman),
    "capitalization": Engine(Method("capitalization", "bulk-repeat-1", ("eps",),
                                    ("rate",), "repeat earnings"), capitalization),
}


def method_gaps(method, inputs):
    """Only absent method inputs are missing. Zero is an observed value."""
    return [key for key in method.required if inputs.get(key) is None]


def input_status(method, inputs):
    """Separate policy holds from absent amounts without changing refusal precedence."""
    missing = method_gaps(method, inputs)
    holds = [inputs.get("earnings_hold")]
    if "book_per_share" in method.required:
        holds.append(inputs.get("book_hold"))
    holds = [reason for reason in holds if reason]
    reason = holds[0] if holds else (f"missing {missing[0]}" if missing else None)
    return dict(missing=missing, holds=holds, reason=reason)


def execute(engine, snapshot, parameters, treatment="reported", adjustment_id=None):
    """Each engine receives the same statements, never prices or another method's results."""
    spec = engine.method
    require(snapshot["schema"] == SCHEMA and set(parameters) == set(spec.parameters),
            "method inputs or parameters")
    require(0 < parameters["rate"] < 1, "invalid rate")
    data = snapshot["inputs"]
    reason = input_status(spec, data)["reason"]
    output = None
    if not reason:
        # Built-ins are pure. Isolate any caller-supplied method from the other runs.
        data_view = snapshot if engine.evaluate in (penman, capitalization) else deepcopy(snapshot)
        output = engine.evaluate(data_view, dict(parameters))
        require(all(v is None or isfinite(v) for v in output.values())
                and output.get("value") is not None, "invalid method result")
    record = digest(encoded([snapshot["financial"], spec.name, spec.version, parameters,
                             treatment, adjustment_id]))
    return spec.result(snapshot["financial"], snapshot["cutoff"], snapshot["identity"], parameters,
                       output=output, record=record, reason=reason)


def run(snapshot, item, rates, policy, engines=None):
    from .index_sustainable import bridge

    registry = ENGINES if engines is None else engines
    require(registry and all(key == engine.method.name for key, engine in registry.items()),
            "invalid method selection")
    versions = [("reported", None, snapshot)]
    if item:
        data = bridge(dict(snapshot["inputs"], cik=snapshot["identity"]["cik"]), item)
        versions.append((item["kind"], digest(encoded(item)), dict(snapshot, inputs=data)))
    for treatment, aid, selection in versions:
        for n in rates:
            options = dict(rate=n / 100, years=policy.years)
            for engine in registry.values():
                params = {k: options[k] for k in engine.method.parameters}
                yield treatment, n, selection["inputs"], execute(engine, selection, params, treatment, aid)
