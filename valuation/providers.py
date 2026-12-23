"""Offline adapters. Selection and valuation live outside these readers."""

from dataclasses import dataclass
from decimal import Decimal

from . import edgar
from .history import digest
from .observations import Observation, Provenance


@dataclass(frozen=True)
class Batch:
    rows: tuple[Observation, ...]
    rejected: tuple[tuple[int, str], ...] = ()


def company_facts(document, claim):
    """Adapt an already filtered Company Facts cache document, never a raw inline filing."""
    if document["scope"] != "issuer-wide" or document["taxonomy"] != "us-gaap":
        raise ValueError("unexpected Company Facts basis")
    if any(f.get("dimensions") or f.get("segment") for f in document["facts"]):
        raise ValueError("dimensional filing needs a context-aware reader")
    return Batch(edgar.observations(document, claim=claim))


def fixture(document):
    """Read original small disclosure dictionaries. Omitted dimensions remain unknown."""
    filed = document["filed"]
    accepted = document.get("accepted")
    source = Provenance(
        "fixture",
        document["accession"],
        filed,
        accepted,
        edgar.available(filed, accepted),
        document.get("observed"),
        "fixture-1",
        digest(document),
        document.get("sequence"),
        "original fixture",
        document["form"],
    )
    rows = []
    rejected = []
    for i, fact in enumerate(document["facts"]):
        if fact.get("taxonomy", "us-gaap") != "us-gaap":
            rejected.append((i, "extension"))
            continue
        concept = fact["tag"]
        if concept not in edgar.TAGS:
            rejected.append((i, "unmapped concept"))
            continue
        unit = fact["unit"]
        dims = fact.get("dimensions")
        raw = fact.get("value")
        rows.append(
            Observation(
                source,
                document["issuer"],
                document.get("claim"),
                "us-gaap",
                concept,
                edgar.TAGS[concept],
                unit,
                None if unit == "shares" else unit.split("/")[0],
                fact.get("scope", "issuer-wide"),
                fact["end"],
                fact.get("start"),
                fact.get("context"),
                None if dims is None else tuple(dims.items()),
                None if raw is None else Decimal(str(raw)),
                fact.get("scale", 0),
            )
        )
    return Batch(tuple(sorted(rows, key=lambda r: r.id)), tuple(rejected))
