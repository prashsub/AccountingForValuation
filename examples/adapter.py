"""Original demonstration of a small reader. Run after installing the project."""

from valuation.providers import fixture
from valuation.selection import Request, select


def read_demo():
    # Explicit empty dimensions are supported by this invented disclosure.
    facts = []
    for context, dimensions, raw in [("all", {}, "1.2"), ("north", {"Region": "North"}, "0.4")]:
        facts.append(
            dict(
                context=context,
                dimensions=dimensions,
                scope="consolidated",
                tag="Assets",
                end="2024-12-31",
                unit="USD",
                value=raw,
                scale=3,
            )
        )
    return fixture(
        dict(
            issuer="DEMO",
            claim="common",
            accession="DEMO-01",
            form="10-K",
            filed="2025-02-04",
            observed="2025-02-06T12:00:00Z",
            sequence=1,
            facts=facts,
        )
    )


def selected(batch, cutoff):
    return select(batch.rows, Request("DEMO", "common", "assets", "2024-12-31"), cutoff)


if __name__ == "__main__":
    batch = read_demo()
    for day in ("2025-02-04", "2025-02-05"):
        result = selected(batch, day)
        f = result.fact
        print(
            day, result.status, *([format(f.value, "f"), f.unit, f.source.accession] if f else [])
        )
