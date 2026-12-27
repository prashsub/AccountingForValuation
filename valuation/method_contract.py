"""Immutable method identifiers and a common conditional result envelope."""

from dataclasses import asdict, dataclass

from .financial_platform import SCHEMA
from .financial_store import require
from .history import digest


@dataclass(frozen=True)
class Method:
    name: str
    version: str
    required: tuple[str, ...]
    parameters: tuple[str, ...]
    scenario: str

    def result(
        self, financial, cutoff, identity, assumptions, *, output=None, record=None, reason=None
    ):
        require(bool(reason) != bool(output), "result or refusal required")
        if output:
            require(
                financial
                and record
                and identity
                and identity["cutoff"] == cutoff
                and assumptions
                and set(assumptions) == set(self.parameters),
                "result scope",
            )
        return dict(
            schema="method-result-1",
            input_schema=SCHEMA,
            method=asdict(self),
            financial=financial,
            cutoff=cutoff,
            security=identity.get("security") if identity else None,
            policy=digest(assumptions) if assumptions else None,
            assumptions=assumptions,
            eligible=bool(output),
            status="indicative" if output else "withheld",
            level="L3" if output else None,
            reason=reason,
            currency="USD" if output else None,
            units="USD/share" if output else None,
            record=record,
            output=output,
        )
