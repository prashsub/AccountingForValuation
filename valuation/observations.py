"""Immutable v1 observations. None means unknown, including unknown dimensions."""

from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from decimal import (
    Context,
    Decimal,
    DivisionByZero,
    Inexact,
    InvalidOperation,
    Overflow,
    localcontext,
)
from typing import ClassVar

from .history import digest

# A scaled operand has at most 2L integer and L fractional places.
# Even the share product fits in 6L digits, with room for carries in the roll.
LIMIT = 256


def exact_amounts():
    return localcontext(
        Context(
            prec=6 * LIMIT + 4,
            Emin=-9999,
            Emax=9999,
            traps=[Inexact, InvalidOperation, Overflow, DivisionByZero],
        )
    )


def instant(text: str) -> str:
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        raise ValueError("observation time needs an offset")
    return dt.astimezone(UTC).isoformat()


def amount(value: Decimal | None):
    if value is None:
        return None
    if not value.is_finite():
        raise ValueError("nonfinite amount")
    if not value:
        return "0"
    text = format(value, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


@dataclass(frozen=True)
class Provenance:
    provider: str
    accession: str
    filed: str
    accepted: str | None
    available: str
    observed: str | None
    mapping: str
    payload_id: str
    sequence: int | None
    reference: str
    form: str | None = None

    def __post_init__(self):
        for key in ("filed", "available"):
            object.__setattr__(self, key, date.fromisoformat(getattr(self, key)).isoformat())
        for key in ("accepted", "observed"):
            stamp = getattr(self, key)
            if stamp is not None:
                object.__setattr__(self, key, instant(stamp))
        if self.available < self.filed or not self.payload_id or not self.accession:
            raise ValueError("invalid provenance")


@dataclass(frozen=True)
class Observation:
    schema: ClassVar[str] = "observation-v1"
    source: Provenance
    issuer: str
    claim: str | None
    taxonomy: str
    concept: str
    field: str
    unit: str
    currency: str | None
    scope: str
    end: str
    start: str | None = None
    context: str | None = None
    dimensions: tuple[tuple[str, str], ...] | None = None
    raw: Decimal | None = None
    scale: int = 0

    def __post_init__(self):
        object.__setattr__(self, "end", date.fromisoformat(self.end).isoformat())
        if self.start is not None:
            object.__setattr__(self, "start", date.fromisoformat(self.start).isoformat())
            if self.start > self.end:
                raise ValueError("negative reporting interval")
        if self.dimensions is not None:
            dims = tuple(sorted((axis, member) for axis, member in self.dimensions))
            if len(dict(dims)) != len(dims):
                raise ValueError("duplicate dimension")
            object.__setattr__(self, "dimensions", dims)
        if type(self.scale) is not int or (self.raw is not None and not self.raw.is_finite()):
            raise ValueError("invalid scale or amount")
        if self.raw is not None:
            _, digits, exponent = self.raw.as_tuple()
            if max(len(digits), abs(exponent), abs(exponent + self.scale)) > LIMIT:
                raise ValueError("unsupported observation magnitude")

    @property
    def value(self):
        if self.raw is None:
            return None
        sign, digits, exponent = self.raw.as_tuple()
        return Decimal((sign, digits, exponent + self.scale))

    @property
    def economic_id(self):
        return digest(
            [
                self.schema,
                self.issuer,
                self.claim,
                self.field,
                self.unit,
                self.currency,
                self.scope,
                self.start,
                self.end,
                self.dimensions,
                amount(self.value),
            ]
        )

    @property
    def id(self):
        return digest(
            [
                self.schema,
                asdict(self.source),
                self.economic_id,
                self.taxonomy,
                self.concept,
                self.context,
                amount(self.raw),
                self.scale,
            ]
        )
