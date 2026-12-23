"""Offline, one common class, all-equity synthetic cases. No unattended refresh."""

from copy import deepcopy

from . import engines
from .cashflow import Operations, Period
from .decisions import day
from .edgar import available
from .history import digest, revision
from .model import numbers
from .reconciliation import CapitalStructure, reconcile
from .screen import DEFAULT, quotes_for


def staged(item):
    if item.get("failure"):
        raise OSError("provider unavailable")
    return item


def calculate(item, cutoff, cushion, old, bindings, row):
    issuer = row["issuer"]
    if item["issuer"] != issuer:
        raise ValueError("provider identity mismatch")
    if item["kind"] != "operating":
        raise ValueError("unsupported bank or industry")
    if item["claim"] != "common":
        raise ValueError("unresolved common claim")
    end, filed, seen = (day(item[k]) for k in ("end", "filed", "observed"))
    if not end <= filed <= seen <= cutoff or day(available(item["filed"], None)) > cutoff:
        raise ValueError("unavailable filing at cutoff")
    if (cutoff - end).days > 365:
        raise ValueError("stale filing for demonstration window")
    if not isinstance(item["filing"], str) or not item["filing"].strip():
        raise ValueError("missing filing ID")
    evidence = {
        k: item[k]
        for k in (
            "issuer",
            "claim",
            "filing",
            "filed",
            "end",
            "capital",
            "profit",
            "tax",
            "investment",
            "shares",
        )
    }
    version = digest(evidence)
    key = digest([issuer, item["claim"], item["filing"]])
    # Retain a diagnostic fingerprint on rejection, never an accepted source ID.
    row["rejected_id"] = version
    if key in bindings and bindings[key] != version:
        raise ValueError("conflicting filing version")
    shares = item["shares"]
    capital = item["capital"]
    a = Period(item["profit"], item["tax"], item["investment"])
    numbers(shares, capital, a.operating_profit, a.operating_tax, a.net_investment)
    if shares <= 0:
        raise ValueError("invalid common shares")
    closing = capital + a.net_investment
    numbers(closing, a.nopat)
    if capital <= 0 or closing <= 0:
        raise ValueError("nonpositive operating capital")

    # Forecast inputs and quotes can fail independently of accepted evidence.
    bindings[key] = version
    del row["rejected_id"]
    row.update(evidence=evidence, source_id=version, observed=item["observed"])
    numbers(item["increment"])
    b = Period(a.operating_profit + item["increment"], a.operating_tax, a.net_investment)
    path = Operations(
        issuer,
        cutoff.isoformat(),
        "USD",
        item["capital"],
        (a, b),
        DEFAULT["rates"][1],
        0,
        item["terminal_return"],
    )
    # This original fixture stipulates no financing, other claims, dilution or excess cash.
    claims = CapitalStructure(issuer, path.anchor, "USD", "common", 0, 0, 0, 0, shares, shares)
    f = engines.Forecast(
        path.capital / shares,
        a.nopat / shares,
        (a.nopat - a.net_investment) / shares,
        b.nopat / shares,
        (b.nopat - b.net_investment) / shares,
    )
    fid = digest([issuer, f.id, DEFAULT["rates"], DEFAULT["shocks"]])
    values = (
        old["values"]
        if old.get("forward_id") == fid
        else engines.forward(f, DEFAULT["rates"], DEFAULT["shocks"])
    )
    row.update(values=values, forward_id=fid, forecast_id=f.id, increment=item["increment"])
    mid = digest([path.id, shares])
    methods = old["methods"] if old.get("method_id") == mid else reconcile(path, claims)
    if abs(methods["residual"]["ending_per_share"] - values["projection"]["value"]) > 1e-8:
        raise ValueError("unexplained equity and operating difference")
    row.update(methods=methods, method_id=mid)
    q = quotes_for([item["quote"]] if item.get("quote") else [], issuer, cutoff)
    if q["date"] != path.anchor:
        raise ValueError("stale price")
    iid = digest([fid, q])
    row.update(quote=q)
    solved = old["inverse"] if old.get("inverse_id") == iid else engines.inverse(values, q["close"])
    policy = engines.policy(values, q["close"], cushion)
    row.update(inverse_id=iid, inverse=solved, policy=policy, status=policy["status"], reason=None)


def refresh(items, date, *, prior=None, reader=staged, cushion=0.2):
    """Return a complete batch. Only reuse verified inputs from the same code revision."""
    cutoff = day(date)
    engines.threshold(1, cushion)
    code = revision()
    bindings = {}
    previous = {}
    if prior is not None:
        if (
            prior["schema"] != 1
            or digest({k: v for k, v in prior.items() if k != "id"}) != prior["id"]
        ):
            raise ValueError("invalid prior batch")
        if day(prior["date"]) > cutoff:
            raise ValueError("earlier cutoff requires separate history")
        bindings = dict(prior["bindings"])
        if prior["code"] == code:
            previous = prior["rows"]
    rows = {}
    for spec in items:
        issuer = spec["issuer"]
        if not issuer or issuer in rows:
            raise ValueError("missing or duplicate issuer")
        row = dict(issuer=issuer, status="withheld")
        try:
            item = reader(spec)
        except (OSError, ValueError, KeyError, TypeError):
            row["reason"] = "provider unavailable"
        else:
            try:
                calculate(item, cutoff, cushion, previous.get(issuer, {}), bindings, row)
            except ValueError as exc:
                row["reason"] = str(exc)
            except (KeyError, TypeError, OverflowError):
                row["reason"] = "incomplete provider response"
        rows[issuer] = dict(row, id=digest([code, date, cushion, row]))
    batch = dict(schema=1, date=date, code=code, cushion=cushion, bindings=bindings, rows=rows)
    return deepcopy(dict(batch, id=digest(batch)))
