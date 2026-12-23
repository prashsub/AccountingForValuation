"""Independent statement comparisons gate conditional, dated research.

Published statement amounts in millions are checks only. Forecasts start with
API observations. Management exclusions and note disclosures are separate.
"""

import json
from datetime import date, datetime
from math import isclose

from .bridge import adjustment_path, rules
from .history import digest, encode
from .model import numbers, project
from .screen import price_result, scenarios

M = 1_000_000


def check_statement(a, s):
    for key in ("start", "end", "acc", "form", "filed", "cik"):
        if a.get(key) != s[key]:
            raise ValueError(f"statement mismatch in {key}")
    if (
        datetime.fromisoformat(a["accepted"]) != datetime.fromisoformat(s["accepted"])
        or a["url"] != s["index"]
        or s["currency"] != "USD"
        or s["unit"] != M
        or s["scope"] != "consolidated"
        or s["claim"] != "common"
    ):
        raise ValueError("check filing time, units, issuer and claim")
    differences = []
    fields = (
        "assets",
        "liabilities",
        "book",
        "net",
        "revenue",
        "shares",
        "basic",
        "diluted",
        "basic_eps",
        "eps",
    )
    if s["form"] == "10-Q":
        fields += ("ordinary_dps",)
    for key in fields:
        expected = s[key]
        fact = a["provenance"].get(key)
        scalar = 1 if key.endswith(("eps", "dps")) else M
        actual = None if not fact else fact["val"] / scalar
        precision = (
            0.01
            if scalar == 1
            else (
                0.001
                if key in ("shares", "basic", "diluted") and s["share_scale"] != "millions"
                else 1
            )
        )
        delta = None if actual is None else actual - expected
        differences.append(
            dict(
                field=key,
                expected=expected,
                observed=actual,
                delta=delta,
                tag=fact["tag"] if fact else "missing",
                units="USD/share"
                if scalar == 1
                else ("shares m" if key in ("shares", "basic", "diluted") else "USD m"),
                passed=delta is not None and abs(delta) <= precision / 2,
            )
        )
    return differences


def verify(row, refs, study):
    from .sec import reconcile

    a, q = row["annual"][-1], row["quarter"]
    if (a["acc"], q["acc"]) != (study["annual"], study["interim"]):
        raise ValueError("verify the latest annual and interim accessions")
    ref = {s["acc"]: s for s in refs if s["security"] == row["security"]}
    checks = row["checks"] = []
    for d in [a, q]:
        s = ref[d["acc"]]
        result = dict(acc=d["acc"], end=d["end"], statement=s, differences=check_statement(d, s))
        checks.append(result)
        if not all(x["passed"] for x in result["differences"]):
            raise ValueError("inspect statement comparison and missing or conflicting tags")
        reconcile(d, M)
        if d["net"] != d["income"] or d["shares"] <= 0:
            raise ValueError("reconcile common attribution")
        for key in ("basic", "diluted"):
            if d[key] <= 0:
                raise ValueError("invalid EPS share denominator")
            eps = d["income"] / d[key]
            result[key + "_implied_eps"] = eps
            if abs(eps - d["basic_eps" if key == "basic" else "eps"]) > 0.005:
                raise ValueError("EPS bridge exceeds displayed precision")
        result["balance_difference"] = (d["assets"] - d["liabilities"] - d["book"]) / M
        result["equity_difference"] = (
            s["opening"] + d["income"] / M + sum(s["movements"].values()) - d["book"] / M
        )
        result["oci_difference"] = (d["comprehensive"] - d["net"]) / M - s["movements"]["oci"]
        if any(
            abs(result[k]) > 1e-7
            for k in ("balance_difference", "equity_difference", "oci_difference")
        ):
            raise ValueError("reconcile balance sheet, OCI and signed equity movements")
        if "sales" in s:
            if s["sales"] + s["fees"] != d["revenue"] / M:
                raise ValueError("membership and sales bridge failed")
            if not isclose(
                s["opening_shares"] + s["released"] - s["retired"], d["shares"] / M, abs_tol=1e-9
            ):
                raise ValueError("closing share count does not tie")
    fy, qt = ref[a["acc"]], ref[q["acc"]]
    if (
        a["book"] / M != qt["opening"]
        or row["ttm"]["prior_ytd"]["start"] != qt["prior_start"]
        or row["ttm"]["prior_ytd"]["end"] != qt["prior_end"]
    ):
        raise ValueError("prior YTD or opening equity mismatch")
    for field, expected, actual in [
        ("prior_net", qt["prior_net"], row["ttm"]["prior_ytd"]["val"] / M),
        ("prior_revenue", qt["prior_revenue"], row["ttm"]["prior_revenue"]["val"] / M),
        ("trailing_net", fy["net"] + qt["net"] - qt["prior_net"], row["ttm"]["income"] / M),
    ]:
        checks[-1]["differences"].append(
            dict(
                field=field,
                expected=expected,
                observed=actual,
                units="USD m",
                delta=actual - expected,
                tag="matched duration",
                passed=actual == expected,
            )
        )
    if not all(x["passed"] for x in checks[-1]["differences"]):
        raise ValueError("comparative or trailing flow differs from statements")
    if (
        q["form"] != "10-Q"
        or q["start"] != row["ttm"]["current_ytd"]["start"]
        or row["ttm"]["current_ytd"]["duration"] != "quarter"
    ):
        raise ValueError("validate interim claim and period")
    return fy, qt


def conditional(row, refs, study, db):
    fy, qt = verify(row, refs, study)
    q = row["quarter"]
    events = [
        m
        for m in row["inputs"]["accessions"]
        if m["available"] >= row["annual"][-1]["available"] and m["form"].startswith("8-K")
    ]
    if set(study["events"]) != {m["acc"] for m in events}:
        raise ValueError("review new or missing event filings")
    if (
        row["warnings"]
        or row["inputs"]["issuer"]["class"] != "common"
        or row["inputs"]["issuer"]["industry"] != "operating"
    ):
        raise ValueError("resolve warnings before study")
    row["inputs"]["study"] = study
    gap = (date.fromisoformat(row["cutoff"]) - date.fromisoformat(q["end"])).days
    if not 0 <= gap <= 45 or q["available"] > row["cutoff"]:
        raise ValueError("replace stale or unavailable interim anchor")
    gaap = row["ttm"]["income"] / M
    changes = list(rules(fy, qt, study))
    normalized = gaap + sum(c["amount"] for c in changes)
    shares = q["shares"] / M
    dps = q["ordinary_dps"]
    numbers(gaap, normalized, shares, dps, study["pending"])
    if study["pending"] not in (0, dps):
        raise ValueError("check outstanding dividend entitlement")
    e = normalized / shares
    # Economic anchor for the entitlement buyer. Model all net flows at year end.
    stub = e * gap / 365
    book = q["book"] / q["shares"] + stub + study["pending"]
    payout = 4 * dps
    forecast = dict(book=book, e1=e, e2=e, d1=payout, d2=payout)
    policy = row["policy"]
    r = policy["rates"][1]

    def value(earn):
        return project(book, [(earn, payout)] * 2, r).value

    projection_id = digest(
        [forecast, policy, row["security"], q["acc"], row["cutoff"], row["revision_key"]]
    )
    cached = db.execute("SELECT body FROM forecasts WHERE id=?", [projection_id]).fetchone()
    data = json.loads(cached[0]) if cached else scenarios(forecast, policy)
    if not cached:
        db.execute("INSERT INTO forecasts VALUES (?,?)", [projection_id, encode(data)])
    row.update(data)
    row["research"] = dict(
        gap=gap,
        stub=stub,
        book_per_share=q["book"] / q["shares"],
        forecast=forecast,
        gaap=gaap,
        normalized=normalized,
        gaap_value=value(gaap / shares),
        diluted_value=value(normalized / (q["diluted"] / M)),
        projection_id=projection_id,
        days=(date.fromisoformat(q["end"]) - date.fromisoformat(q["start"])).days + 1,
    )
    row["warnings"].append(study["risk"])
    if "price_error" in row or "quote" not in row or row["quote"]["date"] != row["cutoff"]:
        row["bridge"] = adjustment_path(row, changes, shares, forecast, gaap)
        row["warnings"].append("Supply a raw close on the study date for reverse pricing.")
        return
    price_result(row, policy)
    row["status"] = "Conditional · " + row["status"]
    # With g=0 the two-year identity reduces to P=(E2/r + d1)/(1+r).
    row["research"]["required_e2"] = r * ((1 + r) * row["quote"]["close"] - payout)
    row["research"]["break_even_return"] = row.get("flat_return")
    row["bridge"] = adjustment_path(row, changes, shares, forecast, gaap)
