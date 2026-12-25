"""Offline, issuer-level Federal Reserve disclosures. Never an equity valuation."""

import csv
import hashlib
import io
import re
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import NamedTuple

from .annual_screen import read
from .bundles import check
from .history import digest


class Release(NamedTuple):
    since: str
    published: str
    page: int
    results_hash: str
    schedule_hash: str


# Restrict use to reviewed windows within each surcharge year.
RELEASES = {
    2025: Release(
        "2025-10-01",
        "20250829",
        4,
        "daee32cd804e6f1c8999dd718ed804167dfadd05f6feeb554cd2139aa30e89b6",
        "d4fa619b0a56edfa4f99107142bb9b7066d62124fa933a475224640cfa2f4ac7",
    ),
    2026: Release(
        "2026-07-01",
        "20260624",
        3,
        "320f742b7ac6098af612bd0c3bbb42815663eea9a05c46c8190f86f57569059d",
        "7a628b4395bca88cbd21f0600424fe41bc353058c7b3b6e386edb43ec8d17290",
    ),
}
BASE = "https://www.federalreserve.gov/"


def schedule(at):
    release = RELEASES.get(at.year)
    check(release is not None and at.isoformat() >= release.since, "outside reviewed period")
    return release


def components(values):
    check(
        isinstance(values, list)
        and len(values) == 4
        and all(isinstance(v, str) and re.fullmatch(r"[0-9]+[.][0-9]", v) for v in values),
        "explicit published percentages required",
    )
    minimum, buffer, surcharge, total = map(Decimal, values)
    check(
        minimum == Decimal("4.5")
        and buffer >= Decimal("2.5")
        and minimum + buffer + surcharge == total,
        "unreconciled requirement",
    )
    return dict(zip(("minimum", "stress_buffer", "surcharge", "total"), values, strict=True))


def legal(value):
    return re.sub("[^A-Z0-9]", "", value.upper().replace("&", "AND"))


def verified(path, pin):
    raw = path.read_bytes()
    check(hashlib.sha256(raw).hexdigest() == pin, "changed disclosure")
    return raw


def review_capital(pointer, row):
    at = date.fromisoformat(row["cutoff"])
    release = schedule(at)
    intake = row["review"]
    cik = intake["issuer_id"]
    check(re.fullmatch("[0-9]{10}", cik), "issuer required")
    path = Path(pointer)
    decision = read(path)[cik][at.isoformat()]
    key = decision["rssd"]
    name = legal(intake["issuer"])
    check(
        decision["review"] == "assisted"
        and decision["active"] is True
        and re.fullmatch("[1-9][0-9]*", key)
        and name
        and legal(decision["table_name"]) == name
        and decision["id"]
        == digest(
            {k: v for k, v in decision.items() if k != "id"}
            | {"issuer_id": cik, "cutoff": at.isoformat()}
        ),
        "review required",
    )
    pdf = f"large-bank-capital-requirements-{release.published}.pdf"
    results = f"public_results_DFAST_{at.year}.csv"
    verified(path.parent / pdf, release.schedule_hash)
    requirement = components(decision["table_percent"])
    raw = verified(path.parent / results, release.results_hash)
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
    (item,) = [
        r
        for r in reader
        if r["id_rssd"] == key
        and r["exercise_name"] == f"{at.year} Stress Test"
        and r["scenario_id"] == "3"
    ]
    check(
        legal(item["disclosure_legal_name"]) == name
        and item["dt_exercise_quarter"] == f"12/31/{at.year - 1}"
        and item["scenario_name"] == "Supervisory Severely Adverse",
        "exercise mismatch",
    )
    fields = [item[f"common_equity_tier1_{field}_rat"] for field in ("actual", "min", "end")]
    rwa = item["rwa_standardized_appr_actual_amt"]
    interest = item["income_net_interest_amt"]
    check(
        all(re.fullmatch(r"-?[0-9]+(?:[.][0-9]+)?", v) for v in [*fields, rwa, interest]),
        "missing published amount",
    )
    actual, low, end = fields
    check(Decimal(low) <= Decimal(end) and Decimal(rwa) > 0, "invalid amounts")
    return dict(
        issuer_id=cik,
        rssd=key,
        legal_name=item["disclosure_legal_name"],
        reviewed_for=at.isoformat(),
        decision=decision["id"],
        review="assisted",
        schedule=BASE + "publications/files/" + pdf,
        page=release.page,
        schedule_hash=release.schedule_hash,
        results=BASE + "supervisionreg/files/" + results,
        results_hash=release.results_hash,
        first_use=release.since,
        required_pct=requirement,
        reported=dict(as_of=f"{at.year - 1}-12-31", cet1_pct=actual, standardized_rwa_usd_bn=rwa),
        projected=dict(
            scenario=item["scenario_name"],
            minimum_pct=low,
            ending_pct=end,
            decline_pp=str(Decimal(actual) - Decimal(low)),
            net_interest_usd_bn=interest,
        ),
    )
