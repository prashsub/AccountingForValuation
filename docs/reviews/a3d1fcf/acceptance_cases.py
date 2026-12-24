"""Public metadata boundary checks and annual arithmetic. No eligible feed or prices."""

import hashlib
import json
from decimal import Decimal as D
from decimal import localcontext
from pathlib import Path
from runpy import run_path

import pytest

from valuation.annual_evidence import leads
from valuation.filing_history import BASE, FilingGap, Submissions, amendments, window
from valuation.fiscal import project_years
from valuation.history import digest

ISSUER = "0000789019"
ITEM = "0000950170-24-087843"
LINK = "https://www.sec.gov/Archives/edgar/data/789019/000095017024087843/msft-ex4_26.htm"
FILED = "2024-07-30"
CUTOFF = "2025-12-19"
OBSERVED = "2026-11-07T10:00:00Z"


def columns(*rows):
    keys = [
        "accessionNumber",
        "filingDate",
        "acceptanceDateTime",
        "reportDate",
        "form",
        "primaryDocument",
        "items",
    ]
    return dict(zip(keys, map(list, zip(*rows, strict=True)), strict=True))


# Same public rows as tests/test_filing_history.py. Vary page partition and
# whitespace only. No claim about the partition or retrieval time at Microsoft.
ANNUAL = (ITEM, FILED, "2024-07-30T20:06:22.000Z", "2024-06-30", "10-K", "msft-20240630.htm", "")
AMEND = (
    "0001193125-23-181341",
    "2023-07-03",
    "2023-07-03T20:05:34.000Z",
    "2023-07-01",
    "8-K",
    "d288670d8k.htm",
    "5.03,9.01",
)
LATER = (
    "0001193125-26-448357",
    "2026-11-05",
    "2026-11-05T11:01:52.000Z",
    "2026-11-04",
    "8-K",
    "d177209d8k.htm",
    "5.02",
)


def local_split(folder):
    name = f"CIK{ISSUER}-submissions-001.json"
    url = BASE + name
    older = json.dumps(columns(ANNUAL, AMEND)).encode()
    obj = folder / "objects" / digest(url) / "raw"
    obj.parent.mkdir(parents=True)
    obj.write_bytes(older)
    page = dict(name=name, filingCount=2, filingFrom=AMEND[1], filingTo=FILED)
    body = json.dumps(dict(cik=ISSUER, filings=dict(recent=columns(LATER), files=[page]))).encode()
    receipt = dict(url=url, observed=OBSERVED, sha256=hashlib.sha256(older).hexdigest())
    catalog = {
        ISSUER: dict(
            url=BASE + "CIK" + ISSUER + ".json",
            observed=OBSERVED,
            sha256=hashlib.sha256(body).hexdigest(),
            pages={name: receipt},
        )
    }
    path = folder / (digest(catalog) + ".json")
    path.write_text(json.dumps(catalog), encoding="utf-8")
    return Submissions(body, path), obj


def test_older_page_withdrawal_and_restoration(tmp_path):
    sub, obj = local_split(tmp_path)
    proof = window(sub, ISSUER, AMEND[1], CUTOFF, sub.sha)
    assert set(proof.rows) == {ITEM, AMEND[0]}
    old = obj.read_bytes()
    obj.unlink()
    with pytest.raises(FilingGap):
        window(sub, ISSUER, AMEND[1], CUTOFF, sub.sha)
    obj.write_bytes(old)
    assert window(sub, ISSUER, AMEND[1], CUTOFF, sub.sha) == proof


@pytest.mark.parametrize("cutoff", [CUTOFF, "2026-11-07"])
def test_incorporated_accession_is_independent_of_page_partition(tmp_path, cutoff):
    sub, obj = local_split(tmp_path)
    assert window(sub, ISSUER, AMEND[1], cutoff, sub.sha).rows[ITEM]["filingDate"] == FILED
    refs = {"description": [LINK]}
    assert leads(refs, sub, ISSUER, cutoff)[0]["filed"] == FILED
    obj.unlink()
    assert leads(refs, sub, ISSUER, cutoff)[0]["filed"] is None


@pytest.mark.parametrize("items", ["5.03,9.01", " 5.03 ,9.01"])
def test_unreviewed_amendment_cannot_disappear_on_spacing_change(items):
    changed = (*AMEND[:-1], items)
    recent = columns(LATER, ANNUAL, changed)
    sub = Submissions(json.dumps(dict(cik=ISSUER, filings=dict(recent=recent, files=[]))).encode())
    snap = dict(
        identity=dict(issuer=ISSUER, opening="2024-06-30", closing="2025-06-30", cutoff=CUTOFF),
        links=dict(description=dict(url=LINK, filed=FILED)),
    )
    memo = dict(
        terms_from="2016-12-01",
        amendments=dict(source=sub.sha, events=[], assessment="omission probe only"),
    )
    with pytest.raises(FilingGap):
        amendments(snap, memo, {ISSUER: (None, sub, [None, sub.sha])}, "2025-06-30")


@pytest.mark.parametrize("year,book", [(2025, "343479"), (2026, "442387")])
def test_fiscal_distribution_values_across_rates_without_a_quote(year, book):
    # Public annual figures in millions. Same hurdle-only control as test_forecast.
    controls = run_path(
        str(Path(__file__).resolve().parents[1] / "10310c9" / "acceptance_cases.py")
    )
    raw = controls["observations"](year)
    with localcontext() as ctx:
        ctx.prec = 60
        x = {k: D(v) for k, v in raw.items()}
        cost = x["program"] / x["retired"]
        flows = {
            k: str(x[k])
            for k in (
                "annual",
                "declared",
                "credit",
                "other",
                "issued",
                "withholding",
                "proceeds",
                "vested",
                "espp",
            )
        }
        flows.update(book=book, cover=str(x["stock"]), unit_cost=str(cost))
        policy = dict(years=5, fade=5, rates=[".08", ".10", ".12"], increments=[".10"] * 3)
        paths = project_years(flows, policy)
        income = (
            sum(x[k] for k in ("annual", "credit", "proceeds", "other"))
            - cost * x["issued"]
            - x["withholding"]
        )
        payout = x["declared"] / income
        series = [income * (1 + D(".10") * (1 - payout)) ** t for t in range(5)]
        closing = D(book) + (1 - payout) * sum(series)
        for rate in map(D, policy["rates"]):
            discount = 1 / (1 + rate)
            pv = (
                sum(y * payout * discount**t for t, y in enumerate(series, 1))
                + closing * discount**5
            )
            residual = series[-1] - (closing - series[-1] * (1 - payout)) * rate
            tails = {
                "downside": D(0),
                "base": sum(D(5 - i) / 5 * discount**i for i in range(1, 6)),
                "upside": 1 / rate,
            }
            for name, tail in tails.items():
                path = paths[name]
                assert path["stub"] is None
                actual = {D(k): D(v) for k, v in path["sensitivity"].items()}[rate]
                expected = (pv + residual * tail * discount**5) / x["stock"]
                assert abs(expected - actual) < D("1e-12")
