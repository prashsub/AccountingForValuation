"""Synthetic evidence for the same conditional path used with private statements."""

import pytest

from valuation.history import connect
from valuation.research import M, conditional
from valuation.screen import DEFAULT


def example():
    row = dict(
        security="FIX",
        inputs={"issuer": {"industry": "operating", "class": "common"}, "accessions": []},
        warnings=[],
        policy=DEFAULT,
        cutoff="2025-04-15",
        quote={"date": "2025-04-15", "close": 110},
        revision_key="test",
        status="Insufficient evidence",
    )
    refs = []
    for interim in [False, True]:
        form = "10-Q" if interim else "10-K"
        date = "2025-04-14" if interim else "2025-02-14"
        period = dict(
            form=form,
            acc=form,
            cik="001",
            filed=date,
            accepted=date + "T20:05:00Z",
            start="2025-01-01" if interim else "2024-01-01",
            end="2025-03-31" if interim else "2024-12-31",
        )
        net = 30 if interim else 100
        book = 420 if interim else 400
        values = dict(
            assets=book + 100,
            liabilities=100,
            book=book,
            net=net,
            revenue=net * 5,
            shares=10,
            basic=10,
            diluted=10,
            basic_eps=net / 10,
            eps=net / 10,
        )
        if interim:
            values["ordinary_dps"] = 1
        ref = dict(
            period,
            **values,
            index="index",
            security="FIX",
            currency="USD",
            unit=M,
            scope="consolidated",
            claim="common",
            share_scale="millions",
            opening=400 if interim else 340,
            movements={"oci": 0, "dividends": -10 if interim else -40},
            management_net=28 if interim else 95,
        )
        refs.append(ref)
        facts = {k: v if k.endswith(("eps", "dps")) else v * M for k, v in values.items()}
        actual = dict(
            period,
            **facts,
            income=net * M,
            comprehensive=net * M,
            url="index",
            available="2025-04-15" if interim else "2025-02-15",
            provenance={k: dict(val=v, tag=k) for k, v in facts.items()},
        )
        if interim:
            row["quarter"] = actual
        else:
            row["annual"] = [actual]
    prior = dict(start="2024-01-01", end="2024-03-31", val=20 * M)
    refs[-1].update(
        prior_start=prior["start"],
        prior_end=prior["end"],
        prior_net=20,
        prior_revenue=100,
        prior_management_net=18,
    )
    row["ttm"] = dict(
        income=110 * M,
        current_ytd=dict(start="2025-01-01", duration="quarter"),
        prior_ytd=prior,
        prior_revenue=dict(val=100 * M),
    )
    study = dict(
        annual="10-K", interim="10-Q", events=[], basis="management", pending=1, risk="test"
    )
    return row, refs, study


@pytest.mark.parametrize("basis,expected,pending", [("management", 105, 1), ("reported", 101, 0)])
def test_study(tmp_path, basis, expected, pending):
    row, refs, study = example()
    study.update(
        basis=basis, pending=pending, tax_benefit=1, refunds=6, interest_loss=[2, 6], tax_rate=0.2
    )
    with connect(tmp_path) as db:
        conditional(row, refs, study, db)
    r = row["research"]
    assert r["gaap"] == 110 and r["normalized"] == expected
    f = r["forecast"]
    assert f["book"] == pytest.approx(42 + expected / 10 * 15 / 365 + pending)
    assert f["d1"] == f["d2"] == 4 and f["e1"] == f["e2"] == expected / 10
    assert row["projection"]["value"] == pytest.approx((expected + 4) / 1.1)
    assert r["gaap_value"] == pytest.approx(114 / 1.1)
    assert r["required_e2"] == pytest.approx(11.7)
    assert row["status"].startswith("Conditional")


@pytest.mark.parametrize(
    "issue", ["wrong_units", "missing_dividend", "equity", "event", "prior", "future"]
)
def test_study_rejects(tmp_path, issue):
    row, refs, study = example()
    if issue == "wrong_units":
        refs[0]["unit"] = 1000
    elif issue == "missing_dividend":
        del row["quarter"]["provenance"]["ordinary_dps"]
    elif issue == "equity":
        refs[1]["movements"]["oci"] = 1
    elif issue == "event":
        row["inputs"]["accessions"].append(dict(form="8-K", acc="new", available="2025-04-15"))
    elif issue == "prior":
        refs[1]["prior_start"] = "2024-01-02"
    else:
        row["quarter"]["available"] = "2025-04-16"
    with connect(tmp_path) as db, pytest.raises(ValueError):
        conditional(row, refs, study, db)
    assert "projection" not in row
