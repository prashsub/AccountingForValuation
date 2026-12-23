"""Invented observations. No issuer feeds or local configuration needed."""

from types import SimpleNamespace

import pytest

from valuation import sec
from valuation.bridge import adjustment_path, rules, since_previous
from valuation.history import connect, encode
from valuation.screen import DEFAULT, price_result, scenarios


def example(price=180, adjustment=2, reported=160, d=5, rate=0.1, accession="Q"):
    fy = dict(acc="A", end="2024-12-31", source="annual", net=150, management_net=145)
    qt = dict(
        acc=accession,
        end="2025-03-31",
        source="interim",
        net=40,
        management_net=40 - adjustment,
        prior_end="2024-03-31",
        prior_net=30,
        prior_management_net=32,
    )
    changes = list(rules(fy, qt, dict(basis="management")))
    e = (reported - 5 - adjustment - 2) / 10
    f = dict(book=100, e1=e, e2=e, d1=d, d2=d)
    policy = dict(DEFAULT, rates=[0.08, rate, 0.12])
    row = dict(
        security="DEMO",
        policy=policy,
        cutoff="2025-04-25",
        annual=[fy],
        quarter=qt,
        quote=dict(close=price),
        research=dict(forecast=f),
        warnings=[],
        **scenarios(f, policy),
    )
    price_result(row, policy)
    before = encode(row)
    row["bridge"] = adjustment_path(row, changes, 10, f, reported)
    assert encode({k: v for k, v in row.items() if k != "bridge"}) == before
    return row


def test_trailing_sign_and_undo():
    b = example()["bridge"]
    assert b == example()["bridge"]
    assert b["reported"] == b["restored"]
    steps = b["steps"]
    assert [x["amount"] for x in steps] == [-5, -2, -2, 2, 2, 5]
    assert len({x["id"] for x in steps}) == 6
    for change, undo in zip(steps[:3], steps[::-1][:3], strict=True):
        assert undo["supersedes"] == change["id"]
        assert undo["after"] == change["before"]
        assert change["after"]["value"] == pytest.approx((change["after"]["net"] + 5) / 1.1)
    assert abs(b["value_interaction"]) + abs(b["value_residual"]) < 1e-10


def test_fade_conserves_equity():
    x = example()
    y = x["bridge"]["fade"]["years"]
    assert [t["residual"] for t in y[2:]] == pytest.approx(
        [y[1]["residual"] * v / 5 for v in (5, 5, 5, 4, 3, 2, 1, 0)]
    )
    assert all(t["closing"] == pytest.approx(y[1]["closing"]) for t in y[2:])
    assert x["expiry_projection"]["value"] < x["bridge"]["fade"]["value"] < x["projection"]["value"]


def test_price_alone_and_ineligible():
    a, b = example(), example(185)
    assert a["projection"] == b["projection"]
    change = since_previous(a, b)
    assert change["premium"] == change["quote"] == 5
    assert change["value"] == change["threshold"] == 0
    assert "reason" in since_previous(a, dict(b, cutoff="2025-04-26"))
    assert "reason" in since_previous(a, dict(b, code="new"))
    del b["growth"]
    assert "premium" not in since_previous(a, b)


def test_accession_policy_and_forecast():
    a, b = example(), example(190, 4, 170, 6, 0.11, "amended")
    x = since_previous(a, b)
    assert x["source_changed"]
    assert x["reported"] == pytest.approx(10 / 1.1)
    assert x["decisions"] == pytest.approx(-2 / 1.1)
    assert x["payout"] == pytest.approx(1 / 1.1)
    assert x["policy"] == pytest.approx((15.9 / 0.11 + 6) / 1.11 - 165 / 1.1)
    assert x["residual"] == pytest.approx(0, abs=1e-10)
    assert x["premium"] == pytest.approx(10 - x["value"])


def test_tax_once_and_evidence():
    study = dict(basis="reported", tax_benefit=2, refunds=10, interest_loss=[2, 6], tax_rate=0.2)
    q = dict(end="2025-03-31")
    assert [x["amount"] for x in rules({}, q, study)] == pytest.approx([-2, -8, -3.2])
    with pytest.raises(ValueError):
        list(rules({}, q, dict(study, tax_rate=1)))
    with pytest.raises(KeyError):
        list(rules({}, q, dict(basis="management")))


def test_prior_year_cannot_supply_current_shares():
    doc = dict(
        metadata={"end": "2025-12-31"},
        retrieved="2026-02-10",
        sources={},
        mapping={},
        scope="issuer-wide",
        taxonomy="example",
        facts=[dict(field="shares", duration="instant", start=None, end="2024-12-31", val=100)],
    )
    current = sec.annual(doc, {})
    assert "shares" not in current and "shares" not in current["provenance"]
    with pytest.raises(ValueError, match="missing shares"):
        sec.reconcile(dict(current, assets=120, liabilities=20, book=100, income=10), 1)


def test_partial_failure_withholds_inference(tmp_path, monkeypatch):
    def broken(row, *args):
        row.update(growth=0.09, status="Conditional", projection={"value": 99}, checks=[])
        raise ValueError("late validation failed")

    monkeypatch.setattr(sec, "ingest", lambda *args: ({}, "synthetic"))
    monkeypatch.setattr(sec, "analyze", lambda *args: None)
    monkeypatch.setattr(sec, "conditional", broken)
    path = tmp_path / "refs.json"
    path.write_text("[]")
    issuer = {
        "security": "S",
        "cik": "1",
        "class": "common",
        "industry": "operating",
        "study": {"basis": "management"},
        "study_date": "2025-04-25",
    }
    cfg = dict(issuers=[issuer], statements=path, prices=tmp_path / "missing.csv")
    with connect(tmp_path) as db:
        (row,) = sec.refresh(db, cfg, SimpleNamespace(offline=True, as_of=None), DEFAULT, "test")
    assert row["failed"] and row["status"] == "Insufficient evidence"
    assert "growth" not in row and "projection" not in row
