"""Historical controls from the 95a5563 independent review."""

from decimal import Decimal as D

import pytest

from valuation.forecast import anchors, dated_stub


@pytest.mark.parametrize("session,days", [("2025-12-19", 80), ("2026-12-18", 79)])
def test_stub_uses_original_september_record_and_payment(session, days):
    y = session[:4]
    dates = (
        y + "-09-15",
        y + "-11-" + ("20" if days == 80 else "19"),
        y + "-12-" + ("11" if days == 80 else "10"),
    )
    assert dated_stub(y + "-09-30", session, *dates) == days
    with pytest.raises(ValueError):
        dated_stub(y + "-09-30", dates[1], *dates)
    with pytest.raises(ValueError):
        dated_stub(y + "-09-30", session, *reversed(dates))


def test_investment_removal_is_an_explicit_election():
    assert anchors(D("142631"), D("134375"), "strip") == D("134375")
    assert anchors(D("142631"), D("134375"), "retain") == D("142631")
    with pytest.raises(ValueError):
        anchors(D("104912"), None, "strip")
    with pytest.raises(ValueError):
        anchors(D("142631"), D("134375"), None)


def september_case():
    # Rounded statement amounts (millions) from 0000950170-25-100235
    # and 0001193125-25-256321. No share price or implied market inputs.
    inputs = dict(
        annual=101832,
        declared=24677,
        proceeds=2056,
        credit=11974,
        other=-2,
        issued=31,
        unit_cost=str(D(18424) / 31),
        stock=7434,
        cover="7432.377655",
        days=80,
        book=363076,
        trailing=104912,
        current_adjustment=3086,
        prior_adjustment=523,
        current_core=30833,
        prior_core=25190,
    )
    policy = dict(
        method="common-reinvestment-1",
        years=5,
        rates=[".08", ".10", ".12"],
        investment="retain",
        awards="offset-at-annual-cost",
        oci="no-directional-drift",
        stub="actual-365-cum",
        terminal="expire-low-flat-others",
    )
    return inputs, policy


def test_economic_increment_replacement_and_terminal_distribution():
    from decimal import Inexact, localcontext

    from valuation.forecast import scenarios

    x, policy = september_case()
    case = scenarios(x, policy)
    with localcontext() as ctx:
        ctx.prec = 1
        ctx.traps[Inexact] = True
        assert scenarios(x, policy) == case
    from valuation.forecast_report import scenario_lines, schedules

    for line in scenario_lines(case):
        line.encode("cp1252")

    for headings, rows in schedules({"forward": case}):
        assert len(headings) == 7
        for row in rows:
            assert len(row) == len(headings)
            " ".join(row).encode("cp1252")
    paths = case["paths"]
    assert D(paths["downside"]["value"]) < D(paths["base"]["value"]) < D(paths["upside"]["value"])
    for name, p in paths.items():
        assert p["value"] == p["expiry" if name == "downside" else "persistent"]
        assert D(p["value"]).quantize(D(".01")) == D(p["distribution_value"]).quantize(D(".01"))
        assert D(p["sensitivity"]["0.08"]) > D(p["value"]) > D(p["sensitivity"]["0.12"])
        assert p["stub"]["dividends"] == "0"
        assert p["stub"]["shares_out"] == x["cover"]
        prev = p["stub"]
        for row in p["years"]:
            assert row["opening"] == prev["closing"]
            assert row["issued"] == row["retired"]
            assert row["shares_in"] == row["shares_out"] == x["cover"]
            assert D(row["growth"]) <= D(case["recent_growth"])
            if "year" in prev:
                with localcontext() as ctx:
                    ctx.prec = 50
                    assert D(prev["incremental_earnings"]) == D(prev["reinvested"]) * D(
                        p["increment"]
                    )
                    assert D(row["opening"]) == D(prev["opening"]) + D(prev["reinvested"])
            prev = row
        with localcontext() as ctx:
            ctx.prec = 50
            normal = D(prev["closing"]) * D(p["rate"])
            assert D(p["terminal_income"]) == (
                normal if name == "downside" else normal + D(prev["residual"])
            )


def test_thesis_requires_supported_economics():
    from valuation.forecast import scenarios

    x, p = september_case()
    for edit in (
        dict(investment="strip"),
        dict(years=1),
        dict(rates=p["rates"][::-1]),
        dict(awards=""),
        dict(terminal=""),
        dict(stub="reporting-anchor"),
    ):
        with pytest.raises(ValueError):
            scenarios(x, dict(p, **edit))


def test_intervening_offering_blocks_roll_to_december():
    from valuation.forecast_bridge import interim
    from valuation.history import digest

    event = dict(form="424B2", acc="0001193125-26-437008", items="", name="d150456d424b2.htm")
    snapshot = {"events": [event]}
    review = dict(
        evidence=digest(snapshot),
        resolution="same-common",
        policy={"stub": "actual-365-cum"},
        class_scope="Common",
        awards="Equity",
        events="Terms missing",
        financing="Unresolved",
        persistence="Strip",
        distributions="Declared",
        reinvestment="See path",
        uncertainty="Offering",
    )
    with pytest.raises(ValueError, match="interim terms"):
        interim(review, snapshot)
    with pytest.raises(ValueError, match="unreviewed"):
        interim(review, {"events": []})


def test_separate_replacement_fades_and_freezes_the_unit_count():
    from decimal import localcontext

    from valuation.common_forecast import forecast

    # FY2025 common movements and employee note. Amounts in millions.
    with localcontext() as ctx:
        ctx.prec = 50
        data, _ = september_case()
        x = {k: D(v) for k, v in data.items()}
        x.update(
            unit_cost=D(13000) / 31,
            replacement=D(13000),
            withholding=D(5400),
            vested=D(38),
            espp=D(6),
        )
        rate = D(".10")
        v = forecast(x, x["trailing"], rate, rate, 5, "fade", 5, None)
        assert D(v["expiry"]) < D(v["value"]) == D(v["fade"]) < D(v["persistent"])
        assert abs(D(v["value"]) - D(v["distribution_value"])) < D("1e-12")
        for row in v["years"]:
            assert D(row["issued"]) == D(row["retired"]) == 31
            assert D(row["withholding"]) > 0

            def a(key):
                return D(row[key])

            assert abs(
                a("closing")
                - (
                    a("opening")
                    + a("earnings")
                    + a("compensation")
                    + a("other")
                    + a("issues")
                    - a("repurchases")
                    - a("withholding")
                    - a("dividends")
                )
            ) < D("1e-12")


def test_dated_parts_reconcile_and_reject_a_changed_dividend():
    from copy import deepcopy
    from decimal import localcontext

    from valuation.common_attribution import components
    from valuation.common_forecast import forecast

    with localcontext() as ctx:
        ctx.prec = 50
        data, _ = september_case()
        x = {k: D(v) for k, v in data.items()}
        for tail in ("expiry", "fade", "flat"):
            path = forecast(x, x["trailing"], D(".10"), D(".10"), 5, tail, 5, None)
            result = components(path, 5)
            assert abs(D(result["dividends"]) - D(path["value"])) < D("1e-12")
            altered = deepcopy(path)
            altered["years"][0]["dividends"] = altered["years"][1]["dividends"]
            with pytest.raises(ValueError):
                components(altered, 5)


def test_implied_persistence_requires_a_bounded_identifiable_premium():
    from decimal import localcontext

    from valuation.challenge import inverse
    from valuation.common_forecast import forecast

    with localcontext() as ctx:
        ctx.prec = 50
        data, _ = september_case()
        x = {k: D(v) for k, v in data.items()}
        path = forecast(x, x["trailing"], D(".10"), D(".10"), 5, "fade", 5, None)
        lo, hi = path["expiry"], path["persistent"]
        assert inverse(lo, hi, lo)["fraction"] == "0"
        assert inverse(lo, hi, hi)["fraction"] == "1"
        fit = inverse(lo, hi, path["value"])
        assert fit["status"] == "unique" and abs(D(fit["error"])) < D(".01")
        assert inverse(lo, hi, D(hi).next_plus())["status"] == "outside bounds"
        assert inverse(lo, lo, lo)["status"] == "unidentified"
        assert inverse(hi, hi, lo)["status"] == "outside bounds"


def test_business_growth_inverse_preserves_the_zero_growth_boundary():
    from decimal import localcontext

    from valuation.residual_growth import reprice, solve

    # Public expiry, fade and flat sensitivities. No market observations.
    for e, fade, f in (("92.64", "106.49", "176.09"), ("117.17", "133.52", "215.60")):
        with localcontext() as context:
            context.prec = 6
            assert solve(e, f, ".10", f)["growth"] == "0"
            lower = solve(e, f, ".10", fade)
            assert -1 < D(lower["growth"]) < 0
            assert abs(D(lower["error"])) < D(".01")
            upper = solve(e, fade, ".10", f)
            assert 0 < D(upper["growth"]) < D(".10")
            assert abs(reprice(e, fade, ".10", upper["growth"]) - D(f)) < D(".01")


def test_business_growth_refuses_singular_or_unverified_inputs(monkeypatch):
    from valuation import residual_growth as g

    e, f, r = "92.64", "176.09", ".10"
    for invalid in (e, "0", "-1", "NaN", "Infinity", None, True, 1.0):
        with pytest.raises((ValueError, ArithmeticError)):
            g.solve(e, f, r, invalid)
    for bounds in ((e, e, r), (f, e, r), ("0", f, r), (e, f, "0"), (e, f, "-1")):
        with pytest.raises(ValueError):
            g.solve(*bounds, f)
    for rate in ("-1", r, f):
        with pytest.raises(ValueError):
            g.reprice(e, f, r, rate)
    assert g.question({}, {"close": f}) is None
    monkeypatch.setattr(g, "reprice", lambda *args: D(e))
    with pytest.raises(ValueError, match="Repricing"):
        g.solve(e, f, r, f)


def fiscal_control():
    # The annual filing only, 0000950170-25-100235, in millions.
    # Reuse the existing hurdle-only arithmetic control, never an eligible valuation.
    from decimal import localcontext

    with localcontext() as c:
        c.prec = 50
        data, old = september_case()
        flows = {
            k: str(data[k]) for k in ("annual", "issued", "declared", "credit", "proceeds", "other")
        }
        flows.update(
            book="343479",
            cover="7434",
            unit_cost=str(D(13000) / 31),
            vested="38",
            espp="6",
            withholding="5400",
        )
        policy = dict(years=5, fade=5, rates=old["rates"], increments=[old["rates"][1]] * 3)
        return flows, policy


def test_fiscal_projection_independent_distribution_and_no_stub():
    from decimal import localcontext

    from valuation.fiscal import project_years

    with localcontext() as c:
        c.prec = 50
        flows, policy = fiscal_control()
        paths = project_years(flows, policy)
        assert paths == project_years(flows, policy)
        for path in paths.values():
            assert path["stub"] is None
            book = D(flows["book"])
            pv = D(0)
            rate = D(path["rate"])
            for i, r in enumerate(path["years"], 1):
                assert D(r["opening"]) == book and D(r["charge"]) == rate * book
                net = D(r["owner_earnings"])
                assert net - rate * book == D(r["residual"])
                assert D(r["issued"]) == D(r["retired"]) == 31
                assert D(r["withholding"]) > 0 and D(r["shares_out"]) == 7434
                pv += D(r["dividends"]) / (1 + rate) ** i
                book += net - D(r["dividends"])
                assert book == D(r["closing"])
            # Independent flat-book dividends after explicit reinvestment.
            premium = D(path["years"][-1]["residual"])
            for j in range(1, 6):
                weight = {"expiry": D(0), "fade": D(5 - j) / 5, "flat": D(1)}[path["terminal"]]
                pv += (rate * book + premium * weight) / (1 + rate) ** (5 + j)
            pv += (book + (premium / rate if path["terminal"] == "flat" else 0)) / (1 + rate) ** 10
            assert abs(pv / 7434 - D(path["value"])) < D("1e-12")


def test_fiscal_rejects_incomplete_flows_and_dated_or_conflicting_assumptions():
    from valuation.fiscal import project_years

    flows, policy = fiscal_control()
    for k in flows:
        with pytest.raises(ValueError):
            project_years({name: v for name, v in flows.items() if name != k}, policy)
    with pytest.raises(ValueError):
        project_years(dict(flows, days=september_case()[0]["days"]), policy)
    with pytest.raises(ValueError):
        project_years(flows, dict(policy, rates=policy["rates"][::-1]))
    with pytest.raises(ValueError):
        project_years(dict(flows, issued=flows["cover"]), policy)
