"""Optional point-in-time comparison of residual growth demands with reported history."""

import argparse
import csv
import io
import json
import math
from collections import Counter
from pathlib import Path
from statistics import median
from zipfile import ZipFile

from . import index_assessment as ua
from . import index_model
from .index_annual import ratio
from .index_claims import require
from .index_market import frozen
from .index_refresh import read_snapshot
from .index_screen import digest
from .index_sources import day, encoded, load_member, members, sha
from .operating_history import FLOW
from .sustainability import ACQUIRED, PROCEEDS, transition

VERSION = "index-sustainability-1"
EXTRA = dict(buybacks=FLOW["purchases"], issuance=PROCEEDS, stock_comp=FLOW["compensation"],
             goodwill_added=ACQUIRED, purchases_of_businesses="PaymentsToAcquireBusinessesNetOfCashAcquired",
             total_dividends="PaymentsOfDividends")
RATES = ua.RATES


def amount(gaap, year, tag):
    """Never borrow a comparative, another filing, a different duration or an alias."""
    units = gaap.get(tag, {}).get("units", {})
    points = {(u, p["val"]) for u, values in units.items() for p in values
              if p["form"] == "10-K" and p.get("fp") == "FY"
              and p["accn"] == year["accession"] and p["filed"] == year["filed"]
              and p["end"] == year["end"] and p.get("start") == year["start"]}
    if len(points) == 1:
        u, value = points.pop()
        if u == "USD" and type(value) is int and value >= 0:
            return value


def total(rows, key):
    values = [r.get(key) for r in rows]
    return sum(values) if values and None not in values else None


def difference(a, b):
    return a - b if a is not None and b is not None else None


def pace(values, low, high):
    """No sign-crossing CAGR, and no extrapolation from a shorter window."""
    if len(values) != 4 or any(x is None or x <= 0 for x in values):
        return dict(compound=None, cleared=None, finding="unavailable")
    compound = (values[-1] / values[0]) ** (1 / 3) - 1
    cleared = sum(b > a * (1 + high) for a, b in zip(values, values[1:]))
    if compound < low:
        finding = "shortfall"
    elif compound <= high:
        finding = "overlap"
    else:
        finding = "repeated" if cleared == 3 else "uneven"
    return dict(compound=compound, cleared=cleared, finding=finding)


def eligible(row):
    return (row["usable_five_years"] == "True" and not row["normalized_eps"]
            and row["category"] == "A" and "REIT" not in row["industry"].upper()
            and all(row[f"growth_{n}"] != "" for n in RATES))


def share_units(values):
    """Use the standalone screen's broad share-scale guard, never rescale a fact."""
    shares = values.get("basic_shares")
    closing = values.get("closing_shares")
    return bool(shares and shares > 0 and (closing is None or
                (closing > 0 and .5 < shares / closing < 2)))


def annual_row(year, previous, gaap, financial):
    v = year["values"]
    net, equity, assets = (v[k] for k in ("net_income", "parent_equity", "assets"))
    opening = previous["values"]["parent_equity"] if previous else None
    sales, cash, capex = (v.get(k) for k in ("revenue", "cash_flow", "capex"))
    supplement = {key: amount(gaap, year, tag) for key, tag in EXTRA.items()}
    dividend = v.get("dividends_paid")
    if dividend is None:
        dividend = supplement["total_dividends"]
    scope = ("common" if "dividends_paid" in v else "total" if dividend is not None else None)
    retained = difference(net, dividend)
    after_repurchases = difference(retained, supplement["buybacks"])
    free = None if financial else difference(cash, capex)
    row = dict(start=year["start"], end=year["end"], filed=year["filed"], accession=year["accession"],
               filing_flags=", ".join(year["flags"]), senior=year["senior_evidence"],
               net_income=net, opening_parent_equity=opening, parent_equity=equity,
               roe=ratio(net, opening), basic_eps=v["basic_eps"], basic_shares=v.get("basic_shares"),
               share_scale_ok=share_units(v), closing_shares=v.get("closing_shares"),
               assets=assets, assets_to_equity=ratio(assets, equity), revenue=sales,
               operating_margin=ratio(v.get("operating_income"), sales), net_margin=ratio(net, sales),
               asset_turnover=ratio(sales, assets), cash_flow=cash, capex=capex,
               capex_to_sales=None if financial else ratio(capex, sales),
               cash_conversion=None if financial else ratio(cash, net),
               after_capex=free, cash_less_earnings=None if financial else difference(cash, net),
               dividends=dividend, dividend_scope=scope, retention=ratio(retained, net),
               retention_after_buybacks=ratio(after_repurchases, net),
               after_distributions=difference(difference(free, dividend), supplement["buybacks"]),
               **supplement)
    for n in RATES:
        charge = n / 100 * opening if opening is not None and opening > 0 else None
        row[f"parent_residual_{n}"] = difference(net, charge)
        row[f"residual_per_share_{n}"] = (difference(v["basic_eps"], ratio(charge, v.get("basic_shares")))
                                         if row["share_scale_ok"] and not row["senior"]
                                         and not (previous and previous["senior_evidence"]) else None)
    return row


def basis_hold(row, history):
    if row["interim_accession"] or row["basis_accession"] != history[-1]["accession"]:
        return "different period or filing"
    if int(row["classes"]) != 1 or row["method"] != "annual":
        return "class or cover proxy"
    if any(h["senior"] for h in history):
        return "historical senior claims"
    if any(h["parent_equity"] <= 0 for h in history):
        return "nonpositive equity"
    if not math.isclose(float(row["common_book_proxy"]) * float(row["shares"]),
                        history[-1]["parent_equity"], rel_tol=1e-10):
        return "parent and common equity differ"
    if float(row["assessment_eps"]) != history[-1]["basic_eps"]:
        return "different earnings basis"
    if any("subsequent split" in h["filing_flags"] for h in history[1:]):
        return "unbridged split"
    if any(not h["share_scale_ok"] for h in history[1:]) or any(
            not .5 < b["basic_shares"] / a["basic_shares"] < 2
            for a, b in zip(history[1:], history[2:])):
        return "missing or inconsistent share scale"
    return ""


def fundamentals(history, financial):
    recent = history[1:]
    last = history[-1]
    returns = [h["roe"] for h in recent]
    income = total(history, "net_income")
    cash = total(history, "cash_flow")
    dividends = total(history, "dividends")
    repurchases = total(history, "buybacks")
    retained = difference(income, dividends)
    after_buybacks = difference(retained, repurchases)
    book_change = last["parent_equity"] - history[0]["parent_equity"]
    latest_margin = last["operating_margin"]
    amounts = dict(
        first_year=history[0]["end"], last_year=last["end"], latest_roe=last["roe"],
        median_roe=median(returns) if None not in returns else None,
        operating_margin=latest_margin, margin_change=difference(latest_margin, history[0]["operating_margin"]),
        asset_turnover=last["asset_turnover"], leverage_change=difference(
            last["assets_to_equity"], history[0]["assets_to_equity"]),
        parent_equity_change=book_change, five_year_income=income,
        five_year_dividends=dividends, five_year_buybacks=repurchases,
        five_year_issuance=total(history, "issuance"),
        five_year_stock_comp=total(history, "stock_comp"),
        observed_retention=ratio(retained, income),
        retention_after_buybacks=ratio(after_buybacks, income),
        acquisition_observed=any(h.get("purchases_of_businesses") or h.get("goodwill_added") for h in history),
        financial=financial, cash_status="sector excluded" if financial else
        "incomplete" if cash is None or income <= 0 else "available",
        five_year_cash_flow=cash, five_year_capex=total(history, "capex"),
        cash_conversion=None if financial else ratio(cash, income),
        cash_after_capex=total(history, "after_capex"),
        cash_after_distributions=total(history, "after_distributions"),
        cash_covers_income_years=sum(h["cash_flow"] >= h["net_income"] for h in history)
        if not financial and cash is not None else None)
    return amounts


def challenge(row, history, metrics, n):
    rate = n / 100
    g, low, high = (float(row[f"{k}_{n}"]) for k in ("growth", "low", "high"))
    price, book, eps = (float(row[k]) for k in ("close", "common_book_proxy", "assessment_eps"))
    residual = eps - rate * book
    require(-1 < low <= g <= high < rate and price > 0 and book > 0
            and abs(book + residual / (rate - g) - price) <= .01, "inconsistent growth inputs")
    recent = history[1:]
    points = [(h["net_income"], h["opening_parent_equity"]) for h in recent]
    aggregate = transition(points, rate) if min(b for _, b in points) > 0 else {}
    series = [h[f"residual_per_share_{n}"] for h in recent]
    hold = basis_hold(row, history)
    if residual <= 0:
        hold = "nonpositive market residual"
    result = pace([] if hold else series, low, high)
    if result["compound"] is None and not hold:
        hold = "nonpositive residual in history"
    roe = metrics["median_roe"]
    # Fixed shares and constant ROE imply g = ROE * retention for a stable spread.
    required = g / roe if not hold and g > 0 and roe is not None and roe > rate else None
    gap = difference(metrics["retention_after_buybacks"], required)
    movement = None
    if not hold:
        movement = recent[-1]["basic_shares"] / recent[0]["basic_shares"] - 1
    return dict(hurdle=n, implied_growth=g, stress_low=low, stress_high=high,
                premium_fraction=float(row[f"premium_fraction_{n}"]),
                market_residual=residual, required_three_year_change=(1 + g) ** 3 - 1,
                latest_growth=series[-1] / series[-2] - 1 if not hold else None,
                historical_growth=result["compound"], historical_less_implied=difference(result["compound"], g),
                years_clearing_high=result["cleared"], finding=result["finding"], hold=hold,
                positive_parent_residual_years=sum(h["roe"] > rate for h in recent)
                if all(h["roe"] is not None for h in recent) else None,
                aggregate_growth=aggregate.get("growth"), incremental_parent_return=aggregate.get("incremental"),
                basic_share_change=movement, required_retention=required,
                retention_headroom=gap)


def evidence_notes(metrics, case):
    supporting, contrary = [], []
    if case["finding"] == "unavailable":
        contrary.append(case["hold"])
    elif case["finding"] == "shortfall":
        contrary.append("three-year pace below requirement")
    elif case["finding"] == "overlap":
        contrary.append("historical pace inside sensitivity interval")
    else:
        supporting.append("three-year pace above requirement")
        if case["finding"] == "uneven":
            contrary.append("pace not repeated every year")
    for field, cutoff, yes, no in (
        ("cash_conversion", 1, "cash covered earnings", "operating cash below earnings"),
        ("cash_after_distributions", 0, "cash covered capex and payouts", "cash short of capex and payouts"),
        ("margin_change", 0, "operating margin held or rose", "operating margin fell"),
        ("incremental_parent_return", case["hurdle"] / 100, "incremental return met hurdle",
         "incremental return below hurdle"),
        ("retention_headroom", 0, "cash retention met illustration", "cash retention below illustration"),
    ):
        value = metrics.get(field, case.get(field))
        if value is not None:
            (supporting if value >= cutoff else contrary).append(yes if value >= cutoff else no)
    if case["latest_growth"] is not None and case["latest_growth"] < 0:
        contrary.append("latest residual per share declined")
    if metrics["acquisition_observed"]:
        contrary.append("check acquired contribution")
    if case["basic_share_change"] is not None and case["basic_share_change"] < 0:
        contrary.append("fewer shares lifted per-share growth")
    if metrics["leverage_change"] is not None and metrics["leverage_change"] > 0:
        contrary.append("assets per equity dollar rose")
    return dict(supporting=" | ".join(supporting), challenges=" | ".join(contrary))


def analyze(row, years, doc):
    require(index_model.usable(years) and all(day(y["filed"]) < day(row["as_of"]) for y in years)
            and row["annual_accession"] == years[0]["accession"], "unusable history")
    financial = row["sector"] == "Financials"
    gaap = doc["facts"]["us-gaap"]
    seq = years[::-1]
    history = [annual_row(y, seq[i-1] if i else None, gaap, financial) for i, y in enumerate(seq)]
    metrics = fundamentals(history, financial)
    cases = [challenge(row, history, metrics, n) for n in RATES]
    identity = {k: row[k] for k in ("symbol", "cik", "company", "sector", "as_of")}
    main = cases[1]
    notes = evidence_notes(metrics, main)
    summary = dict(identity, finding_10=main["finding"], hold_10=main["hold"],
                   implied_growth_10=main["implied_growth"], historical_growth_10=main["historical_growth"],
                   latest_growth_10=main["latest_growth"],
                   years_clearing_high_10=main["years_clearing_high"],
                   premium_fraction_10=main["premium_fraction"],
                   required_retention_10=main["required_retention"],
                   retention_headroom_10=main["retention_headroom"],
                   incremental_parent_return=main["incremental_parent_return"],
                   positive_parent_years_10=main["positive_parent_residual_years"],
                   aggregate_growth_10=main["aggregate_growth"], basic_share_change=main["basic_share_change"],
                   finding_8=cases[0]["finding"], finding_12=cases[2]["finding"],
                   basis=row["basis"], method=row["method"], basis_accession=row["basis_accession"],
                   interim_accession=row["interim_accession"], price_file=row["price_file"],
                   price_line=row["price_line"], close=row["close"], **notes, **metrics)
    return summary, [dict(identity, **h) for h in history], [dict(identity, **item) for item in cases]


def report(rows, records, facts):
    selected = [r for r in rows if eligible(r)]
    ciks = {r["cik"] for r in selected}
    require(len(ciks) == len(selected) and ciks, "empty or duplicate issuer cohort")
    summaries, periods, rates = [], [], []
    with ZipFile(facts) as archive:
        index = members(archive, ciks)
        for row in selected:
            cik = row["cik"]
            doc, fingerprint = load_member(archive, index, cik)
            record = records[cik]
            require(doc is not None and fingerprint == record["sources"]["facts"], "wrong issuer archive")
            summary, history, cases = analyze(row, record["years"], doc)
            summaries.append(summary)
            periods.extend(history)
            rates.extend(cases)
    coverage = dict(authorized=True, companies=len(selected), roster=len(rows),
                    by_rate={str(n): Counter(r[f"finding_{n}"] for r in summaries) for n in RATES},
                    holds_10=Counter(r["hold_10"] for r in summaries if r["hold_10"]),
                    cash_status=Counter(r["cash_status"] for r in summaries),
                    complete_payouts=sum(r["retention_after_buybacks"] is not None for r in summaries),
                    retention_tests=sum(r["retention_headroom_10"] is not None for r in summaries),
                    all_rates_repeated=sum(all(r[f"finding_{n}"] == "repeated" for n in RATES)
                                           for r in summaries))
    return {"sustainability.csv": ua.table(summaries), "annual.csv": ua.table(periods),
            "hurdles.csv": ua.table(rates)}, coverage


def verified_input(assessment, folder, facts, snapshot, packet):
    # Check current permissions even when an earlier assessment is still on disk.
    comparisons, key = ua.replay(packet, folder, facts, read_snapshot(snapshot)["as_of"], snapshot)
    if not key:
        return None
    paths = ("manifest.json", "evidence.json", "assessments.csv", "financials.csv",
             "standalone.json", "coverage.json", "comparison.json")
    if (assessment / "refresh.csv").is_file():
        paths += ("refresh.csv",)
    data = {k: (assessment / k).read_bytes() for k in paths}
    require(digest(encoded({k: digest(v) for k, v in data.items()})) == assessment.name,
            "assessment checksum failed")
    meta = json.loads(data["manifest.json"])
    before = read_snapshot(snapshot)
    session = before["as_of"]
    manifest, stocks, roster = frozen(folder)
    require(meta["version"] == ua.VERSION and meta["historical_run"] == key
            and meta["snapshot"] == snapshot.name and meta["session"] == session
            and meta["annual"] == folder.name == before["cohort"]
            and meta["facts"] == before["facts"] == manifest["companyfacts_sha256"] == sha(facts),
            "incompatible assessment")
    records = json.loads(data["evidence.json"])
    require(records.keys() == roster.keys() == before["records"].keys(), "cohort mismatch")
    screens = ua.independent(stocks, records, day(session))
    files, _ = ua.report(screens, records, comparisons, session, before["records"])
    require(all(raw == data[k] for k, raw in files.items())
            and encoded(ua.comparison_evidence(comparisons)) == data["comparison.json"],
            "different historical projection")
    return data["assessments.csv"], records, meta


def run(assessment, folder, facts, snapshot, packet, out):
    if (any(out.resolve().is_relative_to(p.parent.parent.resolve()) for p in (assessment, folder, snapshot))
            or (out.exists() and any(out.iterdir()) and not (out / VERSION).is_file())):
        raise ValueError("use a dedicated private study directory")
    verified = verified_input(assessment, folder, facts, snapshot, packet)
    if verified is None:
        files, coverage = {}, dict(authorized=False, reason="no current market permission")
    else:
        raw, records, meta = verified
        rows = list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))))
        files, coverage = report(rows, records, facts)
        require(sha(facts) == meta["facts"], "archive changed during study")
        files["manifest.json"] = encoded(dict(
            version=VERSION, assessment=assessment.name, facts=meta["facts"], session=meta["session"],
            snapshot=snapshot.name, roster_as_of=meta["roster_as_of"], history=meta["historical_run"],
            tags=EXTRA, rates=RATES, units="USD, shares, decimal rates",
            limitation="Observed historical pace only. No prediction of future persistence."))
    files["coverage.json"] = encoded(coverage)
    ua.refresh.persist(out / VERSION, VERSION.encode())
    return dict(id=ua.commit(out, files), coverage=coverage)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("assessment", "run", "facts", "snapshot", "packet", "out"):
        parser.add_argument("--" + key, type=Path, required=key != "packet")
    a = parser.parse_args()
    print(json.dumps(run(a.assessment, a.run, a.facts, a.snapshot, a.packet, a.out), indent=2))


if __name__ == "__main__":
    main()
