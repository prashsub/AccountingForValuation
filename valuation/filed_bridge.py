"""Trace optional equity and segment reconciliations to the selected primary inventory."""

from datetime import timedelta
from decimal import Decimal
from pathlib import Path

from .annual_notes import SHARES, USD, X
from .annual_screen import read
from .assessment import load
from .bundles import check
from .coverage import index, pinned
from .decisions import day
from .earnings import address
from .transfer_annual import source_date


def partition(intervals, start, end):
    cursor = day(start)
    for a, b in sorted(intervals):
        check(day(a) == cursor <= day(b), "overlap or missing interval")
        cursor = day(b) + timedelta(days=1)
    check(cursor == day(end) + timedelta(days=1), "incomplete period")


def inventories(cfg, r):
    d = r["knowledge"]["company"]
    stamp = source_date(read(cfg["annual"]), d)
    entry = index(pinned(Path(cfg["manifest"])))[r["symbol"], stamp]
    (doc,) = entry["chain"]
    link = read(Path(cfg["inventory"]) / address(entry))
    (key,) = link["inventories"]
    from .watch_snapshot import file_id

    path = Path(cfg["inventory"]) / (key + ".json")
    check(file_id(path) == key, "changed inventory")
    annual = read(path)
    check(doc["acc"] == d["scope"]["annual"] == annual["accession"], "annual changed")
    result = {"annual": (annual, doc["files"][doc["primary"]])}
    uid = r["recovery"]["quarter_inventory"]
    if uid:
        obj = load(Path(cfg["capture"]), "quarters", uid)
        check(obj["receipt"]["accession"] == d["selection"]["interim"]["acc"], "quarter changed")
        result["current"] = result["prior"] = obj["inventory"], obj["receipt"]["receipt"]
    return result


def local(tag):
    return tag.split("}")[-1]


class Filed:
    """One issuer, accession and interval. Preserve the full dimension key in each trace."""

    def __init__(self, r, slot, sources):
        self.period = r["recovery"]["periods"][slot]
        self.end = self.period["source"]["end"]
        self.start = self.period["start"]
        self.trace = {}
        self.opening = (day(self.start) - timedelta(days=1)).isoformat()
        inv, receipt = sources[slot]
        self.receipt = receipt
        doc = r["recovery"]["periods"]["current" if slot == "prior" else slot]["source"]
        self.cells = []
        for row in inv["rows"]:
            if row["reason"] or row["nil"]:
                continue
            ctx = inv["contexts"][row["context"]]
            start = ctx["start"]
            end = ctx["end"] or ctx["instant"]
            if (
                not (start is None and end == self.opening)
                and not self.start <= (start or end) <= end <= self.end
            ):
                continue
            check(
                row["sha256"] == receipt["sha256"]
                and row["accession"] == doc["acc"]
                and int(ctx["entity"]) == int(r["issuer"]),
                "changed fact",
            )
            unit = inv["units"][row["unit"]]
            self.cells.append((row, ctx, unit, start, end))

    def amount(
        self,
        role,
        tags,
        member=None,
        *,
        unit=USD,
        instant=False,
        sparse=False,
        axis="StatementEquityComponentsAxis",
        extension=False,
    ):
        names = tags.split()
        found = {}
        for x, c, u, a, b in self.cells:
            if (
                local(x["concept"]) not in names
                or (a is None) != bool(instant)
                or (instant and b != (self.opening if instant == "opening" else self.end))
            ):
                continue
            if u != [[X + "unit", unit]]:
                continue
            if not extension and not x["concept"].startswith(
                ("{http://fasb.org/us-gaap/", "{https://fasb.org/us-gaap/")
            ):
                continue
            axes = [(local(z[1]), local(z[2])) for z in c["axes"]]
            if axes != (member if isinstance(member, list) else [(axis, member)] if member else []):
                continue
            key = (a, b, tuple(axes))
            value = Decimal(x["value"])
            check(value == int(value), "nonintegral statement role")
            if key in found:
                check(
                    found[key]["value"] == int(value) and found[key]["concept"] == x["concept"],
                    "competing " + role,
                )
                continue
            found[key] = dict(
                value=int(value),
                context=c,
                unit=u,
                **{k: x[k] for k in ("concept", "accession", "locator", "sha256", "decimals")},
            )
        check(found, "missing " + role)
        full = {k: v for k, v in found.items() if k[:2] == (self.start, self.end)}
        if full:
            found = full
        if not (instant or sparse):
            partition([(a, b) for a, b, _ in found], self.start, self.end)
        self.trace[role] = list(found.values())
        return sum(x["value"] for x in found.values())


def rights(terms, balance):
    check(
        terms.get("class") == "common"
        and terms.get("liquidation") == "pro-rata"
        and terms.get("award") == "rights-on-delivery"
        and terms.get("dividend") == "equivalents",
        "instrument review required",
    )
    check(
        balance["preferred"] == 0
        and balance["book"]
        == balance["parent"]
        == balance["common"]
        + balance["capital"]
        + balance["retained"]
        + balance["oci"]
        - balance["treasury"],
        "common book components",
    )
    return balance["book"]


def participating(f, opening, terms):
    v = f.period["values"]
    book = rights(terms, v)
    take = f.amount
    part = take("allocation", "UndistributedEarningsLossAllocatedToParticipatingSecuritiesBasic")
    check(v["income"] - part == v["allocated"] and part > 0, "filed allocation")
    treasury, capital, retained = (
        "TreasuryStockCommonMember",
        "AdditionalPaidInCapitalMember",
        "RetainedEarningsMember",
    )
    issues = "StockIssuedDuringPeriodValueShareBasedCompensation StockIssuedDuringPeriodValueStockOptionsExercised"
    proceeds = take("proceeds", "ProceedsFromIssuanceOrSaleOfEquity")
    apic = take("issuance_capital", issues, capital)
    release = take("issuance_treasury", issues, treasury)
    comp = take(
        "service",
        "AdjustmentsToAdditionalPaidInCapitalSharebasedCompensationRequisiteServicePeriodRecognitionValue",
        capital,
    )
    debit = take("debit", "TreasuryStockValueAcquiredCostMethod", treasury)
    dividend = take("distribution", "DividendsCommonStockCash", retained)
    equivalents = take("equivalents", "DividendsShareBasedCompensationCash", retained)
    other = take("other_capital", "StockholdersEquityOther", capital, sparse=True)
    if any(
        local(x["concept"]) == "StockholdersEquityOther"
        and any(local(a[2]) == retained for a in c["axes"])
        for x, c, *_ in f.cells
    ):
        other += take("other_retained", "StockholdersEquityOther", retained, sparse=True)
    check(
        apic + release == proceeds
        and dividend == v["paid"]
        and opening["treasury"] + debit - release == v["treasury"],
        "treasury, dividend or awards",
    )
    dimensional = any(
        local(x["concept"]) == "TreasuryStockSharesAcquired"
        and any(local(z[2]) == treasury for z in c["axes"])
        for x, c, *_ in f.cells
    )
    shares = dict(net_delivery=opening["treasury_shares"] - v["treasury_shares"])
    if any(local(x["concept"]) == "TreasuryStockSharesAcquired" for x, *_ in f.cells):
        member = treasury if dimensional else None
        buys = take("purchased_shares", "TreasuryStockSharesAcquired", member, unit=SHARES)
        issued = take(
            "delivered_shares",
            "StockIssuedDuringPeriodSharesShareBasedCompensation",
            member,
            unit=SHARES,
        )
        delivered = -issued if dimensional else issued
        check(delivered > 0 and delivered - buys == shares["net_delivery"], "treasury quantity")
        shares.update(bought=buys, treasury_delivery=delivered)
    else:
        shares["gap"] = (
            "Only net share movement supported by this comparative. Verify gross count from original period."
        )
    check(opening["issued"] == v["issued"], "changed issuance")
    direct = proceeds + comp - debit - dividend - equivalents - other
    check(opening["book"] + v["comprehensive"] + direct == book, "direct roll")
    return dict(
        common_income=v["allocated"],
        common_book_basis=book,
        allocation=part,
        equivalents=equivalents,
        shares=v["issued_less_treasury"],
        **shares,
        debit=debit,
        cash=v["purchases"],
        cash_less_debit=v["purchases"] - debit,
        distribution=dividend,
        service_credit=comp,
        proceeds=proceeds,
        release=release,
        capital=apic,
        other_debit=other,
        direct=direct,
        receipt=f.receipt,
        facts=f.trace,
    )


def awards(cfg, r, decision):
    inputs = inventories(cfg, r)
    periods = r["recovery"]["periods"]
    result = {}
    for slot, prior in [("annual", "previous"), ("current", "annual"), ("prior", "previous")]:
        result[slot] = participating(
            Filed(r, slot, inputs), periods[prior]["values"], decision["parameters"]
        )
    annual = Filed(r, "annual", inputs)
    plan = ("PlanNameAxis", "LongTermIncentiveAndDirectorCompensationPlansMember")
    exercised = annual.amount(
        "option_exercises",
        "StockIssuedDuringPeriodSharesStockOptionsExercised",
        [("AwardTypeAxis", "EmployeeStockOptionMember"), plan],
        unit=SHARES,
    )
    vested = annual.amount(
        "rsu_vesting",
        "ShareBasedCompensationArrangementByShareBasedPaymentAwardEquityInstrumentsOtherThanOptionsVestedInPeriod",
        [("AwardTypeAxis", "RestrictedStockUnitsRSUMember"), plan],
        unit=SHARES,
    )
    tax = annual.amount("withholding", "PaymentsRelatedToTaxWithholdingForShareBasedCompensation")
    issue = result["annual"]
    issue["facts"].update(annual.trace)
    issue["gross_awards"] = dict(
        options=exercised,
        units=vested,
        withholding_cash=tax,
        gross_less_delivered=exercised + vested - issue["treasury_delivery"],
        interpretation="Reported millions. Vesting and exercises need not equal net treasury releases. Do not infer withheld quantities or deduct withheld cash again.",
    )
    t = {
        k: result["annual"][k] + result["current"][k] - result["prior"][k]
        for k in (
            "common_income",
            "allocation",
            "equivalents",
            "distribution",
            "cash",
            "debit",
            "cash_less_debit",
            "service_credit",
            "proceeds",
            "direct",
            "net_delivery",
        )
    }
    flows = r["recovery"]["trailing"]
    check(
        t["common_income"] + t["allocation"] == flows["income"]
        and result["prior"]["common_book_basis"] + flows["comprehensive"] + t["direct"]
        == result["current"]["common_book_basis"],
        "trailing common bridge",
    )
    return dict(
        periods=result,
        trailing=t,
        decision=decision["id"],
        basis="Pro rata residual after senior claims on delivered shares only. Reviewed unit agreements exclude undelivered shares. Rights review does not value outstanding awards.",
        limitation="Repurchase cash less equity debit remains a financing reconciliation item. Counts are at filing precision. Resolve award withholding, settlement economics and the cost of future delivery before estimating earnings power.",
    )
