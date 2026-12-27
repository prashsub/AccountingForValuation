"""Assisted common-claim bridges from column facts in verified original statements."""

from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal

from . import deferred_units as units
from . import retirement_columns as retirement
from .annual_notes import SHARES, USD, X
from .claim_roll import AWARD, radius
from .financial_store import require
from .share_disclosures import BOUGHT, PROOF, evidence
from .statement_views import gaap, same_units

SLOTS = ("oldest", "previous", "annual", "prior", "current")
RSU = "ShareBasedCompensationArrangementByShareBasedPaymentAwardEquityInstrumentsOtherThanOptionsVestedInPeriod"
METHOD = "employee-plan"
COLUMNS = "quarter-columns"


def precise(rows):
    """Only the finest reported point compatible with every coarser duplicate."""
    require(rows and len({x["concept"] for x in rows}) == 1, "different concepts")
    step = radius(rows)
    best = {Decimal(str(x["value"])) for x in rows if radius([x]) == step}
    require(len(best) == 1, "competing observations")
    v = best.pop()
    require(
        v == v.to_integral_value()
        and all(abs(Decimal(str(x["value"])) - v) <= radius([x]) for x in rows),
        "conflicting precision",
    )
    return int(v)


def contiguous(spans, start, end):
    if not spans or spans[0][0] != start or spans[-1][1] != end:
        return False
    return all(a <= b for a, b in spans) and all(
        date.fromisoformat(b) + timedelta(days=1) == date.fromisoformat(c)
        for (_, b), (c, _) in zip(spans, spans[1:])
    )


class Period:
    def __init__(self, mapping, inventory):
        self.begin = mapping["start"]
        self.end = mapping["source"]["end"]
        self.facts = defaultdict(lambda: defaultdict(list))
        self.sources = {}
        for row in inventory["rows"]:
            c = inventory["contexts"].get(row["context"], {})
            tag = gaap(row["concept"])
            if not tag or row["reason"]:
                continue
            begin = c.get("start")
            finish = c.get("end") or c.get("instant")
            if (
                not finish
                or (not begin and finish != self.end)
                or (begin and not self.begin <= begin <= finish <= self.end)
            ):
                continue
            axis = member = None
            if c["scope"] != "undimensioned":
                if c["scope"] != "dimensional" or len(c["axes"]) != 1:
                    continue
                _, axis, member = c["axes"][0]
                axis, member = gaap(axis), gaap(member)
                if not axis or not member:
                    continue
            for unit in (USD, SHARES):
                if same_units(inventory["units"].get(row["unit"]), [[X + "unit", unit]]):
                    self.facts[tag, axis, member, unit][begin, finish].append(row)

    def pick(
        self, field, tag, member=None, *, shares=False, instant=False, parts=False, optional=False
    ):
        axis = (
            None
            if not member
            else (
                "AwardTypeAxis"
                if member == "RestrictedStockUnitsRSUMember"
                else "StatementEquityComponentsAxis"
            )
        )
        rows = self.facts[tag, axis, member, SHARES if shares else USD]
        span = (None if instant else self.begin, self.end)
        if not rows and optional:
            return None
        if parts:
            spans = sorted(k for k in rows if k[0])
            if optional:
                require(
                    spans and all(x[1] < y[0] for x, y in zip(spans, spans[1:])),
                    "overlapping withholding",
                )
            else:
                require(contiguous(spans, *span), "noncontiguous " + field)
        else:
            spans = [span]
            require(span in rows, "missing " + field)
        self.sources[field] = [
            dict(key=x["key"], ordinal=x["ordinal"]) for t in spans for x in rows[t]
        ]
        return sum(precise(rows[t]) for t in spans)


def normalize(mapping, inventory, mode, slot):
    data = Period(mapping, inventory)
    extra = {}
    if mode == retirement.MODE:
        v = retirement.ownership(data, mapping, slot)
    else:
        v = treasury(data, mapping, mode, slot, extra)
    return checked(data, mapping, v, extra)


def treasury(data, mapping, mode, slot, extra):
    take = data.pick
    raw = mapping["reported"]
    v = dict(raw)
    for field in mapping["conflicts"]:
        require(field in ("pretax", "tax"), "unresolved field")
        rows = mapping["alternatives"][field]
        v[field] = precise(rows)
        data.sources[field] = [dict(key=x["key"], ordinal=x["ordinal"]) for x in rows]
    require(
        not mapping["missing_groups"]
        and not any(
            v.get(k)
            for k in (
                "minority",
                "outside",
                "preferred",
                "preferred_outstanding",
                "preferred_dividends",
            )
        )
        and v.get("allocated", v["income"]) == v["income"],
        "review ownership",
    )
    v["treasury"] = take("treasury", "TreasuryStockCommonValue", instant=True)
    if mode == units.MODE:
        extra["share_precision"] = units.ownership(data, v, mapping)
    elif mode == METHOD:
        v["liabilities"] = sum(
            take(k, k, instant=True)
            for k in (
                "LiabilitiesCurrent",
                "OperatingLeaseLiabilityNoncurrent",
                "FinanceLeaseLiabilityNoncurrent",
                "LongTermDebtNoncurrent",
                "OtherLiabilitiesNoncurrent",
            )
        )
        v["pretax"] = take(
            "pretax",
            "IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments",
        )
        v["equity_method"] = take("equity_method", "IncomeLossFromEquityMethodInvestments")
        v["cash_capex"] = take("cash_capex", "PaymentsToAcquireProductiveAssets")
        require(
            v["pretax"] - v["tax"] + v["equity_method"] == v["income"], "separate investee income"
        )
        if slot == "annual":
            v["vested"] = take("vested", RSU, "RestrictedStockUnitsRSUMember", shares=True)
            v["vested_value"] = take(
                "vested_value", RSU + "TotalFairValue", "RestrictedStockUnitsRSUMember"
            )
    else:
        v["issued"] = take(
            "issued", "SharesOutstanding", "CommonStockMember", shares=True, instant=True
        )
        v["treasury_shares"] = take(
            "treasury_shares",
            "TreasuryStockCommonShares",
            "TreasuryStockCommonMember",
            shares=True,
            instant=True,
        )
        v["shares"] = v["issued"] - v["treasury_shares"]
        if slot == "oldest" and raw.get("shares") == v["issued"] != v["shares"]:
            # This period supplies income history only. Do not choose either disputed share base.
            del v["shares"]
        require(v["pretax"] - v["tax"] == v["income"], "net income")
    require(all(raw[k] == v[k] for k in raw if k in v), "competing face value")
    v["parent"] = v["assets"] - v["liabilities"]
    require(
        v["assets"] == v["balance_total"]
        and v["parent"]
        == v["book"]
        == v["common"]
        + v["capital"]
        + v["oci"]
        + v["retained"]
        - v["treasury"]
        + (v["deferred"] if mode == units.MODE else 0),
        "common book",
    )
    require(
        (slot == "oldest" or v["issued"] >= v["shares"] > 0) and v["diluted"] >= v["basic"] > 0,
        "shares",
    )
    return v


def checked(data, mapping, v, extra):
    raw = mapping["reported"]
    eps = {}
    for weight, price in (("basic", "eps"), ("diluted", "diluted_eps")):
        diff = Decimal(v["income"]) / v[weight] - Decimal(str(v[price]))
        bound = radius(mapping["alternatives"][price])
        require(abs(diff) <= bound, "check allocation")
        eps[weight] = dict(error=str(diff), bound=str(bound))
    return data, dict(
        source=mapping["source"],
        start=mapping["start"],
        span=mapping["span"],
        reported=raw,
        values=v,
        adjusted_sources=data.sources,
        conflicts=mapping["conflicts"],
        eps_checks=eps,
        **extra,
        eligibility={k: "reported" if k in raw else "normalized" for k in v},
    )


def changes_compatible(periods, mode):
    if mode != METHOD:
        return True
    return all(
        periods[k]["values"].get(field) in (None, 0)
        for k in ("annual", "current", "prior")
        for field in (
            "payable",
            "retired",
            "retirement_value",
            "retired_shares",
            "repurchased",
            "count",
        )
    )


def movements(data, b, v, mode, annual, *, proof=None):
    pick = data.pick
    delta = v["shares"] - b["shares"]
    if mode == METHOD:
        tag = "StockIssuedDuringPeriodValueEmployeeBenefitPlan"
        par = pick("par_change", tag, "CommonStockMember")
        credit = pick("plan_credit", tag, "AdditionalPaidInCapitalMember")
        earned = pick("earned", "NetIncomeLoss", "RetainedEarningsMember")
        other = pick(
            "other",
            "OtherComprehensiveIncomeLossNetOfTax",
            "AccumulatedOtherComprehensiveIncomeMember",
        )
        require(
            v["issued"] - b["issued"] == delta
            and v["treasury"] == b["treasury"]
            and v.get("declared") in (None, 0)
            and v.get("paid") in (None, 0)
            and v.get("purchases") in (None, 0),
            "verify distributions",
        )
        if annual:
            require(
                pick(
                    "delivered",
                    "StockIssuedDuringPeriodSharesEmployeeBenefitPlan",
                    "CommonStockMember",
                    shares=True,
                )
                == delta
                and (v.get("purchases") == 0 or (proof and "purchases" not in v)),
                "annual buybacks or issuance",
            )
        flows = dict(par=par, capital=credit, retained=earned, oci=other)
        detail = dict(
            plan_credit=par + credit,
            net_issued=delta,
            gross_shares="annual statement" if annual else "net only",
        )
    else:

        def part(key, tag, member, **kw):
            return pick(key, tag, member + "Member", parts=True, **kw)

        apic = "AdditionalPaidInCapital"
        ts = "TreasuryStockCommon"
        issued = part(
            "delivered", "StockIssuedDuringPeriodSharesNewIssues", "CommonStock", shares=True
        )
        bought = part("buybacks", "StockRepurchasedDuringPeriodShares", ts, shares=True)
        cost = part("cost", "StockRepurchasedDuringPeriodValue", ts)
        paidin = part("issuance", "StockIssuedDuringPeriodValueNewIssues", apic)
        credit = part("plan_credit", AWARD, apic)
        withheld = part(
            "withheld",
            "AdjustmentsRelatedToTaxWithholdingForShareBasedCompensation",
            apic,
            optional=True,
        )
        declared = part("declared", "DividendsCommonStockCash", "RetainedEarnings")
        earned = part("earned", "NetIncomeLoss", "RetainedEarnings")
        other = part(
            "other",
            "OtherComprehensiveIncomeLossNetOfTaxPortionAttributableToParent",
            "AccumulatedOtherComprehensiveIncome",
        )
        require(
            withheld == v.get("withheld_cash")
            and v.get("declared", declared) == declared
            and v["common"] == b["common"],
            "other movements",
        )
        require(
            issued == v["issued"] - b["issued"]
            and bought == v["treasury_shares"] - b["treasury_shares"]
            and issued - bought == delta,
            "gross share roll",
        )
        flows = dict(
            capital=paidin + credit if withheld is None else paidin + credit - withheld,
            treasury=cost,
            retained=earned - declared,
            oci=other,
        )
        detail = dict(
            issued=issued,
            repurchased=bought,
            repurchase_value=cost,
            declared=declared,
            withheld=withheld,
            cash_paid=v["paid"],
            cash_buybacks=v["purchases"],
        )
    require(earned == v["income"] and earned + other == v["comprehensive"], "comprehensive income")
    residuals = {
        k: v["common" if k == "par" else k] - b["common" if k == "par" else k] - amount
        for k, amount in flows.items()
    }
    residuals["total"] = (
        v["book"] - b["book"] - sum(-x if k == "treasury" else x for k, x in flows.items())
    )
    require(not any(residuals.values()), "unexplained movement")
    return dict(
        detail,
        flows=flows,
        residuals=residuals,
        opening=b["shares"],
        outstanding=v["shares"],
        net=delta,
    )


def notes(raw):
    """Recognize fixed-rate terms only in the reviewed closing paragraph."""
    import re
    from xml.etree import ElementTree as ET

    text = " ".join(" ".join(ET.fromstring(raw).itertext()).split())
    _, sep, tail = text.partition("closed the sale of $")
    if not sep or "convertible" in tail.lower():
        return []
    paragraph = ("$" + tail).split("pursuant to", 1)[0]
    terms = re.findall(
        r"\$([\d,]+) aggregate principal amount of its (\d+\.\d+)% notes due (\d{4})", paragraph
    )
    if len(terms) != paragraph.count("$"):
        return []
    return [[int(n.replace(",", "")), float(Decimal(r) / 100), int(y)] for n, r, y in terms]


def bridge(db, row, p, rule):
    """Admit a reviewed presentation only on the exact originals and subsequent events."""
    from .financial_store import scope
    from .ledger_intake import Intake
    from .ledger_transform import review

    i = p["identity"]
    at = p["at"]
    mode = METHOD if rule["treatment"] == PROOF else rule["treatment"]
    require(
        mode in (METHOD, COLUMNS, units.MODE, retirement.MODE)
        and review(rule, i, at)
        and (mode != retirement.MODE or rule["since"] == rule["through"] == at)
        and i["listing"]["claim"] == "common"
        and i["listing"]["instrument"] == "share"
        and scope(i["listing"], i["symbol"], at) == i
        and (not p["gaps"] or mode == units.MODE)
        and "selection" in row
        and not row["selection"]["missing"],
        "check scope",
    )
    maps = p["maps"]
    refs = [maps[k][0] for k in SLOTS]
    require(rule["evidence"] == refs, "different statement")
    from .filing_selection import select

    selection = select(row["lead"]["reports"], at)
    require(selection == row["selection"], "selection")
    manifest = Intake(db).collect(row["lead"], list(selection["required"]))
    events = {}
    links = []
    resolved = []
    for x in manifest["documents"]:
        if not x["requested"]:
            continue
        require(x["state"] == "verified", "missing selected document")
        doc = x["report"]
        if doc["form"] == "8-K" or (mode == units.MODE and doc["form"] == "8-K/A"):
            key = x["sources"][doc["primary"]]
            events[key] = dict(
                items=doc["items"], filed=doc["filed"], end=doc["end"], accession=doc["acc"]
            )
            if mode == units.MODE:
                events[key]["form"] = doc["form"]
                if doc["form"] == "8-K/A":
                    from .financial_store import issue

                    events[key]["original"] = units.amendment(
                        doc,
                        row["lead"]["reports"],
                        maps["current"][1]["source"]["end"],
                        rule["events"][key],
                    )
                    resolved.append(
                        issue(
                            "judgment",
                            "event amendment " + doc["acc"],
                            [*x["sources"].values(), *doc["original_candidates"]],
                        )
                    )
            if mode == METHOD and doc["items"] == "8.01,9.01":
                events[key]["notes"] = notes(db.raw(key, at))
            links.extend(x["sources"].values())
    require(
        set(events) == set(rule["events"]) and all(str(x).strip() for x in rule["events"].values()),
        "reopen events",
    )
    require(p["gaps"] == resolved, "unresolved statement or event")
    if mode in (units.MODE, retirement.MODE) or rule["treatment"] == PROOF:
        refs.append(maps["comparative"][0])
    proofs = {}
    if rule["treatment"] == PROOF:
        for k in ("annual", "current", "prior", "comparative"):
            mapping = maps[k][1]
            uid = p["observations"]["current" if k == "comparative" else k]
            ref, proof = evidence(db, uid, at, BOUGHT, mapping["start"], mapping["source"]["end"])
            require(proof and proof["shares"] == 0, "missing explicit no-repurchase disclosure")
            proofs[k] = dict(proof, mapping=ref)
            refs.append(ref)
    parents = list(p["observations"].values())
    if links:
        parents.append(db.put("observation", at, links, events, "subsequent-events-1"))
    decision = db.put("decision", at, parents, rule, "component-review-1")
    return db.derive(
        "financial",
        at,
        refs + parents + [decision],
        {PROOF: "component-share-proof-1", retirement.MODE: "component-retirement-2"}.get(
            rule["treatment"], "component-1"
        ),
        [i],
        lambda _: _reconcile(db, p, rule, events, proofs),
        bind_output=True,
    )


def _reconcile(db, p, rule, events, proofs):
    maps, i, at = p["maps"], p["identity"], p["at"]
    mode = METHOD if rule["treatment"] == PROOF else rule["treatment"]
    periods = {}
    readers = {}
    for slot in SLOTS:
        uid = p["observations"][slot]
        inv = db.get(uid, at)["data"]["value"]
        readers[slot], ps = normalize(maps[slot][1], inv, mode, slot)
        periods[slot] = dict(ps, mapping=maps[slot][0])
    if mode == units.MODE:
        comp = maps["comparative"][1]
        prior = periods["prior"]
        require(
            comp["source"] == prior["source"]
            and comp["start"] == prior["start"]
            and not comp["conflicts"]
            and all(prior["reported"].get(k) == amount for k, amount in comp["reported"].items()),
            "comparative changed",
        )
    if mode == retirement.MODE:
        comp = maps["comparative"][1]
        prior = periods["prior"]
        compared = retirement.resolved(comp)
        require(
            comp["source"] == prior["source"]
            and comp["start"] == prior["start"]
            and all(prior["values"].get(k) == x for k, x in compared.items()),
            "comparative changed",
        )
        inv = db.get(p["observations"]["current"], at)["data"]["value"]
        comparative = Period(comp, inv)
        for field, tag in (
            ("sales", "Revenues"),
            ("cash_capex", "PaymentsToAcquireProductiveAssets"),
        ):
            require(comparative.pick(field, tag) == prior["values"][field], "comparative changed")
        prior_inv = db.get(p["observations"]["prior"], at)["data"]["value"]
        split = retirement.split(
            prior_inv, readers["prior"].begin, readers["prior"].end, i["issuer"]
        )
    if proofs:
        require("purchases" not in periods["annual"]["values"], "use original cash review")
        comp = maps["comparative"][1]
        prior = periods["prior"]
        require(
            comp["source"] == prior["source"]
            and comp["start"] == prior["start"]
            and all(prior["values"].get(k) == amount for k, amount in comp["reported"].items())
            and all(
                k in ("pretax", "tax") and precise(comp["alternatives"][k]) == prior["values"][k]
                for k in comp["conflicts"]
            ),
            "comparative changed",
        )
        for k, proof in proofs.items():
            if k != "comparative":
                periods[k]["adjusted_sources"]["repurchased"] = proof["refs"]
                periods[k]["values"]["repurchased"] = proof["shares"]
                periods[k]["eligibility"]["repurchased"] = "explicit share disclosure"
    rolls = {}
    shares = {}

    def values(k):
        return periods[k]["values"]

    for opening, k in (("previous", "annual"), ("annual", "current"), ("previous", "prior")):
        b, v = values(opening), values(k)
        if mode == retirement.MODE:
            inv = db.get(p["observations"][k], at)["data"]["value"]
            rolls[k] = retirement.movement(
                readers[k],
                maps[k][1],
                inv,
                b,
                v,
                maps[opening][1],
                split if opening == "previous" else None,
                rule["award_credits"].get(k),
            )
        elif mode == units.MODE:
            inv = db.get(p["observations"][k], at)["data"]["value"]
            rolls[k] = units.movement(
                readers[k], b, v, k == "annual", inv, maps[k][1]["alternatives"]
            )
        else:
            rolls[k] = movements(readers[k], b, v, mode, k == "annual", proof=proofs.get(k))
        shares[k] = dict(
            counts=dict(state="confirmed", outstanding=v["shares"], eps=periods[k]["eps_checks"]),
            receipt=maps[k][0],
        )
    fields = [
        "income",
        "comprehensive",
        "sales",
        "operating",
        "cash_flow",
        "cash_capex",
        "tax",
        "pretax",
    ]
    if mode == METHOD:
        fields.append("equity_method")
    elif mode == units.MODE:
        fields.append("purchases")
    else:
        fields += ["paid", "purchases"]
        if mode == retirement.MODE:
            fields.append("declared")
    a, c, y = map(values, ("annual", "current", "prior"))
    trailing = {k: a[k] + c[k] - y[k] for k in fields}
    require(
        c["shares"] - y["shares"]
        == rolls["annual"]["net"] + rolls["current"]["net"] - rolls["prior"]["net"],
        "trailing shares",
    )
    limited = []
    if mode == retirement.MODE:
        require(
            rolls["annual"]["opening_columns"] == rolls["prior"]["opening_columns"],
            "different openings",
        )
        limited.append(
            "As-filed EPS and weights. Opening recasts apply only to the share roll. Productive asset purchases may include intangibles. Equity debits differ from cash settlement. No subsequent rights or forecast assumed."
        )
    if "shares" not in values("oldest"):
        limited.append(
            "Conflicting oldest issued versus outstanding count. Excluded from all share calculations."
        )
    require(changes_compatible(periods, mode), "distribution or ownership change")
    if proofs:
        limited.append(
            "Statement-date share roll only. No repurchases disclosed in shares. Cash cost is unreported. Subsequent financing and dilution require separate review. No forecast."
        )
    accounts = dict(
        presentation=rule["treatment"],
        **(dict(share_disclosures=proofs) if proofs else {}),
        periods=periods,
        common_rolls=rolls,
        trailing=trailing,
        balance_date=periods["current"]["source"]["end"],
        events=events,
        limitations=limited,
        issues=[],
        missing=[],
        conflicts={},
        applied=[rule["id"]],
        rejected=[],
    )
    return dict(
        schema="statements-1",
        identity=i,
        accounts=accounts,
        shares=shares,
        status="reconciled",
        issues=[],
        decisions=[rule],
        mapping_ids={
            k: maps[k][0]
            for k in (maps if mode in (units.MODE, retirement.MODE) or proofs else SLOTS)
        },
        observations=p["observations"],
        units="USD, shares, USD/share in base units",
        conditional="Common claim through the statement date. Subsequent events require separate assessment.",
    )
