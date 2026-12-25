"""Read the narrow Q1 presentation from verified primary documents, offline only."""

import hashlib
import re
from calendar import month_name
from collections import defaultdict
from datetime import date
from decimal import Decimal as D
from types import SimpleNamespace

from .annual_adapter import CAPITAL, COMP, RETAINED
from .annual_checks import PAID, record
from .annual_notes import BASIC, DEPS, DILUTED, EPS, NET, basic_role, measure, primary_xml, text
from .bundles import check
from .common_book import OCI
from .coverage import pinned
from .edgar import filings, trailing
from .history import digest
from .inline_inventory import IX, X, contexts, expanded, member, units
from .observations import instant

AWARDS = "IncrementalCommonSharesAttributableToShareBasedPaymentArrangements"
STOCK = "CommonStockSharesOutstanding"
BOOK = "StockholdersEquity"
BUY = "StockRepurchasedAndRetiredDuringPeriodValue"


def number(value, following):
    check(
        re.fullmatch(r"\(?[0-9]{1,3}(?:,[0-9]{3})*", value)
        and following in ("", ")")
        and value.startswith("(") == (following == ")"),
        "signed millions",
    )
    return int(value.replace("(", "-").replace(",", "")) * 1000000


def bridge(annual, current, prior):
    for gross, delta, adjusted in (annual, current, prior):
        check(gross + delta == adjusted, "issuer reconciliation")
    result = tuple(a + b - c for a, b, c in zip(annual, current, prior, strict=True))
    check(result[0] + result[1] == result[2], "trailing reconciliation")
    return result


def day_label(end):
    dt = date.fromisoformat(end)
    return f"{month_name[dt.month].lower()} {dt.day}, {dt.year}"


def cells(tr):
    # Physical columns include currency and right-parenthesis gutters.
    slots = {}
    pos = 0
    for cell in tr:
        check(cell.get("rowspan", "1") == "1", "row span")
        span = int(cell.get("colspan", "1"))
        check(span > 0, "span")
        pos += span
        slots[pos - 1] = cell
    return slots


def rows(table):
    return [tr for tr in table.xpath('.//*[local-name()="tr"]') if text(tr)]


def unique(tree, label):
    (match,) = [
        t
        for t in tree.xpath('//*[local-name()="table"]')
        if label in text(t) and not t.xpath('.//*[local-name()="table"]')
    ]
    return match


def columns(table, end, *, annual=False, stock=None):
    trs = rows(table)
    headers = trs[:1] if annual else trs[:2]
    check("in millions" in text(headers[0]), "scale")
    if stock:
        labels = [day_label(end), day_label(stock)]
        predicate = r"[a-z]+ \d+, \d{4}"
    else:
        if not annual:
            check(
                "three months ended " + day_label(end)[:-5] in " ".join(map(text, headers)),
                "quarter header",
            )
        labels = [str(int(end[:4]) - n) for n in range(3 if annual else 2)]
        predicate = r"\d{4}"
    periods = [
        (k, text(c)) for k, c in cells(headers[-1]).items() if re.fullmatch(predicate, text(c))
    ]
    check(periods == [(3 + 4 * i, y) for i, y in enumerate(labels)], "original period columns")
    return trs[len(headers) :]


def reconciliation(tree, end, annual=False):
    candidates = [
        t
        for t in tree.xpath('//*[local-name()="table"]')
        if "adjusted net income (non-gaap)" in text(t)
        and "investments" in text(t)
        and not t.xpath('.//*[local-name()="table"]')
    ]
    if not candidates and annual:
        return None
    (table,) = candidates
    trs = columns(table, end, annual=annual)
    (i,) = [j for j, tr in enumerate(trs) if text(tr[0]) == "adjusted net income (non-gaap)"]
    check(
        sum(text(tr[0]) == "net income" for tr in trs) == 1
        and sum("investments" in text(tr[0]) and "net of tax" in text(tr[0]) for tr in trs) == 1,
        "duplicate adjustment rows",
    )
    check(i >= 2 and text(trs[i - 2][0]) == "net income", "net role")
    label = text(trs[i - 1][0])
    check("investments" in label and "net of tax" in label, "after-tax adjustment")

    def read(tr, j):
        grid = cells(tr)
        check(
            text(grid[j - 1]) in ("", "$") and grid[j].get("colspan", "1") == "1", "value location"
        )
        return number(text(grid[j]), text(grid[j + 1]))

    values = []
    for j in [3] if annual else [3, 7]:
        gross, delta, adjusted = [read(tr, j) for tr in trs[i - 2 : i + 1]]
        check(gross + delta == adjusted, "signed adjustment")
        values.append([gross, delta, adjusted])
    return record(
        end=end,
        values=values,
        subject=label.split(", net of tax")[0].split("investments")[-1].strip(),
        role=digest([text(table), i]),
        columns=[3] if annual else [3, 7],
    )


def primary(path, issuer, exports, accession, cutoff):
    _, sub, hashes = exports[issuer]
    meta = filings(sub, issuer)[accession]
    check(
        meta["form"] == "10-Q" and meta["accepted"] and meta["available"] <= cutoff, "availability"
    )
    recent = sub["filings"]["recent"]
    filename = recent["primaryDocument"][recent["accessionNumber"].index(accession)]
    (item,) = [v for v in pinned(path) if v["accession"] == accession]
    check(item["submissions"] == hashes[1] and re.fullmatch(r"[\w.-]+\.htm", filename), "accession")
    receipt = item["receipt"]
    url = f"https://www.sec.gov/Archives/edgar/data/{int(issuer)}/{accession.replace('-', '')}/{filename}"
    check(
        receipt["url"] == url and instant(receipt["observed"]) >= instant(meta["accepted"]),
        "source",
    )
    raw = member(path.parent, receipt)
    tree = primary_xml(raw)
    for role, want in (
        ("EntityCentralIndexKey", issuer),
        ("DocumentType", "10-q"),
        ("DocumentFiscalPeriodFocus", "q1"),
        ("AmendmentFlag", "false"),
        ("DocumentPeriodEndDate", day_label(meta["end"])),
    ):
        values = [text(n) for n in tree.iter(IX + "nonNumeric") if n.get("name") == "dei:" + role]
        check(values == [want], "cover")
    return raw, tree, item, filename


def inventory(raw, tree, item, filename):
    from importlib.metadata import version

    from edgar.documents.inline_xbrl_set import parse_inline_xbrl_set

    check(version("edgartools") == "6.7.0", "reader")
    reader = parse_inline_xbrl_set({filename: raw.decode("utf8")})[filename]
    extracted = defaultdict(set)
    for f in reader.xbrl_facts:
        if f.unit_ref:
            extracted[(f.concept, f.context_ref, f.unit_ref)].add(
                None if f.is_nil else str(f.value)
            )
    data = dict(
        contexts=contexts(tree),
        units={k: list(map(list, v)) for k, v in units(tree).items()},
        rows=[],
    )
    for i, n in enumerate(tree.iter(IX + "nonFraction")):
        name, c, u = n.get("name"), n.get("contextRef"), n.get("unitRef")
        value = None
        amounts = extracted.get((name, c, u), set())
        if len(amounts) == 1 and None not in amounts:
            value = next(iter(amounts))
        data["rows"].append(
            dict(
                ordinal=i,
                accession=item["accession"],
                sha256=item["receipt"]["sha256"],
                locator=n.get("id"),
                context=c,
                unit=u,
                concept=expanded(n, name),
                scale=n.get("scale", "0"),
                decimals=n.get("decimals"),
                value=value,
                reason=None if value is not None else "unverified",
                nil=value is None,
            )
        )
    return data


class Quarter:
    """Use the original layout and verify each selected tagged cell independently."""

    def __init__(self, source, issuer, *, staged=None):
        self.raw, self.tree, self.item, name = source
        if staged is None:
            self.data = inventory(*source)
        else:
            check(
                staged["reader"] == "edgartools-6.7.0" and staged["receipt"] == self.item,
                "quarter receipt",
            )
            self.data = staged["inventory"]
            check(
                all(
                    r["accession"] == self.item["accession"]
                    and r["sha256"] == self.item["receipt"]["sha256"]
                    for r in self.data["rows"]
                ),
                "quarter binding",
            )
            for ctx in self.data["contexts"].values():
                ctx["axes"] = [tuple(x) for x in ctx["axes"]]
        self.issuer = issuer
        self.index = defaultdict(list)
        for row in self.data["rows"]:
            self.index[row["locator"]].append(row)
        self.used = {}

    def read(self, tr, j, tag, period, axis="", debit=False):
        grid = cells(tr)
        (n,) = list(grid[j].iter(IX + "nonFraction"))
        rid = n.get("id")
        check(rid and rid not in self.used, "ambiguous or reused cell")
        (row,) = self.index[rid]
        ctx = self.data["contexts"][row["context"]]
        ns = row["concept"].split("}")[0] + "}"
        check(
            re.fullmatch(r"\{https?://fasb.org/us-gaap/\d{4}\}", ns) and row["concept"] == ns + tag,
            "tag",
        )
        axes = [(X + "segment", ns + "StatementEquityComponentsAxis", ns + axis)] if axis else []
        check(
            ctx["entity"] == self.issuer
            and ctx["scheme"] == "http://www.sec.gov/CIK"
            and ctx["axes"] == axes
            and ctx["scope"] == ("dimensional" if axis else "undimensioned")
            and (ctx["start"], ctx["end"], ctx["instant"]) == period,
            "scope",
        )
        unit = measure(BASIC if tag == AWARDS else tag)
        check(self.data["units"][row["unit"]] == unit and row["value"] is not None, "measure")
        check(
            n.get("format") in (None, "ixt:num-dot-decimal") and n.get("sign") in (None, "-"),
            "format",
        )
        if tag in (EPS, DEPS):
            check(
                row["decimals"] == "2"
                and row["scale"] == "0"
                and re.fullmatch(r"\d+\.\d\d", text(grid[j])),
                "EPS precision",
            )
            value = D(text(grid[j]))
        else:
            check(row["decimals"] == "-6" and row["scale"] == "6", "reported millions")
            value = number(text(grid[j]).replace(" ", ""), text(grid[j + 1])) * (-1 if debit else 1)
        check(D(row["value"]) == value, "presentation sign or amount")
        self.used[rid] = dict(row, column=j, axis=axis, period=list(period))
        return value

    def earnings(self, flow, j, current_end):
        role = basic_role(
            self.raw,
            SimpleNamespace(data=self.data, cik=self.issuer, start=flow["start"], end=flow["end"]),
        )
        check(role and "allocation" not in role["roles"], "allocation")
        table = unique(self.tree, "dilutive effect of stock-based awards")
        trs = columns(table, current_end)
        period = (flow["start"], flow["end"], None)
        values = {}
        for key, tag in (
            ("numerator", NET),
            ("basic", BASIC),
            ("diluted", DILUTED),
            ("basic_eps", EPS),
            ("diluted_eps", DEPS),
            ("awards", AWARDS),
        ):
            (tr,) = [
                r
                for r in trs
                if any(x.get("name", "").endswith(":" + tag) for x in r.iter(IX + "nonFraction"))
            ]
            value = self.read(tr, j, tag, period)
            if key != "awards":
                rid = role["roles"][key]["row"]["locator"]
                check(rid in self.used and self.used[rid]["column"] == j, "EPS position")
            values[key] = value
        gross = values["numerator"]
        check(
            gross == flow["val"] and values["basic"] + values["awards"] == values["diluted"],
            "earnings or dilution",
        )
        for name in ("basic", "diluted"):
            check(
                values[name] > 0
                and (D(gross) / values[name]).quantize(D(".01")) == values[name + "_eps"],
                "per share tie",
            )
        return dict(role=role["id"], **{k: str(v) for k, v in values.items()})

    def equity(self, annual, flow, parent, ending):
        from .earnings import COMPONENTS

        close = flow["end"]
        opening = (None, None, annual)
        end = (None, None, close)
        period = (flow["start"], close, None)
        eq = columns(unique(self.tree, "cash dividends declared per common share"), close)
        face = columns(unique(self.tree, "total liabilities and stockholders"), close, stock=annual)

        def locate(trs, tag):
            (tr,) = [
                r
                for r in trs
                if any(n.get("name", "").endswith(":" + tag) for n in r.iter(IX + "nonFraction"))
            ]
            return tr

        def face_amount(tag):
            return self.read(locate(face, tag), 3, tag, end)

        groups = [
            (
                CAPITAL,
                [
                    ("StockIssuedDuringPeriodValueNewIssues", False),
                    (BUY, True),
                    (COMP, False),
                    ("StockholdersEquityOther", True),
                ],
            ),
            (RETAINED, [(NET, False), ("DividendsCommonStockCash", True), (BUY, True)]),
            (OCI, [("OtherComprehensiveIncomeLossNetOfTaxPortionAttributableToParent", False)]),
        ]
        blocks = [i for i, r in enumerate(eq) if text(r[0]) == "balance, beginning of period"]
        movements = {}
        for component, start, (axis, terms) in zip(COMPONENTS, blocks, groups, strict=True):
            beginning = self.read(eq[start], 3, BOOK, opening, axis)
            check(beginning == D(parent["closing"][component]["value"]), "annual balance")
            amounts = {}
            for offset, (tag, debit) in enumerate(terms, 1):
                v = self.read(eq[start + offset], 3, tag, period, axis, debit)
                amounts[tag] = -v if debit else v
            final = self.read(eq[start + len(terms) + 1], 3, BOOK, end, axis)
            check(beginning + sum(amounts.values()) == final == face_amount(component), "component")
            movements[axis] = dict(opening=beginning, changes=amounts, closing=final)
        check(movements[RETAINED]["changes"][NET] == flow["val"], "net income")
        total = self.read(eq[blocks[-1] + 3], 3, BOOK, end)
        check(
            total == face_amount(BOOK) == sum(v["closing"] for v in movements.values()),
            "parent total",
        )
        cash = columns(unique(self.tree, "common stock cash dividends paid"), close)
        paid = self.read(locate(cash, PAID), 3, PAID, period, debit=True)
        declared = -movements[RETAINED]["changes"]["DividendsCommonStockCash"]
        check(paid > 0 and declared > 0, "distribution")
        counts = [
            r
            for r in self.data["rows"]
            if r["concept"].endswith("}" + STOCK)
            and self.data["contexts"][r["context"]]["instant"] == close
            and self.data["contexts"][r["context"]]["scope"] == "undimensioned"
        ]
        check(
            counts
            and all(
                r["value"]
                and D(r["value"]) == ending
                and self.data["units"][r["unit"]] == measure(BASIC)
                and self.data["contexts"][r["context"]]["entity"] == self.issuer
                for r in counts
            ),
            "stock evidence",
        )
        return dict(
            end=close,
            components=movements,
            reported=total,
            declared=declared,
            paid=paid,
            closing_shares=ending,
            counts=counts,
        )


def read_quarter(path, issuer, exports, cutoff, q):
    data = primary(path, issuer, exports, q["quarter"]["acc"], cutoff)
    qtr = Quarter(data, issuer)
    end = q["quarter"]["end"]
    current = qtr.earnings(q["current"], 3, end)
    prior = qtr.earnings(q["prior"], 7, end)
    check(int(current["basic"]) == q["weighted"]["val"], "weighted mismatch")
    return qtr, record(source=qtr.item, current=current, prior=prior, roles=dict(qtr.used))


ERRORS = (
    ValueError,
    KeyError,
    IndexError,
    TypeError,
    ArithmeticError,
    OSError,
    AttributeError,
    StopIteration,
)


def normalize(doc, hist, annual_raw, parent, info, path, exports):
    """Retain narrower evidence even when a later reconciliation fails."""
    from .quality import challenge

    issuer = doc["issuer"]
    q = info["interim"]
    check(q and hist["allocation"] is None, "annual role")
    cutoff = doc["valid_from"]
    end = q["quarter"]["end"]
    qtr, roles = read_quarter(path, issuer, exports, cutoff, q)

    def common(flow, amount):
        return dict(
            cik=issuer,
            field="income",
            scope=doc["security_id"],
            unit="USD",
            start=flow["start"],
            end=flow["end"],
            val=int(amount),
        )

    total = trailing(
        common(doc, hist["common"]),
        common(q["current"], roles["current"]["numerator"]),
        common(q["prior"], roles["prior"]["numerator"]),
    )
    check(total == q["net"], "gross or class conflict")
    out = dict(
        version="common-quarter-1",
        source=q["id"],
        annual=hist["role"],
        roles=roles,
        common=total,
        period=end,
        basis="Reported quarterly common flows. No December projection or assumed persistence.",
        equity=None,
        adjustment=None,
        issuer=None,
    )
    try:
        eq = qtr.equity(doc["end"], q["current"], parent, q["ending"]["val"])
        out["equity"] = record(**eq, locators=qtr.used)
    except ERRORS:
        out["equity_gap"] = "Verify balance sheet, component changes, dividends and share counts."
    try:
        cols = reconciliation(qtr.tree, end)
        current, prior = cols["values"]
        check(
            current[0] == q["current"]["val"] and prior[0] == q["prior"]["val"], "quarter subtotals"
        )
        out["issuer"] = cols
        year = reconciliation(primary_xml(annual_raw), doc["end"], annual=True)
        if not year:
            out["gap"] = (
                "No original annual after-tax reconciliation. Do not import a later comparative."
            )
            return record(**out)
        published = info["issuer"]
        (annual,) = year["values"]
        check(
            annual == [published[k] for k in ("reported", "adjustment", "issuer_adjusted")],
            "annual adjustment",
        )
        prior_end = q["prior"]["end"]
        (earlier,) = [
            m
            for m in filings(exports[issuer][1], issuer).values()
            if m["form"] in ("10-Q", "10-Q/A")
            and m["available"] <= cutoff
            and m["end"] == prior_end
        ]
        old = primary(path, issuer, exports, earlier["acc"], cutoff)
        original = reconciliation(old[1], prior_end)
        check(
            original["values"][0] == prior
            and year["subject"]
            and original["subject"] == cols["subject"] == year["subject"],
            "revised item",
        )
        gross, delta, sensitivity = bridge(annual, current, prior)
        check(gross == total, "claim")
        trace = record(
            annual=year,
            quarters=cols["id"],
            prior=original,
            prior_source=old[2],
            period=end,
            annual_primary=hashlib.sha256(annual_raw).hexdigest(),
            roles=roles["id"],
        )
        stress = dict(source=trace["id"], reported=gross, adjustment=delta, period=end)
        analyst = challenge(doc, stress, D(q["ending"]["val"]))
        out["adjustment"] = record(
            trace=trace,
            changes=[annual[1], current[1], -prior[1]],
            delta=delta,
            sensitivity=sensitivity,
            undo=sensitivity - delta,
            analyst=analyst,
        )
    except ERRORS:
        out["gap"] = (
            "Require matching signed investment adjustments, issuer subtotals and original comparative."
        )
    return record(**out)


def lines(info):
    yield f"{info['period']} · trailing common earnings USD {info['common']:,}. {info['basis']}"
    eq = info["equity"]
    if eq:
        yield f"Parent book USD {eq['reported']:,}. Declared USD {eq['declared']:,} vs cash paid USD {eq['paid']:,}. Settlement and common ownership remain separate."
    if info["issuer"]:
        yield (
            "Quarterly issuer-adjusted net income, current and prior · USD "
            + " and ".join(f"{v[2]:,}" for v in info["issuer"]["values"])
            + "."
        )
    for key in ("gap", "equity_gap"):
        if key in info:
            yield info[key]
    adj = info["adjustment"]
    if adj:
        yield (
            "After-tax changes, annual plus current less prior · "
            + " ".join(f"{v:+,}" for v in adj["changes"])
            + f" = USD {adj['delta']:,}."
        )
        yield f"Analyst sensitivity USD {adj['sensitivity']:,}. Reversal restores USD {adj['undo']:,}."
        yield "Holding other earnings fixed, repetition requires the net investment gain to recur. Exclusion tests its absence. Keep the related capital and obligations in view, with no extra asset addition or second tax adjustment."
