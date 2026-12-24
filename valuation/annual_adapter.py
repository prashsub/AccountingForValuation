"""Offline, accession-bound annual evidence for review and the annual watch.

A successful arithmetic control does not establish a common claim. Keep the
candidate ledger with its source IDs even when the watch must abstain.
"""

import argparse
import hashlib
import json
import re
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

from .annual_feed import MAP
from .annual_notes import PART, basic_role
from .bundles import check
from .context_evidence import ATTRIBUTION, verify
from .coverage import index, pinned
from .edgar import duration
from .history import digest, encode
from .inline_inventory import member as read_member
from .observations import amount, exact_amounts, instant
from .report import h, table

VERSION = "annual-inventory-1"
USD = "{http://www.xbrl.org/2003/iso4217}USD"
SHARES = "{http://www.xbrl.org/2003/instance}shares"
X = "{http://www.xbrl.org/2003/instance}"
CAPITAL = "CommonStockIncludingAdditionalPaidInCapitalMember"
PAID = "AdditionalPaidInCapitalMember"
TREASURY = "TreasuryStockCommonMember"
RETAINED = "RetainedEarningsMember"
COMP = "AdjustmentsToAdditionalPaidInCapitalSharebasedCompensationRequisiteServicePeriodRecognitionValue"
MONEY = (
    "assets",
    "liabilities",
    "book",
    "total_equity",
    "preferred",
    "cash",
    "investments",
    "current",
    "debt",
    "payable",
)
FLOWS = ("net", "income", "operating", "pretax", "tax", "lease", "comprehensive")
DIRECT = {v: k for k, v in MAP.items() if v in MONEY + FLOWS + ("basic", "diluted")}


@dataclass(frozen=True)
class Cell:
    value: Decimal
    ids: tuple[int, ...]
    rule: str


def bridge(rule, *parts):
    """Combine disjoint components only. No missing input contributes zero."""
    if not parts or any(cell is None for sign, cell in parts):
        return None
    ids = tuple(i for _, cell in parts for i in cell.ids)
    check(len(ids) == len(set(ids)), "overlapping observations")
    return Cell(sum(sign * cell.value for sign, cell in parts), ids, rule)


def component(ctx, namespace):
    if ctx["scope"] == "undimensioned" and not ctx["axes"]:
        return ""
    if ctx["scope"] == "dimensional" and len(ctx["axes"]) == 1:
        box, axis, member = ctx["axes"][0]
        if (
            box == X + "segment"
            and axis == namespace + "StatementEquityComponentsAxis"
            and member.startswith(namespace)
        ):
            return member[len(namespace) :]
    return None


class Ledger:
    def __init__(self, data, cik, end):
        self.end = end
        self.fields = {}
        self.issues = {}
        self.residuals = {}
        self.buckets = {}
        self.refs = {}
        self.cik = cik
        self.data = data
        for r in data["rows"]:
            ctx = data["contexts"][r["context"]]
            ns, tag = r["concept"].split("}", 1)
            if not re.fullmatch(r"\{https?://fasb.org/us-gaap/\d{4}", ns):
                continue
            member = component(ctx, ns + "}")
            if member is None:
                continue
            period = (ctx["start"], ctx["end"] or ctx["instant"])
            self.buckets.setdefault((tag, member, period), []).append(r)

        def periods(concept):
            return {
                start
                for tag, dim, (start, stop) in self.buckets
                if not dim and stop == end and tag == concept and duration(start, stop) == "annual"
            }

        starts = periods("NetIncomeLoss") or periods("ProfitLoss")
        check(len(starts) == 1, "unresolved annual period")
        self.start = starts.pop()
        self.open = (date.fromisoformat(self.start) - timedelta(days=1)).isoformat()

    def read(self, tag, member="", *, stock=None, shares=False):
        period = (None, stock) if stock else (self.start, self.end)
        rows = self.buckets.get((tag, member, period), [])
        if not rows:
            return None
        name = tag + " " + member + " " + period[1]
        ids = []
        values = set()
        for r in rows:
            ctx = self.data["contexts"][r["context"]]
            idx = r["ordinal"]
            ids.append(idx)
            self.refs[idx] = dict(row=r, context=ctx, measure=self.data["units"].get(r["unit"]))
            if r["reason"] or r["nil"]:
                self.issues[name] = r["reason"] or "nil"
                continue
            if (
                ctx["entity"] != self.cik
                or ctx["scheme"] != "http://www.sec.gov/CIK"
                or self.refs[idx]["measure"] != [[X + "unit", SHARES if shares else USD]]
            ):
                self.issues[name] = "issuer or unit"
                continue
            values.add((r["concept"], Decimal(r["value"])))
        if len(values) > 1:
            self.issues[name] = "conflict"
        if name in self.issues or len(values) != 1:
            return None
        return Cell(values.pop()[1], tuple(ids), name.strip())

    def choose(self, field, *choices):
        present = [x for x in choices if x is not None]
        if len({x.value for x in present}) > 1:
            self.issues[field] = "alternative amounts disagree"
            return None
        if present:
            self.fields[field] = present[0]
            return present[0]
        return None

    def check_roll(self, name, *terms):
        if any(cell is None for sign, cell in terms):
            self.residuals[name] = None
            return
        residual = sum(sign * cell.value for sign, cell in terms)
        self.residuals[name] = amount(residual)
        if residual:
            self.issues[name] = "nonzero residual"

    def stocks(self):
        read = self.read
        for day, name in [(self.open, "opening_shares"), (self.end, "shares")]:
            issued = read("CommonStockSharesIssued", stock=day, shares=True)
            treasury = read("TreasuryStockCommonShares", stock=day, shares=True)
            alternative = bridge("issued less treasury", (1, issued), (-1, treasury))
            self.choose(
                name, read("CommonStockSharesOutstanding", stock=day, shares=True), alternative
            )
        issuance = read("StockIssuedDuringPeriodSharesNewIssues", shares=True)
        repurchase = read("StockRepurchasedDuringPeriodShares", shares=True)
        acquired = read("TreasuryStockSharesAcquired", shares=True)
        releases = read("StockIssuedDuringPeriodSharesShareBasedCompensation", shares=True)
        debit = read("TreasuryStockSharesAcquired", TREASURY, shares=True)
        credit = read("StockIssuedDuringPeriodSharesShareBasedCompensation", TREASURY, shares=True)
        if (
            self.fields.get("shares")
            and self.fields["shares"].rule == "issued less treasury"
            and self.fields.get("opening_shares")
            and self.fields["opening_shares"].rule == "issued less treasury"
        ):
            a = read("CommonStockSharesIssued", stock=self.open, shares=True)
            b = read("CommonStockSharesIssued", stock=self.end, shares=True)
            if a.value != b.value:
                self.issues["issued_shares"] = "issued capital changed, require gross movements"
                return
            self.choose(
                "issued_shares",
                issuance,
                releases,
                bridge("release reduces treasury", (-1, credit)),
            )
            self.choose("repurchased_shares", repurchase, acquired, debit)
        else:
            self.choose("issued_shares", issuance)
            self.choose("repurchased_shares", repurchase)
        for field in ("issued_shares", "repurchased_shares"):
            if field in self.fields and self.fields[field].value < 0:
                self.issues[field] = "negative gross movement"
        f = self.fields.get
        # Diagnostic on the filed comparative units. This never supplies a split factor.
        self.check_roll(
            "reported_counts",
            (1, f("opening_shares")),
            (1, f("issued_shares")),
            (-1, f("repurchased_shares")),
            (-1, f("shares")),
        )

    def equity(self):
        r = self.read
        f = self.fields.get
        self.choose(
            "oci",
            r("OtherComprehensiveIncomeLossNetOfTaxPortionAttributableToParent"),
            r("OtherComprehensiveIncomeLossNetOfTax"),
        )
        self.check_roll("comprehensive", (1, f("net")), (1, f("oci")), (-1, f("comprehensive")))
        issued = "StockIssuedDuringPeriodValueStockOptionsExercised"
        self.choose(
            "issues",
            r("StockIssuedDuringPeriodValueNewIssues", CAPITAL),
            bridge("paid-in plus treasury issues", (1, r(issued, PAID)), (1, r(issued, TREASURY))),
        )
        retired = "StockRepurchasedAndRetiredDuringPeriodValue"
        self.choose(
            "buybacks",
            r("TreasuryStockValueAcquiredCostMethod", TREASURY),
            bridge(
                "capital plus retained retirement",
                (1, r(retired, CAPITAL)),
                (1, r(retired, RETAINED)),
            ),
        )
        self.choose("dividends", r("DividendsCommonStockCash", RETAINED))
        for name, tag, field in [
            ("note_less_declared", "DividendsCommonStockCash", "dividends"),
            ("paid_less_equity", "PaymentsForRepurchaseOfCommonStock", "buybacks"),
        ]:
            diff = bridge(name, (1, r(tag)), (-1, f(field)))
            if diff:
                self.fields[name] = diff
                if diff.value and name == "note_less_declared":
                    self.issues[name] = "review declaration versus statement"
        extra = r("DividendsShareBasedCompensationCash", RETAINED)
        credit = "StockholdersEquityOther"
        direct = []
        for member in (CAPITAL, PAID):
            components = [(1, r(COMP, member)), (-1, r(credit, member))]
            if extra is not None:
                components.append((-1, extra))
            direct.append(bridge("compensation less debit movements", *components))
        self.choose("direct", *direct)
        self.check_roll(
            "reported_equity",
            (1, f("opening")),
            (1, f("net")),
            (1, f("oci")),
            (1, f("issues")),
            (-1, f("buybacks")),
            (-1, f("dividends")),
            (1, f("direct")),
            (-1, f("book")),
        )

    def ownership(self, raw):
        f = self.fields.get
        gross = self.read("ProfitLoss")
        outside = self.read("NetIncomeLossAttributableToNoncontrollingInterest")
        self.check_roll(
            "consolidated_balance",
            (1, f("assets")),
            (-1, f("liabilities")),
            (-1, f("total_equity")),
        )
        self.check_roll(
            "parent_balance", (1, f("total_equity")), (-1, f("minority")), (-1, f("book"))
        )
        self.check_roll("income_tax", (1, f("pretax")), (-1, f("tax")), (-1, gross))
        self.check_roll("profit_attribution", (1, gross), (-1, outside), (-1, f("net")))
        for field in ("preferred", "minority"):
            if f(field) and f(field).value != 0:
                self.issues[field] = "annual policy excludes competing claims"
        self.basic_role = basic_role(raw, self) if raw is not None else None
        allocation = self.read(PART)
        if self.basic_role:
            roles = self.basic_role["roles"]
            parts = {"basic": f("basic"), "diluted": f("diluted")}
            if "allocation" in roles:
                parts.update(numerator=f("income"), allocation=allocation, gross=f("net"))
            else:
                parts.update(numerator=f("net"))
            if any(
                cell is None or roles[k]["ordinal"] not in cell.ids for k, cell in parts.items()
            ):
                self.issues["income"] = "unverified EPS inputs"
            elif "allocation" not in roles:
                row = roles["numerator"]["row"]
                self.choose(
                    "income",
                    f("income"),
                    Cell(Decimal(row["value"]), (row["ordinal"],), "basic EPS common numerator"),
                )
        if allocation:
            self.check_roll("participation", (1, f("net")), (-1, allocation), (-1, f("income")))
            if allocation.value != 0:
                self.issues["common_income"] = (
                    "participating securities require independent claim review"
                )
        self.check_roll("common_income", (1, f("net")), (-1, f("income")))

    def attribute_parent(self):
        if ("NetIncomeLoss", "", (self.start, self.end)) not in self.buckets:
            whole, nci, _ = ATTRIBUTION
            outside = self.read(nci)
            parent = bridge(
                "profit less signed noncontrolling share", (1, self.read(whole)), (-1, outside)
            )
            self.check_roll("parent_profit", (1, parent), (-1, self.read(whole, RETAINED)))
            self.check_roll(
                "nci_profit", (1, outside), (-1, self.read(whole, "NoncontrollingInterestMember"))
            )
            if self.residuals["parent_profit"] == self.residuals["nci_profit"] == "0":
                self.choose("net", parent)
            else:
                self.issues["net"] = "verify attribution in equity statement"

    def reconcile(self, raw=None):
        for field, tag in DIRECT.items():
            self.choose(
                field,
                self.read(
                    tag,
                    stock=self.end if field in MONEY else None,
                    shares=field in ("basic", "diluted"),
                ),
            )
        self.choose("opening", self.read("StockholdersEquity", stock=self.open))
        self.choose("minority", self.read("MinorityInterest", stock=self.end))
        f = self.fields.get
        self.attribute_parent()
        self.ownership(raw)
        self.stocks()
        self.equity()
        required = set(DIRECT) | set(
            "opening opening_shares shares issued_shares repurchased_shares minority split oci issues dividends buybacks direct".split()
        )
        if f("lease") is not None and f("lease").value != 0:
            required.update(("lease_inside", "lease_outside"))
        if f("payable") is not None and f("payable").value != 0:
            self.issues["payable"] = "annual policy excludes outstanding distribution"
        return sorted(required - self.fields.keys())


def reviewed_basis(review, proof, start, cutoff):
    """Non-numeric source checks only. No financial amounts or mapping choices."""
    if review is None:
        return None
    fields = {
        "source",
        "observed",
        "cover",
        "operating_scope",
        "common_rights",
        "statements",
        "split_history",
        "last_split",
        "through",
        "security_id",
    }
    check(set(review) == fields and review["source"] == proof["source"], "review scope")
    check(all(isinstance(x, str) and x.strip() for x in review.values()), "empty review")
    through = date.fromisoformat(review["through"])
    check(
        date.fromisoformat(review["last_split"]) < date.fromisoformat(start)
        and date.fromisoformat(cutoff)
        <= through
        <= date.fromisoformat(instant(review["observed"])[:10]),
        "split review does not cover the comparison",
    )
    return digest(review)


def scope_id(doc):
    """Bind staged metadata and evidence across feed sorting. Not a signature."""
    audit = doc["normalization"]
    return digest(
        dict(
            doc,
            facts=sorted(doc["facts"], key=encode),
            normalization={k: v for k, v in audit.items() if k != "scope_id"},
        )
    )


def recheck(doc, cutoff):
    """Recheck structural evidence, not the truth of human attestations."""
    from .inline_inventory import READER

    audit = doc["normalization"]
    proof, review = audit["proof"], audit["review"]
    start, end = doc["start"], doc["end"]
    token = reviewed_basis(review, proof, start, cutoff)
    check(token and doc["security_id"] == review["security_id"], "security")
    check(
        doc["claim"] == "common"
        and doc["kind"] == "operating"
        and doc.get("share_basis", "raw") == "raw",
        "class",
    )
    check(
        doc["form"] == "10-K"
        and duration(start, end) == "annual"
        and end <= doc["filed"] <= cutoff == doc["valid_from"] == doc["valid_until"],
        "period",
    )
    (report,) = proof["reports"]
    check(
        report["end"] == end
        and report["accession"] == doc["accession"]
        and re.fullmatch("[0-9a-f]{64}", report["inventory"])
        and re.fullmatch("[0-9a-f]{64}", proof["source"])
        and proof["reader"] == READER,
        "source",
    )
    check(
        instant(doc["accepted"])
        <= instant(audit.get("captured", doc["observed"]))
        <= instant(doc["observed"])
        == instant(review["observed"]),
        "chronology",
    )
    if "captured" in audit or "scope_id" in audit:
        check(audit["captured"] and audit["scope_id"] == scope_id(doc), "staged binding")
    if any(f.get("rule") == "basic EPS common numerator" for f in doc["facts"]):
        role = audit["basic_role"]
        check(
            role["version"] == "basic-role-1"
            and role["claim"] == "common"
            and role["start"] == start
            and role["end"] == end
            and role["id"] == digest({k: v for k, v in role.items() if k != "id"}),
            "EPS evidence",
        )
        numerator = role["roles"]["numerator"]["row"]
        (income,) = [f for f in doc["facts"] if f["tag"] == "income"]
        check(
            income["inputs"] == [numerator["ordinal"]]
            and numerator == audit["refs"][str(numerator["ordinal"])]["row"]
            and income["value"] == numerator["value"]
            and income["unit"] == "USD"
            and income["start"] == start
            and income["end"] == end,
            "EPS role",
        )
    (split,) = [f for f in doc["facts"] if f["tag"] == "split"]
    check(
        split["start"] == start
        and split["end"] == end
        and split["value"] == "1"
        and split["scale"] == 0
        and split["unit"] == "ratio"
        and split["context"] == token
        and not split["dimensions"]
        and split["scope"] == "consolidated",
        "split",
    )
    controls = report["controls"]
    check(
        {"Assets", "Liabilities"} <= controls.keys()
        and ("NetIncomeLoss" in controls or set(ATTRIBUTION) <= controls.keys()),
        "scope",
    )
    for name, hits in controls.items():
        check(hits, "empty controls")
        for hit in hits:
            ref = audit["refs"][str(hit["ordinal"])]
            row, ctx = ref["row"], ref["context"]
            check(
                row["accession"] == doc["accession"]
                and all(hit[k] == row[k] for k in ("concept", "ordinal", "context", "unit"))
                and row["concept"].endswith("}" + name)
                and ctx["entity"] == doc["issuer"]
                and not ctx["axes"]
                and ctx["scope"] == "undimensioned"
                and not row["nil"]
                and not row["reason"]
                and ref["measure"] == [[X + "unit", USD]],
                "control identity",
            )
            if name in ("Assets", "Liabilities"):
                check(ctx["instant"] == end, "instant")
            else:
                check(ctx["start"] == start and ctx["end"] == end, "interval")


def candidates(ledger, reviewed):
    """Translate verified components to base units once, preserving every source reference."""
    facts = []
    for name, cell in ledger.fields.items():
        if name in ("note_less_declared", "paid_less_equity"):
            continue
        opening = name in ("opening", "opening_shares")
        instant_field = name in MONEY or name == "shares" or opening or name == "minority"
        field = {"opening": "book", "opening_shares": "shares"}.get(name, name)
        units = (
            "shares"
            if field in ("shares", "issued_shares", "repurchased_shares", "basic", "diluted")
            else "USD"
        )
        facts.append(
            dict(
                tag=field,
                unit=units,
                start=None if instant_field else ledger.start,
                end=ledger.open if opening else ledger.end,
                scope="consolidated" if reviewed else "issuer-wide",
                context=digest([VERSION, field, cell.ids]),
                dimensions={},
                taxonomy="us-gaap",
                value=amount(cell.value),
                scale=0,
                inputs=list(cell.ids),
                rule=cell.rule,
            )
        )
    if reviewed:
        facts.append(
            dict(
                tag="split",
                unit="ratio",
                start=ledger.start,
                end=ledger.end,
                scope="consolidated",
                context=reviewed,
                dimensions={},
                taxonomy="us-gaap",
                value="1",
                scale=0,
                inputs=[],
                rule="verified unchanged split basis",
            )
        )
    return facts


def adapt(entry, proof, data, review=None, *, primary=None, with_ledger=False):
    (report,) = entry["chain"]
    end = report["end"]
    with exact_amounts():
        ledger = Ledger(data, entry["cik"], end)
        missing = ledger.reconcile(primary)
        checked = reviewed_basis(review, proof, ledger.start, entry["cutoff"])
        if checked:
            missing.remove("split")
        else:
            missing.append("scope_review")
        observed = max(instant(x["observed"]) for x in [report["index"], *report["files"].values()])
        captured = observed
        if checked:
            check(instant(review["observed"]) >= observed, "review before capture")
            observed = instant(review["observed"])
        audit = dict(
            version=VERSION,
            proof=proof,
            basic_role=ledger.basic_role,
            review=review,
            missing=missing,
            issues=ledger.issues,
            residuals=ledger.residuals,
            differences={
                k: amount(v.value)
                for k, v in ledger.fields.items()
                if k in ("note_less_declared", "paid_less_equity")
            },
            refs={str(k): v for k, v in ledger.refs.items()},
        )
        doc = dict(
            symbol=entry["symbol"],
            issuer=entry["cik"],
            form=report["form"],
            reference=report["index"]["url"],
            accession=report["acc"],
            filed=report["filed"],
            accepted=report["accepted"],
            observed=observed,
            start=ledger.start,
            end=end,
            valid_from=entry["cutoff"],
            valid_until=entry["cutoff"],
            claim="common" if checked else None,
            kind="operating" if checked else None,
            security_id=review["security_id"] if checked else None,
            facts=candidates(ledger, checked),
            normalization=audit,
        )
        audit["captured"] = captured
        audit["scope_id"] = scope_id(doc)
        return (doc, ledger) if with_ledger else doc


def stage(manifest, folder, reviews):
    docs = []
    results = []
    for _, entry in sorted(index(pinned(manifest)).items()):
        status, problem, proof = verify(manifest.parent, folder, entry)
        row = dict(symbol=entry["symbol"], cutoff=entry["cutoff"], contexts=status, reason=problem)
        results.append(row)
        if status != "passed":
            continue
        if len(entry["chain"]) != 1 or entry["chain"][0]["form"] != "10-K":
            row["reason"] = "Review scope of amendments or nonannual source before normalization."
            continue
        try:
            (report,) = proof["reports"]
            raw = (folder / (report["inventory"] + ".json")).read_bytes()
            check(hashlib.sha256(raw).hexdigest() == report["inventory"], "changed inventory")
            filing = entry["chain"][0]
            primary = read_member(manifest.parent, filing["files"][filing["primary"]])
            doc = adapt(
                entry, proof, json.loads(raw), reviews.get(proof["source"]), primary=primary
            )
            audit = doc["normalization"]
            row.update(
                basic_role=(audit["basic_role"] or {}).get("id"),
                accession=doc["accession"],
                source=proof["source"],
                fields=len(doc["facts"]),
                missing=audit["missing"],
                issues=audit["issues"],
                residuals=audit["residuals"],
            )
            docs.append(doc)
        except (KeyError, ValueError, TypeError, ArithmeticError, OSError):
            row["reason"] = "Review the evidence binding, period, units and source completeness."
    return dict(
        schema="annual-feed-1",
        synthetic=False,
        filings=docs,
        metrics_allowed=True,
        price_allowed=False,
    ), results


def eligible_quotes(feed, path):
    """Only independently corroborated, permitted local comparisons on resolved claims."""
    from .annual_feed import normalize
    from .assessment import load
    from .market_observations import join, resolve

    records = pinned(path)
    by_key = index(records)
    for doc in feed["filings"]:
        cutoff = doc["valid_from"]
        try:
            normalize(doc, cutoff)
        except (ValueError, ArithmeticError):
            continue
        quote = join(records, doc["symbol"], doc["issuer"], doc["claim"], cutoff, "raw")
        if quote is not None:
            row = by_key[doc["symbol"], cutoff]
            check(row["cik"] == doc["issuer"], "market issuer")
            source = load(path.parent.parent, "market_sources", row["source"])
            check(resolve(source) == quote, "changed market evidence")
            yield quote


def render(rows):
    parts = []
    for r in rows:
        parts.append("<h2>" + h(r["symbol"] + " · " + r["cutoff"]) + "</h2>")
        if r["reason"]:
            parts.append("<p>" + h(r["reason"]) + "</p>")
            continue
        parts.append("<p>" + h(r["accession"]) + " · " + h(r["source"]) + "</p>")
        parts.append("<p>Missing evidence · " + h(", ".join(r["missing"]) or "none") + "</p>")
        if r["issues"]:
            parts.append(table(["Review", "Reason"], list(r["issues"].items())))
        parts.append(
            table(
                ["Control", "Residual in USD or shares"],
                [[k, "Unavailable" if v is None else v] for k, v in r["residuals"].items()],
            )
        )
    return (
        '<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">'
        "<title>Annual statement checks</title><style>body{font:16px/1.5 system-ui;color:#193b36;max-width:52rem;margin:auto;padding:1rem;overflow-wrap:anywhere}th,td{text-align:left;padding:.4rem}tr:nth-child(even){background:#eff6f3}h2{border-top:2px solid #23766b;padding-top:1rem}</style>"
        "<main><h1>Annual statement checks</h1><p>Private evidence. A zero residual checks arithmetic only. Reported share movements use comparative units. Confirm split and ownership evidence separately.</p>"
        + "".join(parts)
        + "</main></html>"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("inventory", type=Path)
    parser.add_argument("--reviews", type=Path)
    parser.add_argument(
        "--private-market", type=Path, help="Permitted local SEC observation manifest"
    )
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    reviews = json.loads(args.reviews.read_bytes()) if args.reviews else {}
    feed, rows = stage(args.manifest, args.inventory, reviews)
    if args.private_market:
        feed["quotes"] = list(eligible_quotes(feed, args.private_market))
        feed["price_allowed"] = True
    args.out.mkdir(parents=True, exist_ok=True)
    for name, content in [
        ("controls.json", encode(rows)),
        ("controls.html", render(rows)),
        ("feed.json", encode(feed)),
    ]:
        path = args.out / name
        if not path.exists():
            with path.open("xb") as f:
                f.write(content.encode())
        check(path.read_bytes() == content.encode(), "use a new output folder for changed evidence")
    print(len(feed["filings"]), "annual records staged from", len(rows), "captures")
    print("Inspect controls.html before using the private feed.")


if __name__ == "__main__":
    main()
