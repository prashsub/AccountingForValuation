"""Offline, dated primary evidence for material changes to a common claim."""

import re
from datetime import datetime

from .annual_notes import text
from .bundles import check
from .edgar import available
from .filing_history import window
from .history import digest
from .inline_inventory import member
from .observations import instant
from .quarter_roles import day_label


class EventGap(ValueError):
    """Safe recovery advice with no private payloads."""


def require(condition, reason):
    if not condition:
        raise EventGap(reason)


class Sources:
    def __init__(self, folder, snapshot, exports, decision):
        self.folder = folder
        self.snapshot = snapshot
        identity = snapshot["identity"]
        self.issuer = identity["issuer"]
        self.cutoff = identity["cutoff"]
        _, sub, hashes = exports[self.issuer]
        self.covered = window(sub, self.issuer, snapshot["period"], self.cutoff, hashes[1])
        require(
            snapshot["filing_coverage"] == self.covered.proof,
            "Verify the intervening filing history.",
        )
        # A referenced plan or proxy can predate the interim reporting period.
        rights = window(
            sub, self.issuer, snapshot["rights_coverage"]["start"], self.cutoff, hashes[1]
        )
        require(rights.proof == snapshot["rights_coverage"], "Verify the original class history.")
        self.rows = rights.rows
        require(
            str(sub["cik"]).zfill(10) == self.issuer
            and decision["submissions"] == hashes[1]
            and decision["security"] == identity["security"]
            and decision["through"] == self.cutoff
            and decision["snapshot"] == digest(snapshot),
            "Recheck the issuer, class, event list and original availability cutoff.",
        )
        self.sources = decision["sources"]
        self.used = {}
        self.links = {}
        self.decision = decision

    def read(self, role, form, *, attachment=False):
        from lxml import html

        try:
            entry = self.sources[role]
            acc = entry["acc"]
            check(re.fullmatch(r"\d{10}-\d{2}-\d{6}", acc), "accession")
            fields = self.rows[acc]
            accepted = fields["acceptanceDateTime"]
            filed = fields["filingDate"]
            day = available(filed, accepted)
            check(
                day == entry["day"] <= self.cutoff
                and accepted == entry["accepted"]
                and fields["form"] == entry["form"] == form,
                "vintage",
            )
            name = entry["name"]
            check(
                re.fullmatch(r"[\w.-]+\.htm", name)
                and (attachment or fields["primaryDocument"] == name),
                "document",
            )
            url = f"https://www.sec.gov/Archives/edgar/data/{int(self.issuer)}/{acc.replace('-', '')}/{name}"
            receipt = entry["receipt"]
            check(
                receipt["url"] == url
                and instant(accepted)
                <= instant(receipt["observed"])
                <= instant(self.decision["observed"]),
                "receipt",
            )
            raw = member(self.folder, receipt)
            tree = html.fromstring(raw, parser=html.HTMLParser(no_network=True))
            body = text(tree)
            self.links[role] = set(tree.xpath("//a/@href"))
            if form in ("DEF 14A", "8-K") and not attachment:
                check(body.startswith(form.lower() + " ") and self.issuer in body[:200], "issuer")
            if form == "8-K" and not attachment:
                cover = self.snapshot["cover"]
                check(
                    " ".join((cover["title"], cover["symbol"], cover["venue"])).replace(" ", "")
                    in body.replace(" ", ""),
                    "common class",
                )
            check(receipt["sha256"] not in [r["sha256"] for r in self.used.values()], "duplicate")
            self.used[role] = dict(
                acc=acc,
                form=form,
                day=day,
                name=name,
                sha256=receipt["sha256"],
                filed=filed,
                report=fields["reportDate"],
                items=fields["items"],
            )
            return body
        except (ValueError, KeyError, IndexError, TypeError, AttributeError, OSError) as exc:
            raise EventGap(
                f"Verify the original {role} filing, receipt, accession and cutoff."
            ) from exc


def plan(sources):
    approval = sources.read("approval", "8-K")
    proxy = sources.read("proxy", "DEF 14A")
    vote = sources.used["approval"]
    terms = sources.used["proxy"]
    approved = vote["report"]
    try:
        (name,) = re.findall(r"shareholders approved the company.s (\d{4} stock plan)", approval)
        (proposal,) = re.findall(
            r"(proposal \d+: approval of the [^“”]+?" + re.escape(name) + r")", approval
        )
        check(
            proposal in proxy
            and "annex a" in proxy
            and "on " + day_label(approved) in approval
            and terms["day"] <= approved <= vote["filed"]
            and "on " + day_label(terms["filed"]) + ", which is incorporated by reference"
            in approval,
            "incorporation",
        )
        (start,) = re.findall(
            re.escape(name) + r" will become effective on ([a-z]+ \d+, \d{4}), if it is approved",
            proxy,
        )
        effective = datetime.strptime(start, "%B %d, %Y").date().isoformat()
        check(approved < effective and "effective date ” means " + start in proxy, "effective date")
        (limit,) = re.findall(
            r"delivered under the plan after the effective date will not exceed the sum of \(i\) ([\d,]+) shares",
            proxy,
        )
        capacity = int(limit.replace(",", ""))
        check(
            capacity > 0
            and limit + " new shares available for grant" in proxy
            and "shares of common stock available for future awards" in proxy
            and "undelivered shares covered by the award will again become available" in proxy
            and "in no event will any of the following shares again become available" in proxy
            and "unissued shares withheld in respect of taxes" in proxy
            and "until the underlying shares or units vest" in proxy,
            "award rights",
        )
        return dict(
            approved=approved,
            effective=effective,
            capacity=capacity,
            proposal=digest(proposal),
            effect="grant-capacity",
            carryover="available and eligible returns",
            withholding="excluded from recycling",
            dividend_equivalents="defer until vesting",
        )
    except (ValueError, TypeError, AttributeError) as exc:
        raise EventGap(
            "Reconcile the approved proposal to the dated proxy, grant reserve and settlement restrictions."
        ) from exc


def governance(src):
    officer = src.read("officer", "8-K")
    votes = src.read("votes", "8-K")
    recast = src.read("recast", "8-K")
    require(
        "decision not to stand for re-election" in officer
        and "continue to serve as a director until the annual meeting" in officer
        and "on " + day_label(src.used["officer"]["report"]) in officer,
        "Check the director change and service period for new rights.",
    )
    ballots = votes.split("the shareholders: ")[1].split("inspector of election")[0]
    actions = re.split(r"\(\d+\) ", ballots)[1:]
    require(
        len(actions) >= 3
        and actions[0].startswith("voted to elect")
        and actions[1].startswith("approved, on an advisory basis, the compensation")
        and actions[2].startswith("voted to ratify")
        and "independent auditor" in actions[2]
        and all(s.startswith("did not approve") for s in actions[3:])
        and "on " + day_label(src.used["votes"]["report"]) in votes,
        "Reconcile every shareholder resolution to the vote filing.",
    )
    require(
        "changes in segment reporting" in recast
        and "does not amend or restate our audited consolidated financial statements" in recast
        and "year ended " + day_label(src.snapshot["identity"]["closing"]) in recast,
        "Recheck the recast against the consolidated earnings and opening book.",
    )
    return dict(
        officer="director departure at meeting",
        votes="elections, advisory pay and auditor only",
        recast="segments only, retain consolidated vintage",
    )


def effects(src):
    from .financing import offering

    terms = plan(src)
    filings = src.snapshot["events"]
    out = dict(plan=terms)
    if any(e["form"].startswith(("424", "FWP")) for e in filings):
        out["governance"] = governance(src)
        out["financing"] = offering(src)
    seen = {event["acc"] for event in filings}
    require(
        all(
            x["acc"] in seen
            for x in src.used.values()
            if x["filed"] > src.snapshot["period"] and x["form"] != "DEF 14A"
        ),
        "Link every subsequent economic event to the original submission.",
    )
    return dict(out, sources=src.used)


def review_events(snapshot, review, folder, exports):
    decision = review.get("event_review")
    require(
        decision and folder and exports,
        "Supply the dated stock plan approval and incorporated proxy. Reconcile intervening financing and class effects before screening.",
    )
    try:
        from .forecast_bridge import selected_events

        src = Sources(folder, snapshot, exports, decision)
        require(
            snapshot["events"] == selected_events(src.covered, snapshot["period"]),
            "Rebuild the complete event list for this cutoff.",
        )
        try:
            out = effects(src)
        except EventGap:
            raise
        except (ValueError, IndexError, TypeError) as exc:
            raise EventGap(
                "Reconcile all series in the pricing, definitive and issuance documents."
            ) from exc
        terms = out["plan"]
        require(
            decision["award_terms"] == terms
            and decision["award_effect"] == "model-net-settlement"
            and decision["status"] == "resolved",
            "Review grant capacity, vesting, withholding and replacement purchases separately.",
        )
        if "economics" in review or "financing" in out:
            require(
                decision.get("terms_id") == digest(out),
                "Review every primary event effect under the current thesis.",
            )
        verified = {v["acc"] for v in src.used.values()}
        for event in snapshot["events"]:
            if event["acc"] in verified:
                continue
            if event["form"] == "10-Q":
                continue
            items = set(event["items"].split(","))
            # Earnings press releases are not the authority for the interim figures.
            # Require the independently verified financial report for that release.
            if (
                event["form"] == "8-K"
                and "2.02" in items
                and items <= {"2.02", "7.01", "9.01"}
                and any(
                    e["form"] == "10-Q" and e["day"] == event["day"] for e in snapshot["events"]
                )
            ):
                continue
            raise EventGap(
                f"Verify primary terms and common-claim effect for {event['acc']} before screening."
            )
        require(set(src.used) == set(src.sources), "Reconcile unused evidence to the dated events.")
        return out
    except EventGap:
        raise
    except (ValueError, KeyError, IndexError, TypeError, AttributeError, OSError) as exc:
        raise EventGap(
            "Verify original dated event evidence and the affected common security."
        ) from exc
