"""Separate election for one disclosed program interval and a post-record cash right."""

import re
from datetime import date, datetime
from decimal import Decimal
from math import isfinite
from urllib.parse import urljoin

from .annual_notes import primary_xml, text
from .assistance import draft, signed
from .financial_store import issue, require
from .ledger_admission import check_member
from .period_sensitivity import calculate, review_inputs

VERSION = "post-record-1"
ASSUMPTIONS = (
    "Stable net units after discretionary retirement, separate matched employee replacement. "
    "Ordinary cash right included in annual payout, no due bill, cancellation, unusual terms, "
    "split or intervening material change. No exact ex-date or cutoff count asserted."
)
FIELDS = (
    "program_units program_unit_cost dilution tax_low tax_mid tax_high quarter_other "
    "charge releases principal investments conditional other cfo_decline"
).split()


def terms(form):
    require(
        set(form)
        == {"scope", "approved", "reason", "exclusions", "review", "assumptions", "stress"}
        and form["approved"] is True
        and form["assumptions"] == ASSUMPTIONS
        and all(
            isinstance(form[k], str) and form[k].strip() for k in ("reason", "exclusions", "review")
        )
        and isinstance(form["stress"], dict)
        and set(form["stress"]) == set(FIELDS),
        "separate approval required",
    )
    x = form["stress"]
    require(
        all(type(v) in (int, float) and isfinite(v) and v > 0 for v in x.values())
        and x["tax_low"] < x["tax_mid"] < x["tax_high"] < 1
        and x["cfo_decline"] < 1,
        "review stress inputs",
    )
    return x


def validate_dates(end, first, last, record, at, payment):
    require(
        end < first < last < record < at < payment
        and (first - end).days == 1
        and (at - end).days < 365,
        "unsupported event sequence",
    )


def parsed(s):
    return datetime.strptime(s, "%B %d, %Y").date()


def disclosure(db, row, statement, uid):
    from lxml import html

    at = row["cutoff"]
    a = statement["accounts"]
    (primary,) = a["events"]
    event = a["events"][primary]
    (doc,) = [d for d in row["manifest"]["documents"] if d["report"]["acc"] == event["accession"]]
    source = doc["sources"]
    index = source["index"]
    link = db.get(index, at)["data"]
    release = db.get(uid, at)["data"]
    url = release["url"]
    require(
        doc["state"] == "verified"
        and doc["requested"]
        and doc["report"]["form"] == "8-K"
        and source[doc["report"]["primary"]] == primary
        and a["balance_date"] < event["filed"] <= release["available"] <= at
        and doc["report"]["url"] == link["url"]
        and link["identity"]["issuer"] == statement["identity"]["issuer"]
        and link["identity"]["accession"] == event["accession"]
        and release["identity"] == dict(link["identity"], role="EX-99.1")
        and release["origin"] == link["origin"] == "SEC-EDGAR"
        and release["available"] == link["available"] == doc["report"]["available"]
        and url == urljoin(link["url"], url.rsplit("/", 1)[1]),
        "exhibit scope",
    )
    raw = db.raw(uid, at)
    check_member(db.raw(index, at), url, raw, "EX-99.1")
    require(
        url
        in {
            urljoin(link["url"], h) for h in html.fromstring(db.raw(primary, at)).xpath("//a/@href")
        },
        "primary link",
    )
    content = " ".join(html.fromstring(raw).text_content().lower().split())
    when = r"([a-z]+ \d{1,2}, \d{4})"
    ((amount, pay, record),) = re.findall(
        r"quarterly cash dividend of \$([0-9.]+) per share on "
        + when
        + r", to all shareholders of record on "
        + when,
        content,
    )
    obs = statement["observations"]["current"]
    inv = db.get(obs, at)
    (q,) = [k for k in inv["parents"] if db.get(k, at)["data"]["identity"]["role"] == "primary"]
    content = text(primary_xml(db.raw(q, at)))
    ((start, through, n, cost),) = set(
        re.findall(
            r"from "
            + when
            + r" through "
            + when
            + r", we repurchased ([0-9.]+) million shares for \$\s*([0-9.]+) billion",
            content,
        )
    )
    first, last = parsed(start), parsed(through)
    end = date.fromisoformat(a["balance_date"])
    validate_dates(end, first, last, parsed(record), date.fromisoformat(at), parsed(pay))
    require(link["available"] < parsed(record).isoformat(), "late dividend evidence")
    data = inv["data"]["value"]
    (cover,) = [
        r
        for r in data["rows"]
        if re.fullmatch(
            r"\{http://xbrl.sec.gov/dei/[0-9]+\}EntityCommonStockSharesOutstanding", r["concept"]
        )
    ]
    ctx = data["contexts"][cover["context"]]
    require(
        not cover["reason"]
        and not cover["nil"]
        and cover["unit"] == "shares"
        and ctx["scope"] == "undimensioned"
        and ctx["instant"] == last.isoformat()
        and ctx["entity"] == statement["identity"]["issuer"],
        "cover basis",
    )
    proxy = Decimal(a["periods"]["current"]["values"]["shares"]) - Decimal(n) * 10**6
    center = Decimal(cover["value"])
    radius = Decimal(10) ** (-int(cover["decimals"])) / 2
    require(
        center > radius
        and abs(proxy - center) <= radius
        and Decimal(cost) > 0
        and Decimal(n) > 0
        and proxy == proxy.to_integral_value()
        and proxy > 0
        and Decimal(amount) > 0,
        "cover conflict",
    )
    return dict(
        index=index,
        exhibit=uid,
        primary=primary,
        quarter=q,
        url=url,
        available=release["available"],
        sha256=release["sha256"],
        cover=cover["key"],
        first=first.isoformat(),
        last=last.isoformat(),
        record=parsed(record).isoformat(),
        payment=parsed(pay).isoformat(),
        amount=amount,
        proxy=int(proxy),
        retired=float(Decimal(n) * 10**6),
        cost=float(Decimal(cost) * 10**9),
        cost_radius=float(Decimal(10) ** (9 + Decimal(cost).as_tuple().exponent) / 2),
        cover_low=float(center - radius),
        cover_high=float(center + radius),
    )


def attach(db, row, item, statement, sources):
    """Recalculate from financial evidence. Never promote a report to an estimate."""
    from .rights_bridge import forward

    at = row["cutoff"]
    key = item["financial"]
    try:
        (event,) = statement["accounts"]["events"].values()
        uid = sources.get(event["accession"])
        if not uid:
            return
        facts = disclosure(db, row, statement, uid)
        ref = item["period_check"]
        election = db.get(ref, at)["data"]["value"]["decision"]
        evidence = review_inputs(db, statement)
        require(
            Decimal(facts["amount"]) == Decimal(evidence["dividends"]["current"]["quarter"]),
            "dividend revision",
        )
        form = draft(
            db,
            row,
            "rights",
            dict(version=VERSION, financial=key, period_election=election["id"], facts=facts),
            dict(
                reason="",
                exclusions="",
                review="",
                assumptions=ASSUMPTIONS,
                stress=dict.fromkeys(FIELDS),
            ),
        )
        if form is None:
            return
        stress = terms(form)
        decision = signed(form)
        links = [facts[k] for k in ("index", "exhibit", "primary", "quarter")]
        judgment, _ = db.derive("decision", at, links, VERSION, decision, lambda _: decision)

        def build(_):
            check = calculate(statement, evidence, election)
            return forward(
                check, statement["accounts"]["trailing"], facts, stress, decision, judgment
            )

        estimate, model = db.derive("estimate", at, [key, judgment], VERSION, decision, build)
    except (
        KeyError,
        IndexError,
        TypeError,
        ValueError,
        ArithmeticError,
        OSError,
        AttributeError,
        ImportError,
    ):
        item["issues"].append(
            issue(
                "unsupported", "Review event originals, timing, units and stress election.", [key]
            )
        )
        return
    del item["period_check"]
    item.update(estimate=estimate, status=model["status"], issues=[])
    return model["assumptions"]
