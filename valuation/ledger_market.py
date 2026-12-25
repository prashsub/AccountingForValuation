"""Separately admit one reviewed retrospective settlement observation."""

import re
from datetime import date, timedelta
from io import BytesIO
from zipfile import BadZipFile, ZipFile

from .bulk_close import resolve
from .financial_store import day, require
from .funding import challenge
from .history import digest
from .ledger_intake import Intake
from .ledger_transport import Budget
from .required_growth import solve
from .sessions import last_session

ORIGIN = "SEC-NSCC-CNS"


def preceding(settlement):
    d = date.fromisoformat(day(settlement))
    require(last_session(d) == d, "settlement calendar")
    return last_session(d - timedelta(days=1)).isoformat()


def parse_close(raw, scope):
    require(preceding(scope["settlement"]) == scope["session"], "prior session required")
    when = scope["settlement"].replace("-", "")
    cusip, symbol = scope["cusip"], scope["symbol"]
    require(re.fullmatch("[0-9A-Z]{9}", cusip), "identifier")
    try:
        with ZipFile(BytesIO(raw)) as data:
            (member,) = data.infolist()
            require(0 < member.file_size <= 64_000_000, "archive size")
            with data.open(member) as f:
                require(
                    next(f, b"").strip()
                    == b"SETTLEMENT DATE|CUSIP|SYMBOL|QUANTITY (FAILS)|DESCRIPTION|PRICE",
                    "schema",
                )
                matches = []
                for line_no, line in enumerate(f, 2):
                    cols = line.decode("latin1").strip().split("|")
                    if cols[0] != when:
                        continue
                    require(len(cols) == 6, "row")
                    if cols[1] == cusip or cols[2] == symbol:
                        require(
                            cols[1:3] == [cusip, symbol]
                            and cols[4].strip()
                            and re.fullmatch(r"[0-9]+[.][0-9]{2}", cols[5]),
                            "ambiguous claim or missing price",
                        )
                        matches.append(dict(close=cols[5], line=line_no, member=member.filename))
                (row,) = matches
                return row
    except (BadZipFile, EOFError, RuntimeError) as e:
        raise ValueError("archive") from e


def verify(db, cfg):
    scope = cfg["scope"]
    at = scope["session"]
    grant = db.grant(ORIGIN, cfg["url"])
    require(
        cfg["policy"] == "tiers-1"
        and cfg["grant"] == grant
        and grant["reputable"] is True
        and grant["session"] == at
        and grant["url"] == cfg["url"]
        and scope["mode"] in ("automatic", "export")
        and scope["tier"] == "B"
        and (scope["mode"] != "automatic" or grant["automation"] is True)
        and cfg["fallback"] == "no contrary evidence"
        and cfg["references"]
        and cfg["reason"].strip()
        and cfg["id"] == digest({k: v for k, v in cfg.items() if k != "id"})
        and preceding(scope["settlement"]) == at
        and day(cfg["vintage"]) > scope["settlement"],
        "review permissions and session",
    )
    record = db.get(cfg["estimate"], at)
    require(record["kind"] == "estimate", "freeze first")
    m = record["data"]["value"]
    i = m["identity"]
    inst = cfg["instrument"]
    require(
        m["schema"] == "forward-1"
        and i["cutoff"] == at
        and i["symbol"] == scope["symbol"] == inst["symbol"]
        and m["profile"]["security"] == scope["security"] == inst["security"]
        and i["listing"]["venue"] == "NYSE"
        and inst["session"] == at
        and inst["basis"] == "raw"
        and inst["currency"] == "USD"
        and inst["last_split"] <= m["anchors"]["at"] <= at <= inst["through"]
        and inst["entitlement"] == "detached"
        and m["entitlement"]["ex"] <= at < m["entitlement"]["payment"]
        and m["entitlement"] == cfg["distribution"],
        "claim or entitlement",
    )
    return m


def capture(db, cfg, transport=None):
    verify(db, cfg)
    s = cfg["scope"]
    vintage = cfg["vintage"]
    live = isinstance(transport, Budget) and transport.live
    require(transport is None or live == (s["mode"] == "automatic"), "capture mode")
    url = cfg["url"]
    require(
        re.fullmatch(
            r"https://www\.sec\.gov/files/data/fails-deliver-data/cnsfails[0-9]{6}[ab]\.zip", url
        ),
        "archive origin",
    )
    identity = dict(
        role="retrospective",
        available=vintage,
        mode=s["mode"],
        session=s["session"],
        settlement=s["settlement"],
    )
    key, _ = Intake(db, transport).source(
        url, identity, vintage, lambda raw: parse_close(raw, s), origin=ORIGIN
    )
    return key


def compare(db, cfg, source):
    model = verify(db, cfg)
    when = cfg["vintage"]
    s = cfg["scope"]
    record = db.get(source, when)
    d = record["data"]
    require(
        record["kind"] == "source"
        and d["origin"] == ORIGIN
        and d["url"] == cfg["url"]
        and d["identity"]
        == dict(
            role="retrospective",
            available=when,
            mode=s["mode"],
            session=s["session"],
            settlement=s["settlement"],
        )
        and d["observed"][:10] == when,
        "receipt",
    )

    def build(_):
        row = parse_close(db.raw(source, when), s)
        require(d["sha256"] == cfg["reviewed_digest"], "source changed, re-review")
        receipt = dict(
            source="CNS",
            origin=ORIGIN,
            mode=s["mode"],
            locator=d["url"],
            observed=d["observed"],
            kind="session close",
            currency="USD",
            basis="raw",
            close=row["close"],
            session=s["session"],
            security=s["security"],
            symbol=s["symbol"],
            rights=d["rights"],
        )
        instrument = dict(cfg["instrument"], reviewed=d["observed"])
        item = dict(
            instrument=instrument,
            receipts=[receipt],
            security=s["security"],
            date=s["session"],
            symbol=s["symbol"],
        )
        quote = resolve(item, {ORIGIN: d["rights"]}, policy=cfg["policy"])
        rows = []
        price = float(quote["close"])
        for a in model["anchors"]["rows"]:
            x = solve(a, price)
            challenge(a, x, price)
            rows.append(x)
        return dict(
            schema="comparison-1",
            quote=quote,
            rows=rows,
            locator=row,
            review=cfg,
            caveat="Indicative single origin. Published later. The archive cannot rule out discretionary pricing. Withdraw on contrary evidence. A transaction premium need not represent organic growth.",
        )

    return db.derive("comparison", when, [cfg["estimate"], source], "prior-close-1", cfg, build)
