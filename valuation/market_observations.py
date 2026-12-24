"""Bulk import of reviewed public EDGAR closing-price evidence. Never a network fetch."""

import argparse
import calendar
import json
import re
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlsplit

from .assessment import store
from .bundles import check, panel
from .decisions import day
from .observations import instant
from .sessions import last_session

TERMS = "https://www.sec.gov/about/webmaster-frequently-asked-questions"


def reference(url):
    m = re.fullmatch(r"https://www\.sec\.gov/Archives/edgar/data/(\d+)/(\d{18})/[\w.-]+\.htm", url)
    check(m, "source")
    return m.groups()


def price(item, security, session):
    """Recognize explicit closing statements only. Never treat a barrier or payoff as a price."""
    heading = f"{calendar.month_name[session.month]} {session.day}, {session.year}"
    when = re.escape(heading)
    if item.get("dateproof"):
        check(re.fullmatch(r"Strike Date:\s*\|\s*" + when, item["dateproof"]), "strike date")
        when = "the Strike Date"
    symbol = re.escape(security["symbol"])
    issuer = re.escape(security["issuer_name"])
    label = rf"the closing (?:market )?(?:price|level) of (?:the )?(?:{symbol}(?: Stock)?|{issuer})"
    match = re.fullmatch(
        rf"(?:{label} on {when}|On {when}, {label}) was \$([0-9]+\.[0-9]{{2}})\.?",
        item["fragment"],
        re.I,
    )
    check(match, "date or basis")
    close = Decimal(match[1])
    check(close > 0, "invalid amount")
    return close


def resolve(row):
    instrument = row["instrument"]
    s = row["symbol"]
    session = day(row["date"])
    check(session == last_session(session), "session")
    check(
        instrument["symbol"] == s
        and instrument["cik"] == row["cik"]
        and instrument["claim"] == "common"
        and instrument["issuer_name"].strip()
        and instrument["exchange"] in ("Nasdaq", "NYSE"),
        "security",
    )
    check(int(reference(instrument["identity_source"])[0]) == int(row["cik"]), "identity")
    check(instrument["basis"] == "raw" and instrument["currency"] == "USD", "basis")
    source = urlsplit(instrument["split_source"])
    check(
        source.scheme == "https"
        and source.hostname
        and day(instrument["reviewed_through"]) >= session
        and day(instrument["last_split"]) <= session,
        "split history",
    )
    observed = instant(instrument["reviewed"])
    closes = set()
    filers = set()
    accessions = set()
    for item in row["res"]:
        filer, acc = reference(item["url"])
        filers.add(filer)
        accessions.add(acc)
        stamp = instant(item["observed"])
        check(stamp[:10] > row["date"] and stamp <= observed, "receipt")
        closes.add(price(item, instrument, session))
    check(len(closes) == 1, "conflicting prices")
    check(len(filers) >= 2 and len(accessions) >= 2, "independent source")
    return dict(
        security=s,
        issuer=row["cik"],
        claim="common",
        date=row["date"],
        close=str(closes.pop()),
        currency="USD",
        basis="raw",
        observed=observed,
        provider="SEC public filings",
    )


def import_bulk(records, symbols, dates, root):
    """Require one recorded outcome per requested key. Preserve all evidence privately."""
    requested = {(s, c, d) for s, c in symbols.items() for d in dates}
    found = {}
    for r in records:
        key = (r["symbol"], r["cik"], r["date"])
        check(key in requested and key not in found, "duplicate or unexpected request")
        found[key] = r
    check(found.keys() == requested, "missing attempts")
    result = []
    for key, r in sorted(found.items()):
        instant(r["observed"])
        uid = store(root, "market_sources", r)
        quote = None
        reason = "no corroborated close"
        if r["res"]:
            try:
                quote = resolve(r)
                reason = None
            except (KeyError, TypeError, ValueError, AttributeError, ArithmeticError):
                reason = "verify date, evidence, identity, split history and raw basis"
        result.append(
            dict(
                symbol=key[0],
                cik=key[1],
                cutoff=key[2],
                quote=quote,
                reason=reason,
                source=uid,
                terms=TERMS,
                local_only=True,
            )
        )
    return result


def join(rows, symbol, cik, claim, cutoff, basis):
    matches = [r for r in rows if (r["symbol"], r["cik"], r["cutoff"]) == (symbol, cik, cutoff)]
    if len(matches) != 1 or not matches[0]["quote"]:
        return None
    q = matches[0]["quote"]
    if (q["security"], q["issuer"], q["claim"], q["date"], q["basis"]) != (
        symbol,
        cik,
        claim,
        cutoff,
        basis,
    ):
        return None
    return q


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("panel", type=Path)
    parser.add_argument("records", type=Path)
    parser.add_argument("store", type=Path)
    parser.add_argument("dates", nargs="+")
    a = parser.parse_args()
    rows = import_bulk(json.loads(a.records.read_bytes()), panel(a.panel), a.dates, a.store)
    uid = store(a.store, "market", rows)
    print(sum(bool(x["quote"]) for x in rows), "verified of", len(rows), uid)


if __name__ == "__main__":
    main()
