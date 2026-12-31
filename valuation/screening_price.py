"""Indicative research on dated observations. Never rewrite a session or fabricate a close."""
from . import index_prices as prices
from .index_claims import require
from .index_sources import day


def band(age):
    require(type(age) is int and age >= 0, "future price or invalid age")
    for limit, label in ((7, "recent"), (30, "acceptable"), (60, "indicative"), (90, "historical")):
        if age <= limit:
            return label
    return "refresh"


def choose(candidates, cutoff):
    eligible = [x for x in candidates if x["session"] <= cutoff]
    if not eligible:
        return None
    newest = max(x["session"] for x in eligible)
    matches = [x for x in eligible if x["session"] == newest]
    require(len(matches) == 1, "ambiguous price")
    return matches[0]


def link(view, quote, splits):
    row = view["row"]
    if not quote:
        return dict(age=None, band="missing", price=None, price_hold="no authorized close",
                    factor=1, later_filing=False)
    session, stamp = quote["session"], row["as_of"]
    age = (day(stamp) - day(session)).days
    label = band(age)
    require(all(quote[k] == row[k] for k in ("cik", "company", "symbol")), "different claim")
    hold = quote["hold"]
    if not hold and age:
        if age > 60:
            hold = "historical only" if age <= 90 else "refresh required"
        elif quote.get("block_from") and stamp >= quote["block_from"]:
            hold = "event restriction"
        elif any(session < event <= stamp for event in splits):
            hold = "intervening split"
        elif quote["factor"] != 1 and row.get("earnings_accession") != quote["filing"]:
            hold = "post-split filing review"
        elif (row.get("shares") and quote.get("source_shares")
              and not .75 < row["shares"] / quote["source_shares"] < 1.25):
            hold = "share basis changed"
        else:
            hold = prices.current_claim(row, view["years"], view["counts"], stamp)
    return dict(age=age, band=label, price=None if hold else float(quote["close"]),
                price_hold=hold, factor=1 if hold else quote["factor"],
                later_filing=any((row.get(k) or "") >= session for k in ("annual_filed", "quarter_filed"))
                and age > 0)
