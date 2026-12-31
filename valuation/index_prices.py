"""Private unadjusted SEC indications. Keep each observation on its actual trading date."""
import json
import math
from collections import Counter
from pathlib import Path

from . import index_settlement as sec
from . import index_valuation as iv
from .index_claims import require
from .index_screen import digest
from .index_sources import day, encoded, sha
from .sessions import last_session

POLICY = "settlement-window-1"


def choose(points, end, *, exact=False):
    """No duplicate, cross-month, or future session. Missing observations stay missing."""
    require(len({p["session"] for p in points}) == len(points), "duplicate session")
    return max((p for p in points if p["close"] and p["session"] <= end
                and p["session"][:7] == end[:7] and (not exact or p["session"] == end)),
               key=lambda p: p["session"], default=None)


def read_policy(path, cohort, hashes, month):
    if not path or not path.is_file():
        return None
    approval = json.loads(path.read_bytes())
    if not approval or not approval.get("enabled"):
        return None
    review_path = path.parent / approval["review"]
    if not review_path.is_file():
        return None
    raw = review_path.read_bytes()
    review = json.loads(raw)
    require(approval["enabled"] is True and approval["policy"] == POLICY
            and approval["origin"] == sec.ORIGIN and approval["review_sha256"] == digest(raw)
            and review["cohort"] == cohort and review["origin"] == sec.ORIGIN
            and approval["private"] is True and approval["indicative"] is True
            and approval["rights"]["reputable"] is True, "unapproved market evidence")
    sec.rights(approval["rights"])
    if month in review["archives"]:
        require(review["archives"][month] == hashes, "changed settlement archive")
    else:
        require(approval.get("recurring") is True and month > max(review["archives"]),
                "month outside existing approval")
    return approval, review


def window(folder, files, permission, end, exact=False):
    month = end[:7]
    require(last_session(day(end)) == day(end), "not a trading session")
    if not permission or not permission.is_file():
        return {}, None
    permit = json.loads(permission.read_bytes())
    if not permit or not permit.get("enabled") or not (permission.parent / permit["review"]).is_file():
        return {}, None
    paths = [Path(f) for f in files]
    hashes = {p.name: sha(p) for p in paths}
    signed = read_policy(permission, folder.name, hashes, month)
    if not signed:
        return {}, None
    approval, review = signed
    require(len(paths) == len(hashes) and hashes and
            all(name[8:14] == month.replace("-", "") for name in hashes), "wrong month")
    if approval.get("session"):
        require(exact and approval["session"] == end, "outside authorized session")
    entries = review["entries"]
    quotes = sec.candidates([q for p in paths for q in sec.archive(p)], set(entries))
    result = {}
    for symbol, item in entries.items():
        if symbol not in quotes:
            continue
        allowed = [p for p in quotes[symbol]
                   if not item.get("block_from") or p["session"] < item["block_from"]]
        q = choose(allowed, end, exact=exact)
        if not q or any(q[k] != item[k] for k in ("cusip", "description")):
            continue
        require(item["cik"] not in result, "ambiguous primary listing")
        result[item["cik"]] = dict(q, cik=item["cik"], company=item["company"],
                                   age_days=(day(end) - day(q["session"])).days,
                                   restriction=item.get("restriction", ""),
                                   ceiling=item.get("ceiling", False))
    require(all(sha(p) == hashes[p.name] for p in paths), "market archive changed")
    return result, dict(policy=POLICY, approval=digest(encoded(approval)), files=hashes,
                        target=end, exact=exact, dates=Counter(x["session"] for x in result.values()))


def compatibility(row, point, years, counts):
    if not point:
        return "no verified observation"
    require(all(row[k] == point[k] for k in ("cik", "symbol", "company"))
            and row["as_of"] == point["session"], "incompatible identity or session")
    if point["restriction"]:
        return point["restriction"]
    return current_claim(row, years, counts, point["session"])


def current_claim(row, years, counts, cutoff):
    """Check the common-share basis of a financial vintage independently of quote age."""
    if row["earnings_hold"]:
        return row["earnings_hold"]
    if row["classes"] != 1 or row["annual_filed"] >= cutoff:
        return "listing or filing mismatch"
    # A properly dated annual EPS benchmark remains comparable if the TTM bridge fails.
    # A doubtful share basis does not. Never attach a book to an unresolved share class.
    if row["ttm_hold"] and ("share change" in row["ttm_hold"] or "incompatible YTD" in row["ttm_hold"]):
        return row["ttm_hold"]
    if any(term in row["book_hold"] for term in ("share scale", "cover share conflict",
                                                "conflicting closing shares", "multiple cover counts")):
        return row["book_hold"]
    y = years[0]
    v = y["values"]
    base = v.get("basic_shares") or v.get("closing_shares")
    if not base or base <= 0:
        return "annual unit basis unavailable"
    if row.get("shares") and not .75 < row["shares"] / base < 1.25:
        return "material change in share count"
    if any(y["end"] < stamp <= filed < cutoff and not .75 < n / base < 1.25
           for stamp, filed, n in counts):
        return "subsequent unit conflict"
    return ""


def compare(row, point, hold):
    """Always keep the price-free screen. Count each usable price/earnings pair once."""
    result = iv.assess(row)
    result["price_hold"] = hold
    if point:
        result.update(observed_close=float(point["close"]), observed_session=point["session"],
                      price_age_days=point["age_days"], price_file=point["file"], price_line=point["line"],
                      settlement=point["settlement"], cusip=point["cusip"])
    if hold or not point:
        return result
    price = float(point["close"])
    require(math.isfinite(price) and price > 0 and not row["earnings_hold"]
            and point["session"] == row["as_of"], "invalid price pair")
    result.update(close=price, price_session=point["session"], price_basis="indicative SEC settlement",
                  price_hold="", comparison_basis=row["earnings_basis"])
    book, eps = row.get("book_per_share"), row["eps"]
    evidence = {}
    if book:
        approximate = "proxy" in row["share_basis"] or row["equity_basis"] == "parent proxy"
        method = "cover" if approximate else "annual"
        if point["ceiling"]:
            method = "cover bound"
            result["interval_basis"] = "conditional common book ceiling"
        for n in iv.assessment.RATES:
            solution = iv.solve(book, eps, price, n, method)
            evidence.update({f"{key}_{n}": value for key, value in solution.items()})
    else:
        evidence["hold_10"] = row["book_hold"]
    result.update(iv.assessment.scenarios(eps, book, price, evidence))
    return result

def supplement(row, old, quote):
    """Reuse only a whole previously validated claim, never splice in old EPS or a denominator."""
    if (row.get("close") or not old or not quote or not old.get("close")
            or not (old["book"] or old["ceiling_per_share"])
            or row["earnings_hold"] not in ("", "multiple indexed classes",
                                            "missing basic EPS", "subsequent split")
            or old["extension"] == "median" or old["accession"] != row["annual_accession"]
            or "REIT" in row["industry"].upper()
            or row["profile_status"] not in ("default", "matched identity only", "no applicable dated case")
            or quote["restriction"] not in ("", "class conversion or split pending")):
        return row
    require(all(old[k] == row[k] == quote[k] for k in ("cik", "symbol", "company"))
            and all(str(old[k]) == str(quote[k]) for k in ("file", "line", "session", "settlement", "close"))
            and old["session"] == row["as_of"] and old["filed"] == row["annual_filed"]
            and old["end"] == row["annual_end"] and all(
                not old[k] or day(old[k]) < day(old["session"]) for k in ("filed", "share_date", "interim_filed")),
            "historical claim mismatch")
    book = iv.assessment.number(old["book"])
    ceiling = iv.assessment.number(old["ceiling_per_share"])
    eps, price = float(old["eps"]), float(old["close"])
    require(eps > 0 and price > 0 and bool(book) != bool(ceiling) and (book or ceiling) > 0,
            "invalid historical claim")
    data = iv.assessment.scenarios(eps, book, price, old)
    require(not ceiling or all(data[f"growth_{n}"] is None for n in iv.assessment.RATES),
            "ceiling cannot support a point")
    result = {k: row[k] for k in (*iv.assessment.IDENTITY, "as_of", "annual_accession",
              "annual_end", "annual_filed", "observed_close", "observed_session", "price_age_days",
              "price_file", "price_line", "settlement", "cusip", "profile_status")}
    result.update(close=price, price_session=old["session"], price_hold="", eps=eps,
                  comparison_basis="prior evidence / " + old["route"], earnings_basis=old["route"],
                  price_basis="indicative SEC settlement", earnings_hold="", book_per_share=book,
                  book_ceiling=ceiling, share_basis=old["denominator"], equity_basis=old["equity"],
                  earnings_end=old["interim_end"] or old["end"], earnings_filed=old["interim_filed"] or old["filed"],
                  earnings_accession=old["interim"] or old["accession"], share_date=old["share_date"],
                  book_hold="conditional ceiling" if ceiling else "", quality="historical exception",
                  refresh_hold=row["price_hold"], **data)
    return result
