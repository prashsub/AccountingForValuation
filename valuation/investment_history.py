"""Immutable private review links. Reauthorize each endpoint before projection."""

import json
import re

from .financial_store import day, publish, require, scope
from .history import digest, encode
from .ledger_report import html, review
from .realized import realized


def address(root, folder, key):
    require(re.fullmatch("[a-f0-9]{64}", key), "invalid record ID")
    return root / folder / (key + ".json")


def verified(path, key):
    data = json.loads(path.read_bytes())
    require(digest(data) == key, "changed record")
    return data


def immutable(path, raw):
    if path.exists():
        require(path.read_bytes() == raw, "immutable history conflict")
    else:
        publish(path, raw)


def archive(root, link):
    key = digest(link)
    immutable(address(root, "visits", key), encode(link).encode())
    return key


def load(root, key):
    link = verified(address(root, "visits", key), key)
    require(link["schema"] == "visit-1", "unknown visit")
    return link


def validate_pair(old, new):
    require(old["security"] == new["security"], "different security")
    for x in old, new:
        require(day(x["end"]) <= day(x["available"]) <= day(x["cutoff"]), "filing cutoff")
    require(old["end"] < new["end"] and old["cutoff"] < new["available"], "new filing required")


def reopen(db, link):
    key = link["frozen"]
    frozen = verified(address(db.root, "frozen", key), key)
    require(frozen["schema"] == "frozen-1", "frozen assessment required")
    at = day(link["cutoff"])
    (item,) = [r for r in frozen["rows"] if r["input"] == link["symbol"] and r["cutoff"] == at]
    quote = link.get("quote")
    if quote is not None:
        require(
            item.get("estimate") and set(quote) == {"comparison", "vintage"}, "comparison pointer"
        )
        day(quote["vintage"])
    selected = dict(schema="frozen-1", rows=[item])
    (row,) = review(db, [selected], {item.get("estimate"): quote})["rows"]
    require(
        "statements" in row and (not item.get("estimate") or "model" in row),
        "recheck permissions and statement lineage",
    )
    s = row["statements"]
    identity = s["identity"]
    require(scope(identity["listing"], row["symbol"], at) == identity, "dated claim")
    period = s["accounts"]["periods"]["current"]
    doc = period["source"]
    obs = db.get(s["observations"]["current"], at)
    require(
        obs["kind"] == "observation"
        and period["mapping"] == s["mapping_ids"]["current"]
        and obs["data"]["value"]["accession"] == doc["acc"]
        and day(doc["end"]) <= day(doc["available"]) <= at,
        "filing cutoff",
    )
    if "market" in row:
        market = row["market"]
        q = market["quote"]
        record = db.get(row["comparison"], quote["vintage"])
        require(
            record["available"] == quote["vintage"]
            and q["basis"] == "raw"
            and q["tier"] in ("A", "B")
            and q["currency"] == "USD"
            and q["security_id"] == row["model"]["profile"]["security"],
            "price basis",
        )
        require(
            [r["rate"] for r in market["rows"]]
            == [r["rate"] for r in row["model"]["anchors"]["rows"]],
            "hurdle mismatch",
        )
        for r in market["rows"]:
            if "growth" in r:
                require(abs(r["repriced"] - float(q["close"])) < 0.01, "inverse mismatch")
    return row, dict(
        security=identity["security"], cutoff=at, end=doc["end"], available=doc["available"]
    )


def growth_delta(first, last, rate):
    def required(r):
        return next(x.get("growth") for x in r["market"]["rows"] if x["rate"] == rate)

    a, b = required(first), required(last)
    return b - a if a is not None and b is not None else None


def revisions(first, last):
    """Exact sequential attribution on a fixed hurdle. Never roll an old price forward."""
    a, b = first["model"], last.get("model")
    if not b:
        return dict(
            status="withheld",
            value_change=None,
            price_change=None,
            unexplained=None,
            reason="No later supported forecast. Value change and its unexplained remainder are unknown.",
        )
    old, new = a["forecast"], b["forecast"]
    out = dict(
        status="conditional",
        earnings_revision=new["earnings"] - old["earnings"],
        share_basis_change=new["shares"] - old["shares"],
        rows=[],
        assumption_changed=a["assumptions"] != b["assumptions"],
        price_change=None,
    )
    out["normalization_revision"] = new["normalized"] - old["normalized"]
    out["replacement_revision"] = new["replacement"] - old["replacement"]
    out["earnings_remainder"] = (
        out["earnings_revision"] - out["normalization_revision"] - out["replacement_revision"]
    )
    if not (
        a["entitlement"].get("basis") == b["entitlement"].get("basis") == "unchanged"
        and a["assumptions"]["continuation"]
        == b["assumptions"]["continuation"]
        == "level-residual-1"
        and all(r["statements"]["status"] == "reconciled" for r in (first, last))
    ):
        return dict(
            out,
            status="withheld",
            reason="Recheck the distribution basis before attribution.",
            unexplained=None,
        )
    common_price_basis = (
        all("market" in r for r in (first, last))
        and first["market"]["quote"]["last_split"] == last["market"]["quote"]["last_split"]
        and first["market"]["quote"]["entitlement"] == last["market"]["quote"]["entitlement"]
    )
    if common_price_basis:
        out["price_change"] = float(last["market"]["quote"]["close"]) - float(
            first["market"]["quote"]["close"]
        )
    else:
        out["reason"] = (
            "Missing paired close or incompatible split or distribution evidence. Per-share changes withheld."
        )
    for x in a["anchors"]["rows"]:
        rate = x["rate"]
        y = next((v for v in b["anchors"]["rows"] if v["rate"] == rate), None)
        if not y:
            continue
        total_change = y["total"]["anchor"] - x["total"]["anchor"]
        move = dict(
            rate=rate,
            level_total_change=total_change,
            total_remainder=total_change - out["earnings_revision"] / rate,
        )
        out["rows"].append(move)
        if not common_price_basis:
            continue
        earnings = out["earnings_revision"] * x["factor"] / rate / old["shares"]
        shares = new["earnings"] * x["factor"] / rate * (1 / new["shares"] - 1 / old["shares"])
        carry = new["earnings"] * (y["factor"] - x["factor"]) / rate / new["shares"]
        delta = y["dated"] - x["dated"]
        premium = out["price_change"] - delta
        move.update(
            earnings=earnings,
            shares=shares,
            carry=carry,
            value_change=delta,
            unexplained=delta - earnings - shares - carry,
            premium_change=premium,
            implied_growth_change=growth_delta(first, last, rate),
        )
    if not out["rows"]:
        out["reason"] = "No common hurdle for the value comparison."
    return out


def change(db, first, last):
    f = first["model"]["forecast"]
    result = dict(
        revisions=revisions(first, last),
        decisions=dict(
            before=[r["id"] for r in first["statements"]["decisions"]],
            after=[r["id"] for r in last["statements"]["decisions"]],
        ),
        later_quote="market" in last,
        warning="A change in a forward estimate is not realized income. The original growth requirement concerns subsequent residual earnings, not first-year sales or earnings growth.",
    )
    try:
        report = realized(db, first["statements"], last["statements"])
    except (KeyError, IndexError, ValueError, ArithmeticError, TypeError) as exc:
        result["gap"] = (
            str(exc)
            if isinstance(exc, ValueError)
            else "Check matched statement roles, units and scope."
        )
        return result
    result["reported"] = report
    z = report["after"]
    if (f.get("start"), f["end"]) != (z["start"], z["end"]):
        result["gap"] = "The reported period does not match the original forecast horizon."
        return result
    actual = z["amounts"]
    result["expectations"] = dict(
        sales_variance=actual["sales"] - f["sales"],
        operating_variance=actual["operating"] - f["operating"],
        original_normalization=f["normalized"] - report["before"]["amounts"]["income"],
        original_replacement=f["replacement"],
        owner_earnings_error=None,
        reason="Reported net income includes recorded compensation and actual financing. The forecast includes normalization and hypothetical replacement. No like-for-like owner earnings error is established.",
    )
    return result


def run(db, cfg):
    replay = "replay" in cfg
    if replay:
        require(set(cfg) == {"rights", "replay"}, "replay takes only a visit ID")
        link = load(db.root, cfg["replay"])
    else:
        require(
            set(cfg) <= {"rights", "frozen", "symbol", "cutoff", "quote", "prior"},
            "unexpected inputs",
        )
        link = dict(schema="visit-1", **{k: v for k, v in cfg.items() if k != "rights"})
    row, info = reopen(db, link)
    if not replay and "quote" in link:
        require("market" in row, "unavailable comparison")
    data = dict(schema="investment-history-1", visit=digest(link), rows=[row])
    if "prior" in link:
        old = load(db.root, link["prior"])
        first, previous = reopen(db, old)
        validate_pair(previous, info)
        require("model" in first, "prior estimate required")
        data.update(prior=link["prior"], rows=[first, row], change=change(db, first, row))
    else:
        require("model" in row, "original estimate required")
    key = archive(db.root, link)
    report = digest(data)
    folder = db.root / "history" / report
    immutable(folder / "review.json", encode(data).encode())
    immutable(folder / "review.html", html(data).encode())
    return dict(visit=key, report=report)


def summary(change):
    """Use the existing report template and stored calculations."""
    from html import escape

    out = ["<article><h2>What changed since the previous review?</h2>"]

    def note(text):
        out.append("<p>" + escape(text) + "</p>")

    def dollars(value):
        return f"${value / 1e9:,.3f}bn"

    if "reported" in change:
        r = change["reported"]
        a, b = r["before"], r["after"]
        note(
            f"Trailing years ended {a['end']} and {b['end']}. Reported amounts in USD. No revised forecast enters these results."
        )
        out.append(
            "<div><table><thead><tr><th>Reported or derived</th><th>Earlier</th><th>Later</th><th>Change</th></tr></thead><tbody>"
        )
        for field, label in (
            ("sales", "Sales"),
            ("operating", "Operating income"),
            ("income", "Parent income"),
            ("cash_flow", "Operating cash"),
            ("cash_capex", "Cash investment"),
            ("cash_after_capex", "Cash after investment"),
            ("book", "Closing parent equity"),
            ("shares", "Reported closing shares"),
            ("margin", "Operating margin"),
            ("intensity", "Investment / sales"),
            ("reported_return", "Income / opening parent equity"),
        ):
            vals = [a["amounts"][field], b["amounts"][field], r["change"][field]]
            if field == "shares":
                cells = [f"{v / 1e6:,.2f}m" for v in vals]
            elif field in ("margin", "intensity", "reported_return"):
                cells = [f"{v:.2%}" for v in vals[:2]] + [f"{vals[2] * 100:+.2f} pp"]
            else:
                cells = list(map(dollars, vals))
            out.append(
                "<tr><td>"
                + label
                + "</td>"
                + "".join("<td>" + v + "</td>" for v in cells)
                + "</tr>"
            )
        out.append("</tbody></table></div>")
        note(
            "Cash investment uses "
            + b["basis"]
            + ". Cash after investment excludes financing, share replacement and noncash investment."
        )
        if b["amounts"]["cash_after_capex"] < 0:
            note(
                "Operating cash did not cover cash investment. Sustaining this spending would require other funding or lower investment."
            )
        proxy = r["incremental_parent_proxy"]
        note(
            f"The change in parent income less the change in operating profit was {dollars(r['outside_operating_change'])}. This difference includes tax and financing effects."
        )
        note(
            "Change in income divided by change in opening parent equity was " + f"{proxy:.2%}."
            if proxy is not None
            else "No positive increase in opening parent capital for the incremental ratio."
        )
        note(r["limitation"])
        parts = r["movement"]
        if r["other_book_change"] is not None:
            note(
                f"Parent equity movement includes retained earnings {dollars(parts['retained'])}, accumulated other comprehensive income {dollars(parts['oci'])}, common stock and paid-in capital {dollars(parts['common'] + parts['capital'])}. Other or unexplained book movement {dollars(r['other_book_change'])}."
            )
        if r["nonoutstanding_change"] is not None:
            note(
                f"Issued shares changed by {parts['issued']:+,}. Issued less outstanding changed by {r['nonoutstanding_change']:+,}."
            )
        note(
            "Closing share counts are reported observations. Net movements alone cannot separate issuance, repurchases, conversions or split effects."
        )
    if "expectations" in change:
        e = change["expectations"]
        note(
            f"Actual less original one-year assumption, sales {dollars(e['sales_variance'])} and operating profit {dollars(e['operating_variance'])}."
        )
        note(
            f"The original normalization changed reported income by {dollars(e['original_normalization'])}. The hypothetical net replacement effect was {dollars(e['original_replacement'])}."
        )
        note(e["reason"])
    if "gap" in change:
        note(change["gap"])
    out.append("<h3>Forecast and market revisions</h3>")
    x = change["revisions"]
    if "earnings_revision" in x:
        note(
            f"Revised forward income changed by {dollars(x['earnings_revision'])}. Normalized income contributed {dollars(x['normalization_revision'])}, net replacement {dollars(x['replacement_revision'])} and unexplained {dollars(x['earnings_remainder'])}. Forecast share basis changed by {x['share_basis_change']:,.0f} shares."
        )
    if x.get("price_change") is not None:
        note(f"Raw close change ${x['price_change']:+.2f} per share.")
    for row in x.get("rows", []):
        note(
            f"{row['rate']:.0%} hurdle. Total level anchor change {dollars(row['level_total_change'])}, unexplained {dollars(row['total_remainder'])}."
        )
        if "value_change" in row:
            note(
                f"Dated change per share ${row['value_change']:+.2f} from earnings ${row['earnings']:+.2f}, shares ${row['shares']:+.2f}, timing ${row['carry']:+.2f} and unexplained ${row['unexplained']:+.4f}. Price less anchor changed by ${row['premium_change']:+.2f}."
            )
            if row["implied_growth_change"] is not None:
                note(
                    f"Change in implied annual residual growth {row['implied_growth_change'] * 100:+.3f} pp."
                )
    if "reason" in x:
        note(x["reason"])
    if not change["later_quote"]:
        note("No supported later close. Price change and the change in implied growth are unknown.")
    note(change["warning"])
    note(
        "Each dated assessment below retains its own assumptions and evidence. An absent decision is not a reversal or a zero adjustment."
    )
    return "".join(out) + "</article>"
