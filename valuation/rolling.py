"""An independent event clock for each authorized issuer. Offline progression only."""

from datetime import timedelta
from html import escape
from pathlib import Path

from .assessment import load
from .bundles import check
from .decisions import day
from .evaluate import ERRORS
from .history import encode, revision
from .research_watch import evaluate, summary
from .sessions import last_session
from .transfer import blank


def next_session(available):
    candidate = day(available)
    while last_session(candidate) != candidate:
        candidate += timedelta(days=1)
    return candidate.isoformat()


def clock(r):
    k = r.get("knowledge", {})
    f = r.get("recovery", {})
    periods = f.get("periods", {})
    p = periods.get("current", periods.get("annual", {}))
    doc = p.get("source", k.get("filing", {}))
    selected = k.get("company", {}).get("selection", {})
    due = selected.get("interim") or selected.get("annual") or doc
    at = r["cutoff"]
    q = r.get("raw_quote") or r.get("market", {}).get("quote")
    history = r.get("history", {})
    observed = f.get("receipt", {}).get("observed") or k.get("observed")
    if doc and history.get("interim", {}).get("acc") == doc.get("acc"):
        observed = history.get("interim_observed") or observed
    result = dict(
        decision=at,
        period=doc.get("end"),
        statement=doc.get("acc"),
        selected=due.get("acc"),
        accepted=due.get("accepted"),
        available=due.get("available"),
        acquired=observed,
        session=q and q["session"],
        matched="market" in r,
    )
    if not doc:
        return dict(result, status="Review evidence and local permission")
    check(due["available"] <= at and doc["available"] <= at, "future filing")
    result["first_session"] = next_session(due["available"])
    if doc["acc"] != due["acc"]:
        check(not q, "stale statement")
        return dict(
            result, status="Newer filing selected. Restore its verified financial inventory."
        )
    if q:
        check(result["first_session"] <= q["session"] == at, "incompatible market session")
    if "market" in r:
        return dict(result, status="Matched")
    if at < result["first_session"]:
        return dict(result, status="Pending first eligible trading session")
    return dict(
        result,
        status="Review the claim or earnings basis" if q else "Pending permitted session evidence",
    )


def refresh_session(cfg, issuer, at, rev):
    """Only explicitly staged session metadata can move an individual clock."""
    from .bulk_close import POLICY

    src = cfg["issuers"][issuer]
    if not src.get("session_inbox") or src.get("intake_error"):
        return evaluate(cfg, issuer, at, rev)
    # A missing, revoked or damaged pointer must not fall back to the original close.
    bulk = cfg.get("bulk_close", {})
    off = dict(cfg, bulk_close=dict(bulk, index=None))
    result, hit = evaluate(off, issuer, at, rev)
    if src.get("price_allowed") is not True or "knowledge" not in result:
        return result, hit
    try:
        check(bulk.get("policy") == POLICY, "tiered inbox required")
        end = day(cfg["rolling"]["through"])
        check(day(at) <= end, "review replay ceiling")
        marker = Path(src["session_inbox"]) / "current"
        key = marker.read_text(encoding="utf8").strip()
        index = load(Path(bulk["root"]), "imports", key)
        security = result["knowledge"]["company"]["security"]
        dates = [
            d
            for d in index[security]
            if day(at) <= day(d) <= end and last_session(day(d)) == day(d)
        ]
        check(dates, "no eligible session in delivery")
        candidate = max(dates)
        staged = dict(cfg, bulk_close=dict(bulk, index=key))
        # Reselect documents and freeze on the candidate date before opening its receipt.
        current, reused = evaluate(staged, issuer, candidate, rev)
        if candidate == at:
            return current, hit
        q = current.get("raw_quote", {})
        check(
            q.get("tier") in ("A", "B") and q.get("session") == candidate,
            "verify delivered session",
        )
        check(clock(current)["session"] == candidate, "stale evidence")
        return current, reused
    except ERRORS:
        result["price_gap"] = (
            "Pending a verified session delivery. Check the replay ceiling, grant and filing selection."
        )
        return result, hit


def collect_live(cfg, previous):
    start = cfg["rolling"]["start"]
    day(start)
    check(previous is None or previous["start"] == start, "separate start vintage required")
    past = {x["issuer"]: x for x in previous["rows"]} if previous else {}
    check(not past or set(past) == set(cfg["issuers"]), "rolling scope changed")
    rev = revision()
    rows = []
    hits = 0
    for issuer, src in sorted(cfg["issuers"].items()):
        old = past.get(issuer, {})
        allowed = src.get("metrics_allowed") is True
        prior = old.get("inbox", {}) if allowed else {}
        now = src.get("staged_receipts", {})
        missing = any(now.get(k) != v for k, v in prior.items())
        if missing:
            src = dict(src, intake_error=True)
        at = max(start, src.get("event_at", start))
        if src.get("session_inbox"):
            at = max(at, old.get("clock", {}).get("decision", start))
        if src.get("intake_error"):
            at = old.get("clock", {}).get("decision", start)
        inputs = dict(cfg, issuers={**cfg["issuers"], issuer: src})
        r, hit = refresh_session(inputs, issuer, at, rev)
        try:
            timeline = clock(r)
            if src.get("intake_error"):
                timeline["status"] = (
                    "Staged evidence withdrawn, ambiguous or changed. Restore the original or use a reviewed successor study."
                )
            elif "recovery" in r:
                uid = r["recovery"].get("quarter_inventory")
                if uid:
                    receipt = load(Path(cfg["capture"]), "quarters", uid)["receipt"]["receipt"]
                    timeline["primary_acquired"] = receipt["observed"]
        except ERRORS:
            r = blank(src["symbol"], issuer, at)
            r.update(status="error", error="Timeline")
            r["warnings"].append("Recheck selection, receipt integrity and trading session.")
            timeline = clock(r)
            timeline["status"] = r["warnings"][0]
            now = prior
            hit = False
        rows.append(
            dict(
                issuer=issuer,
                symbol=src["symbol"],
                dates=[r],
                clock=timeline,
                inbox=prior if src.get("intake_error") else now,
            )
        )
        hits += int(hit)
    entries = [x["dates"][0] for x in rows]
    return dict(
        schema="rolling-1",
        start=start,
        revision=rev,
        rows=rows,
        dates=sorted({x["cutoff"] for x in entries}),
        total=summary(entries),
    ), hits


def render(report):
    cards = []
    for x in sorted(report["rows"], key=lambda x: x["symbol"]):
        c = x["clock"]
        r = x["dates"][0]
        fields = "".join(
            "<dt>"
            + escape(k.replace("_", " ").title())
            + "</dt><dd>"
            + escape(str(v) if v is not None else "Unavailable")
            + "</dd>"
            for k, v in c.items()
            if k != "status"
        )
        cards.append(
            "<article><h2>"
            + escape(x["symbol"])
            + "</h2><strong>"
            + escape(c["status"])
            + "</strong><dl>"
            + fields
            + "</dl><details><summary>Evidence and decisions</summary><pre>"
            + escape(encode(r))
            + "</pre></details></article>"
        )
    return (
        """<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Filing history</title>
    <style>body{font:1rem/1.55 system-ui;color:#173242;background:#f1f5f6;margin:4%}main{display:grid;gap:1rem;grid-template-columns:repeat(auto-fit,minmax(min(100%,25rem),1fr))}article{background:white;padding:1.2rem;min-width:0;border-top:4px solid #00755c}strong{color:#00624e}dl{display:grid;grid-template-columns:35% 65%}dd{margin:0;overflow-wrap:anywhere}summary{cursor:pointer}pre{overflow:auto;max-height:24rem}</style>
    <h1>Filing history</h1><p>Offline staged observations · Each issuer advances independently. Acquisition can postdate historical availability. Open evidence for the frozen analysis.</p><main>"""
        + "".join(cards)
        + "</main></html>"
    )
