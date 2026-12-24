"""Offline annual batch, single writer. Only successful views advance a local pointer."""

import re
from datetime import UTC, datetime
from decimal import Context, Decimal, localcontext

from . import assessment as api
from .annual_feed import choose, evidence, normalize, release, sec_directory
from .case import require
from .decisions import day
from .history import digest, encode, revision
from .judgments import Event, apply
from .observations import instant
from .review import atomic, parse, read_csv


def symbols(text):
    names = [s.strip().upper() for s in text.split(",")]
    require(
        all(re.fullmatch("[A-Z][A-Z0-9.-]{0,14}", s) for s in names)
        and len(names) == len(set(names)),
        "supply unique tickers separated by commas",
    )
    return sorted(names)


def csv_symbols(path):
    rows = read_csv(path.read_text(encoding="utf-8-sig"))
    require(
        rows and all(set(r) == {"ticker"} and "," not in r["ticker"] for r in rows),
        "use one ticker column with header ticker",
    )
    return ",".join(r["ticker"] for r in rows)


def read_feed(path):
    data = (
        parse((path / "feed.json").read_text(encoding="utf-8-sig"))
        if (path / "feed.json").exists()
        else sec_directory(path)
    )
    if (path / "quotes.csv").exists():
        require(not data.get("quotes"), "use a single quote source")
        data["quotes"] = read_csv((path / "quotes.csv").read_text(encoding="utf-8-sig"))
    return data


def decisions(rows, doc, e, cutoff, root, known):
    selected = [
        x
        for x in rows
        if x.get("issuer") == doc["issuer"]
        and x["accession"] == doc["accession"]
        and day(x["recorded"]) <= day(cutoff)
    ]
    if not selected:
        return 0, ()
    selected.sort(key=lambda x: (x["recorded"], x["sequence"]))
    target = digest(doc)
    events = []
    with localcontext(Context(prec=28)):
        shares = Decimal(str(e["shares"])) * 1000000
        current = Decimal(0)
        rate = Decimal(str(e["tax"]))
        for row in selected:
            if row["target"] != target:
                try:
                    reviewed = api.load(root, "sources", row["target"])
                except (ValueError, OSError):
                    raise ValueError("decision") from None
                require(
                    evidence(reviewed) == evidence(doc)
                    and (not known or instant(reviewed["observed"]) <= known),
                    "decision",
                )
            amount = Decimal(str(row["pretax_millions"]))
            event = Event(
                row["id"],
                target,
                doc["symbol"],
                "common",
                doc["accession"],
                "operating adjustment",
                doc["end"],
                row["effective"],
                row["recorded"],
                "operating adjustment",
                row["supersedes"],
                "USD millions",
                amount,
                current,
                current + amount * (1 - rate) * 1000000 / shares,
                "pre-tax",
                rate,
                row["rationale"],
                row["evidence"],
                (),
            )
            events.append(event)
            current = event.after
        apply(events, opening=Decimal(0), shares=shares, target=target, cutoff=cutoff)
        return float(sum(x.amount for x in events)), tuple(digest(x) for x in selected)


def prepare(symbol, cutoff, feed, root, trace):
    documents = [d for d in feed["filings"] if isinstance(d, dict) and d.get("symbol") == symbol]
    base = dict(
        symbol=symbol,
        cutoff=cutoff,
        issuer="",
        claim=None,
        period=None,
        available=None,
        accession=None,
        observed=datetime.now(UTC).isoformat(),
        snapshot=digest([symbol, cutoff]),
        synthetic=feed["synthetic"],
        metrics_allowed=feed.get("metrics_allowed"),
        price_allowed=feed.get("price_allowed"),
    )
    try:
        known = instant(feed["known_at"]) if feed.get("known_at") else None
        base["known_at"] = known
        if known:
            documents = [d for d in documents if d.get("error") or instant(d["observed"]) <= known]
        failed = any(d.get("error") for d in documents)
        doc = choose([dict(d, error=False) for d in documents] if failed else documents, cutoff)
        require(day(doc["end"]) <= day(doc["filed"]), "context")
        require(
            isinstance(doc["accession"], str)
            and doc["accession"]
            and isinstance(doc["issuer"], str),
            "claim",
        )
        uid = digest(doc)
        base.update(
            issuer=doc["issuer"],
            claim=doc.get("claim"),
            period=day(doc["end"]).isoformat(),
            available=release(doc),
            accession=doc["accession"],
            observed=instant(doc["observed"]),
            snapshot=uid,
            audit={"source": doc},
            security_id=doc.get("security_id"),
            share_basis=doc.get("share_basis", "raw"),
            evidence_id=evidence(doc),
        )
        require(
            isinstance(base["share_basis"], str)
            and base["share_basis"]
            and (
                base["security_id"] is None
                or (isinstance(base["security_id"], str) and base["security_id"])
            ),
            "claim",
        )
        if failed:
            base["audit"] = {"source_failure": documents}
            raise ValueError("provider")
        lag = (day(cutoff) - day(doc["end"])).days
        require(lag >= 0, "context")
        require(lag < 365, "stale")
        binding = (
            root
            / "bindings"
            / (
                digest([feed["synthetic"], doc["issuer"], doc.get("claim"), doc["accession"]])
                + ".json"
            )
        )
        version = base["evidence_id"]
        if binding.exists():
            old = binding.read_text(encoding="ascii")
            legacy = digest({k: v for k, v in doc.items() if k != "observed"})
            require(old in (version, legacy), "conflict")
        key = digest([uid, revision()])
        path = root / "normalized" / (key + ".json")
        if path.exists():
            snapshot = api.load(root, "snapshots", path.read_text(encoding="ascii"))
            require(snapshot["key"] == key, "conflict")
        else:
            trace.append("normalize")
            snapshot = dict(normalize(doc, cutoff), key=key)
            path.parent.mkdir(exist_ok=True, parents=True)
            atomic(path, api.store(root, "snapshots", snapshot))
        if not binding.exists():
            binding.parent.mkdir(exist_ok=True, parents=True)
            with binding.open("x", encoding="ascii") as out:
                out.write(version)
        api.store(root, "sources", doc)
        base["split"] = snapshot["split"]
        e = dict(snapshot["economics"], rate=0.10, tax=0.25, days=lag)
        try:
            adj, ids = decisions(feed.get("decisions", []), doc, e, cutoff, root, known)
        except (ValueError, ArithmeticError, KeyError, TypeError):
            raise ValueError("decision") from None
        quotes = [
            q
            for q in feed.get("quotes", [])
            if isinstance(q, dict)
            and q.get("security") == symbol
            and q.get("issuer") == doc["issuer"]
            and q.get("claim") == doc["claim"]
            and q.get("date") == cutoff
            and (not known or instant(q["observed"]) <= known)
        ]
        if len(quotes) == 1:
            try:
                require(instant(quotes[0]["observed"])[:10] >= cutoff, "invalid_close")
            except (ValueError, KeyError, TypeError):
                quotes = [{"security": symbol, "date": cutoff}]
        if len(quotes) > 1:
            quote = {"security": symbol, "date": cutoff}
        else:
            quote = next(iter(quotes), None)
        base["audit"].update(
            references=snapshot["references"],
            decisions=[d for d in feed.get("decisions", []) if digest(d) in ids],
        )
        return api.Request(**base, economics=dict(e, adjustment=adj), quote=quote, decisions=ids)
    except (ValueError, TypeError, KeyError, ArithmeticError, OSError, AttributeError) as exc:
        why = str(exc) if isinstance(exc, ValueError) and str(exc) in api.REASONS else "provider"
        return api.Request(**base, reason=why)


def refresh(tickers, cutoff, feed, root):
    day(cutoff)
    require(
        feed.get("schema") == "annual-feed-1"
        and type(feed.get("synthetic")) is bool
        and isinstance(feed.get("filings"), list),
        "expected annual-feed-1 with filings and synthetic flag",
    )
    results = []
    for symbol in symbols(tickers):
        trace = ["select"]
        req = prepare(symbol, cutoff, feed, root, trace)
        pointer = (
            root
            / "latest_by_claim"
            / (
                digest(
                    [
                        req.issuer,
                        req.claim,
                        req.security_id,
                        req.share_basis,
                        req.synthetic,
                        req.known_at,
                        req.metrics_allowed,
                        req.price_allowed,
                    ]
                )
                + ".json"
            )
        )
        last = parse(pointer.read_text(encoding="utf8")) if pointer.exists() else None
        prior = api.read(root, last["id"]) if last else None
        if prior and not api.continuity(req, prior, root):
            prior = None
        key = digest([revision(), req.snapshot, req.cutoff, req.reason, req.quote, req.decisions])
        if prior and key == last["key"]:
            view = prior
            prior = api.read(root, view["prior"]) if view["prior"] else None
        else:
            view = api.evaluate(req, root, previous=prior["id"] if prior else None, trace=trace)
            if view["value"] is not None and (not last or cutoff >= last["date"]):
                pointer.parent.mkdir(parents=True, exist_ok=True)
                atomic(
                    pointer, encode(dict(key=key, id=view["id"], date=cutoff, issuer=req.issuer))
                )
        results.append(dict(view=view, previous=prior, trace=trace))
    return results
