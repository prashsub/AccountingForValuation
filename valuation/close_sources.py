"""Two independently selected routes to a retrospective observation. No implicit fallback."""

from datetime import date

from .bulk_close import resolve
from .financial_store import day, require
from .history import digest, encode
from .onboarding import operating_gap


def archive_name(when):
    d = date.fromisoformat(day(when))
    return f"cnsfails{d:%Y%m}{'a' if d.day <= 15 else 'b'}.zip"


def distinct(receipts):
    require(
        receipts
        and all(
            r["mode"] == "export" and isinstance(r["evidence"], str) and r["evidence"].strip()
            for r in receipts
        ),
        "reviewed export evidence",
    )
    require(
        len({r["evidence"].strip().casefold() for r in receipts}) == len(receipts),
        "duplicated original evidence",
    )


def compatible(model, inst, security, symbol, at):
    i = model["identity"]
    gap = operating_gap(i["listing"])
    require(not gap, gap)
    venue = i["listing"]["venue"]
    basis = model["entitlement"]
    require(
        model["schema"] == "forward-1"
        and i["cutoff"] == at
        and i["symbol"] == symbol == inst["symbol"]
        and venue in ("NYSE", "Nasdaq")
        and i["security"] == f"{i['issuer']}:{venue}:share:common"
        and model["profile"]["security"]
        == security
        == inst["security"]
        == f"{i['issuer']}:{venue}:common"
        and inst["session"] == at
        and inst["currency"] == "USD"
        and inst["basis"] == "raw"
        and day(inst["last_split"]) <= day(model["anchors"]["at"]) <= at <= day(inst["through"]),
        "different instrument",
    )
    if inst["entitlement"] == "detached":
        if basis.get("inference") == "ordinary-post-record":
            require(
                model.get("judgment")
                and model["assumptions"]["decision"]["scope"]["basis"]["facts"]
                == model["bridge"]["facts"]
                and basis["record"] == model["bridge"]["facts"]["record"]
                and basis["payment"] == model["bridge"]["facts"]["payment"]
                and basis["amount"] == model["bridge"]["facts"]["amount"]
                and "ex" not in basis
                and basis["basis"] == "detached"
                and model["anchors"]["at"] < day(basis["record"]) < at < day(basis["payment"])
                and inst["distribution_source"] == basis["source"],
                "record right",
            )
        else:
            require(basis.get("ex", "") and basis["ex"] <= at < basis["payment"], "detachment")
    else:
        require(
            inst["entitlement"] == "unchanged"
            and basis.get("basis") == "unchanged"
            and basis["period"] == model["anchors"]["at"],
            "entitlement",
        )


def imported(db, cfg):
    """Read a pinned structured observation, rechecking every original and active grant."""
    from .ledger_market import expectations

    item = cfg["item"]
    at = day(item["date"])
    vintage = day(cfg["vintage"])
    require(
        cfg["id"] == digest({k: v for k, v in cfg.items() if k != "id"})
        and cfg["references"]
        and cfg["reason"].strip()
        and cfg["scope"]["mode"] == "export"
        and at < vintage,
        "review export",
    )
    receipts = item["receipts"]
    distinct(receipts)
    active = {r["origin"]: db.grant(r["origin"], r["locator"]) for r in receipts}
    require(
        all(active[r["origin"]] == r["rights"] and r["observed"][:10] <= vintage for r in receipts)
        and item["instrument"]["reviewed"][:10] <= vintage,
        "permissions or vintage",
    )
    policy = cfg.get("policy")
    quote = resolve(item, active, policy=policy)
    if policy is None:
        quote.update(tier="A", policy="strict")
    require(quote["tier"] in ("A", "B"), "no indicative comparison")
    record = db.get(cfg["estimate"], at)
    require(record["kind"] == "estimate", "freeze first")
    model = record["data"]["value"]
    compatible(model, item["instrument"], item["security"], item["symbol"], at)
    refs = []
    for receipt in receipts:
        raw = encode(receipt).encode()
        refs.append(
            db.retain(
                receipt["origin"],
                receipt["locator"],
                raw,
                receipt["observed"][:10],
                receipt["observed"],
                dict(
                    role="reviewed-export",
                    session=at,
                    security=item["security"],
                    evidence=receipt["evidence"],
                ),
            )
        )

    def build(_):
        return dict(
            schema="comparison-1",
            quote=quote,
            rows=expectations(model, quote),
            locator=refs,
            review=cfg,
            caveat=(
                "Single origin. Indicative only."
                if quote["tier"] == "B"
                else "Corroborated by independently reviewed export origins. No live acquisition credit."
            ),
        )

    key, _ = db.derive(
        "comparison", vintage, [cfg["estimate"], *refs], "export-close-1", cfg, build
    )
    return dict(sources=refs, comparison=key)


def admit(db, review, transport=None):
    route = review.get("provider", "settlement")
    if route == "export":
        require(transport is None, "exports are offline only")
        return imported(db, review)
    require(route == "settlement", "unknown provider")
    from .ledger_market import capture, compare

    source = capture(db, review, transport)
    key, _ = compare(db, review, source)
    return dict(source=source, comparison=key)
