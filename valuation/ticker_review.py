"""Installed local ticker and cutoff workflow. No implicit network access."""

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

from . import issuer_profiles as profiles
from .assistance import accounting, policy, price
from .financial_store import Archive, issue, publish, require
from .history import digest, encode
from .ledger_repository import materialize
from .ledger_transport import Budget
from .local_list import entries, symbol
from .ticker_discovery import ERRORS, plan


def save(db, folder, value):
    key = digest(value)
    target = db.root / folder / (key + ".json")
    raw = encode(value).encode()
    if target.exists():
        require(target.read_bytes() == raw, "changed stored record")
    else:
        publish(target, raw)
    return key


def financial(db, row):
    item = dict(schema="intake-1", rows=[row])

    def compute(doc):
        settings = {}
        if doc:
            settings[doc["issuer"]] = dict(
                classification=doc["classification"], decisions=profiles.applicable(doc, row)
            )
        return materialize(db, item, dict(profiles=settings))["rows"][0]

    if "verified_issuer" not in row:
        return compute(None), None, None
    doc = profiles.ensure(db.root, row)
    account = compute(doc)
    original = account if not profiles.applicable(doc, row) else None
    key = account.get("financial")
    at = row["cutoff"]
    s = db.get(key, at)["data"]["value"] if key else {}
    if key:
        try:
            updated = accounting(db, row, s, doc)
            if updated != doc:
                doc = updated
                account = compute(doc)
                key = account.get("financial")
                s = db.get(key, at)["data"]["value"] if key else {}
        except ERRORS:
            account.update(
                status="withheld",
                issues=[
                    issue(
                        "judgment",
                        "check conflicting accounting approval or changed evidence",
                        [key],
                    )
                ],
            )
    if original is None and not any(
        note["case"] == digest(profiles.case(row))
        and note["financial"] == key
        and "interventions" in note
        for note in doc["reviews"].values()
    ):
        original = compute(None)
    baseline = (original.get("financial"), original["status"]) if original else None
    doc = profiles.record(db.root, row, key, s, account["issues"], baseline=baseline)
    return account, s, doc


def run(db, requests, config, *, filings=False, prices=False):
    require(not (filings and prices), "acquisition stages are separate")
    transport = Budget(db.root, config["limit"]) if filings or prices else None
    settings = dict(config)
    if filings:
        require(
            settings["vintage"] == datetime.now(UTC).date().isoformat(), "live discovery vintage"
        )
        reserve = config.get("price_reserve", 1)
        require(type(reserve) is int and 0 <= reserve < transport.limit, "reserve")
        transport.reserve = reserve
    intake = plan(db, requests, settings, transport if filings else None)
    plan_id = digest(intake)
    rows = intake["rows"]
    for row in rows:
        if row.get("verified_issuer"):
            profiles.ensure(db.root, row)
    accounts = []
    inputs = []
    for row in rows:
        account, s, doc = financial(db, row)
        accounts.append(account)
        inputs.append((s, doc))
    index = dict(schema="accounts-1", rows=accounts)
    account_id = save(db, "accounts", index)
    coverage = profiles.audit(db.root, rows)
    from .ledger_penman import batch
    from .ledger_report import write

    estimates = []
    trails = []
    for row, account, (s, doc) in zip(rows, accounts, inputs, strict=True):
        trail = {}
        if doc:
            # A later row in this same batch may have appended another dated review.
            trail["profile"] = digest(profiles.read(db.root, doc["issuer"]))
            trail["issuer"] = doc["issuer"]
        trails.append(trail)
        if account["status"] != "reconciled":
            estimates.append(account)
            continue
        policies = {}
        key = account["financial"]
        try:
            rule = policy(db, row, key, s)
            if rule:
                trail["policy"] = save(db, "policies", rule)
                policies[key] = rule
        except ERRORS:
            pass
        one = dict(schema="accounts-1", rows=[account])
        output = batch(db, one, dict(assumptions=policies, profiles={doc["issuer"]: doc}))
        item = output["rows"][0]
        if config.get("statement_sensitivity") is True and not item.get("estimate"):
            from .retirement_columns import MODE

            if s["accounts"].get("presentation") == MODE:
                from .period_sensitivity import attach

                attach(db, row, item, s, doc.get("classification"))
                if item.get("period_check") and config.get("dated_rights"):
                    from .dated_rights import attach as attach_rights

                    reviewed = attach_rights(db, row, item, s, config["dated_rights"])
                    if reviewed:
                        trail["policy"] = save(db, "policies", reviewed)
        estimates.append(item)
    frozen = save(db, "frozen", dict(schema="frozen-1", rows=estimates))
    quotes = {}
    for row, decision in zip(rows, estimates, strict=True):
        uid = decision.get("estimate")
        if not uid:
            continue
        try:
            pointer = price(db, row, uid, transport if prices else None)
            if pointer:
                quotes[uid] = pointer
        except ERRORS:
            continue
    for source, trail in zip(rows, trails, strict=True):
        trail["forms"] = source.get("forms", {})
    report = write(db, dict(frozen=[frozen], quotes=quotes))
    result = dict(
        schema="ticker-review-1",
        plan=plan_id,
        profiles=trails,
        accounts=account_id,
        frozen=frozen,
        quotes=quotes,
        report=report,
        coverage=coverage,
    )
    from .intake_coverage import summarize

    published = json.loads((db.root / "reviews" / report / "review.json").read_bytes())
    require(digest(published) == report, "changed report")
    return dict(
        result,
        run=save(db, "runs", result),
        html=f"reviews/{report}/review.html",
        outcomes=summarize(rows, published["rows"]),
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=Path("private/provider.json"))
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--ticker")
    group.add_argument("--list", type=Path)
    parser.add_argument("--as-of", action="append", required=True)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--offline", action="store_true")
    modes.add_argument("--acquire-filings", action="store_true")
    modes.add_argument("--acquire-price", action="store_true")
    args = parser.parse_args(argv)
    try:
        names = (
            [symbol(args.ticker)]
            if args.ticker
            else [symbol(k) for _, k in entries(args.list.read_text(encoding="utf8"))]
        )
        cfg = json.loads(args.config.read_bytes())
        db = Archive(cfg["store"], cfg["rights"])
        result = run(
            db,
            [(name, at) for name in names for at in args.as_of],
            cfg,
            filings=args.acquire_filings,
            prices=args.acquire_price,
        )
        print(encode(result))
        return 0
    except ERRORS:
        parser.error(
            "Check the provider settings, dates, unique symbols, issuer history and grants. Keep the request journal for recovery."
        )


if __name__ == "__main__":
    raise SystemExit(main())
