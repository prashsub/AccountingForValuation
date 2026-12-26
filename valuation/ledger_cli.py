"""One reviewed ticker or batch. Offline unless acquisition is explicitly requested."""

import argparse
import json
from pathlib import Path

from .financial_store import Archive, day, publish, require
from .history import digest, encode


def acquire(cfg, folder, online):
    from .ledger_intake import DATA, ORIGIN, Intake
    from .ledger_transport import Budget
    from .local_list import entries, resolve

    root = Path(folder)
    db = Archive(root, cfg["rights"])
    vintage = day(cfg["vintage"])
    queue = entries(Path(cfg["tickers"]).read_text(encoding="utf8"))
    dates = cfg["dates"]
    require(dates and dates == sorted(set(dates)) and dates[-1] <= vintage, "cutoffs")
    automatic = "directory" in cfg
    rows = [row for at in dates for row in resolve(queue, [] if automatic else cfg["listings"], at)]
    request = Budget(root, cfg["limit"]) if online else None
    if request and automatic:
        reserve = cfg.get("reserve", 0)
        require(type(reserve) is int and 0 <= reserve < request.limit, "invalid reserve")
        request.reserve = reserve
    intake = Intake(db, request)

    def accept_facts(body, cik):
        value = json.loads(body)
        require(int(value["cik"]) == int(cik) and value["facts"]["us-gaap"], "wrong issuer facts")

    for row in rows:
        if automatic:
            from .filing_selection import discover
            from .financial_store import issue

            row.pop("gap", None)
            try:
                discover(intake, row, dict(cfg, depth="cover") if cfg.get("breadth_first") else cfg)
            except (ValueError, KeyError, OSError, TypeError, IndexError, SyntaxError) as exc:
                cause = str(exc)
                reason = (
                    cause
                    if cause in ("alias", "missing_original", "transfer", "rights")
                    else "integrity"
                )
                if cause.startswith("access"):
                    reason = "transfer"
                row.update(status="withheld", gap=issue(reason, row["cutoff"], []))
            continue
        if "identity" not in row:
            continue
        symbol, at = row["input"], row["cutoff"]
        try:
            lead = intake.discover(row["identity"], symbol, at, cfg["since"], vintage)
            issuer = lead["identity"]["issuer"]
            plan = cfg["requests"].get(issuer, {}).get(at, {})
            row["lead"] = lead
            row["manifest"] = intake.collect(
                lead,
                plan.get("accessions", []),
                plan.get("exhibits"),
                plan.get("components", False),
            )
            row["status"] = "inventoried"
            if plan.get("facts") is True:
                key, _ = intake.source(
                    DATA + f"api/xbrl/companyfacts/CIK{issuer}.json",
                    dict(available=vintage, issuer=issuer, role="facts"),
                    vintage,
                    lambda b, i=issuer: accept_facts(b, i),
                    revision=vintage,
                    origin=ORIGIN,
                )
                row["facts"] = key
        except (ValueError, OSError, KeyError, TypeError, IndexError) as exc:
            from .financial_store import issue

            msg = str(exc)
            reason = msg if msg in ("missing_original", "transfer", "rights") else "integrity"
            if msg.startswith("access"):
                reason = "transfer"
            row.update(status="withheld", gap=issue(reason, at, []))
    if automatic and cfg.get("breadth_first") and cfg.get("depth", "statements") == "statements":
        # Preserve presentation order but share evidence across both dates for each listing.
        for row in sorted(rows, key=lambda r: queue.index((r["batch"], r["input"]))):
            if "manifest" in row:
                row["manifest"] = intake.collect(
                    row["lead"],
                    list(row["selection"]["required"]),
                    components=cfg.get("components", False),
                )
    result = dict(schema="intake-1", rows=rows, inputs=digest(cfg))
    data = encode(result).encode()
    publish(root / "plans" / (digest(result) + ".json"), data)
    publish(root / "plan.json", data)
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action",
        choices=["intake", "accounts", "read", "freeze", "price", "report", "study", "history"],
    )
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--store", type=Path, required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--offline", action="store_true")
    mode.add_argument("--acquire", action="store_true")
    args = parser.parse_args(argv)
    try:
        cfg = json.loads(args.config.read_bytes())
        if args.action == "price":
            from .close_sources import admit
            from .ledger_transport import Budget

            db = Archive(args.store, cfg["rights"])
            request = Budget(args.store, cfg["limit"]) if args.acquire else None
            print(encode(admit(db, cfg["review"], request)))
            return 0
        if args.action != "intake":
            require(args.offline, "offline only")
            db = Archive(args.store, cfg["rights"])
            if args.action == "history":
                from .investment_history import run

                print(encode(run(db, cfg)))
            elif args.action == "study":
                from .ledger_profiles import study

                print(encode(study(db, cfg)))
            elif args.action == "report":
                from .ledger_report import write

                print(write(db, cfg))
            elif args.action == "freeze":
                import re

                from .ledger_penman import batch

                require(re.fullmatch("[0-9a-f]{64}", cfg["accounts"]), "account index")
                accounts = json.loads(
                    (args.store / "accounts" / (cfg["accounts"] + ".json")).read_bytes()
                )
                require(digest(accounts) == cfg["accounts"], "account index mismatch")
                result = batch(db, accounts, cfg)
                publish(args.store / "frozen" / (digest(result) + ".json"), encode(result).encode())
                publish(args.store / "frozen.json", encode(result).encode())
            elif args.action == "accounts":
                import re

                from .ledger_repository import materialize

                require(re.fullmatch("[0-9a-f]{64}", cfg["plan"]), "plan id")
                plan = json.loads((args.store / "plans" / (cfg["plan"] + ".json")).read_bytes())
                require(digest(plan) == cfg["plan"], "plan mismatch")
                result = materialize(db, plan, cfg)
                publish(
                    args.store / "accounts" / (digest(result) + ".json"), encode(result).encode()
                )
                publish(args.store / "accounts.json", encode(result).encode())
            else:
                from .financial_reader import reopen

                print(encode(reopen(db, cfg["financial"], cfg["cutoff"])))
            return 0
        result = acquire(cfg, args.store, args.acquire)
        if any(
            r.get("status") != "inventoried"
            or any(x["requested"] and x["state"] != "verified" for x in r["manifest"]["documents"])
            for r in result["rows"]
        ):
            return 2
    except (OSError, KeyError, IndexError, ValueError, TypeError, AttributeError):
        parser.error("Check permitted inputs, identity, receipts and private acquisition log.")


if __name__ == "__main__":
    raise SystemExit(main())
