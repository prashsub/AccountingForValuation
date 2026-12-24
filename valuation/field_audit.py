"""Field-level evidence ledger for a segregated development manifest. No engine admission."""

from collections import Counter, defaultdict
from decimal import Decimal as D

from .annual_adapter import DIRECT, Ledger
from .bundles import check
from .observations import exact_amounts

CASH = {
    k: "NetCashProvidedByUsedIn" + k.title() + "Activities"
    for k in ("operating", "investing", "financing")
}
ANNUAL = sorted(
    set(DIRECT)
    | set(
        "opening opening_shares shares issued_shares repurchased_shares minority split oci issues dividends buybacks direct".split()
    )
)
EQUATIONS = {
    "consolidated_balance": "assets liabilities total_equity",
    "parent_balance": "book total_equity minority",
    "reported_counts": "opening_shares issued_shares repurchased_shares shares",
    "reported_equity": "opening net oci issues buybacks dividends direct book",
    "comprehensive": "net comprehensive oci",
    "income_tax": "pretax tax",
    "participation": "net income",
    "profit_attribution": "net",
}


def totals(records):
    stats = {}
    for fields in records:
        seen = set()
        for f in fields:
            use = f["use"]
            key = use, f["field"]
            check(key not in seen, "Duplicate field within one use")
            seen.add(key)
            summary = stats.setdefault(
                use, dict(required=0, verified=0, states=Counter(), gaps=Counter())
            )
            status = f["status"]
            summary["states"][status] += 1
            if status == "inapplicable":
                continue
            summary["required"] += 1
            if f["verified"]:
                summary["verified"] += 1
            else:
                summary["gaps"][f.get("reason") or "unsupported"] += 1
    return stats


def field(use, key, status, reason=None, *, verified=False, refs=()):
    return dict(
        use=use, field=key, status=status, verified=verified, reason=reason, refs=list(refs)
    )


def inspect(ledger, doc):
    audit = doc["normalization"]
    issues = audit["issues"]
    tied = defaultdict(list)
    for rule, names in EQUATIONS.items():
        if audit["residuals"].get(rule) == "0":
            for k in names.split():
                tied[k].append(rule)
    facts = dict(ledger.fields)
    statement = []
    for key in ANNUAL:
        cell = facts.get(key)
        if key == "split":
            status = "reviewed" if audit["review"] else "unsupported"
            statement.append(
                field(
                    "statement",
                    key,
                    status,
                    None if audit["review"] else "claim",
                    verified=bool(audit["review"]),
                )
            )
            continue
        if cell is None:
            reasons = [
                v for k, v in issues.items() if k == key or k.split(" ")[0] == DIRECT.get(key)
            ]
            state = (
                "conflict"
                if any("conflict" in v or "disagree" in v for v in reasons)
                else "nil"
                if "nil" in reasons
                else "unsupported"
                if reasons
                else "absent"
            )
            statement.append(
                field("statement", key, state, "source" if state == "nil" else "mapping")
            )
            continue
        status = (
            "zero"
            if cell.value == 0
            else "derived"
            if cell.rule.split()[0]
            not in {ledger.refs[i]["row"]["concept"].split("}")[-1] for i in cell.ids}
            else "direct"
        )
        ok = bool(tied[key])
        statement.append(
            dict(
                field(
                    "statement",
                    key,
                    status,
                    None if ok else "accounting",
                    verified=ok,
                    refs=cell.ids,
                ),
                controls=tied[key],
                rule=cell.rule,
            )
        )
    for k, tag in CASH.items():
        cell = ledger.read(tag)
        state = ("zero" if cell.value == 0 else "direct") if cell else "absent"
        statement.append(
            field(
                "cash flows",
                k,
                state,
                "accounting" if cell else "mapping",
                refs=cell.ids if cell else (),
            )
        )
    return statement


def dependencies(row, doc, prices, metrics):
    def requirement(use, key, present, why, allowed=True, applicable=True):
        if not allowed or not metrics:
            return field(use, key, "restricted", "access")
        if not applicable:
            return field(use, key, "inapplicable")
        return field(
            use,
            key,
            "supported" if present else "unsupported",
            None if present else why,
            verified=bool(present),
        )

    hist = row.get("history")
    claim = row.get("claim") or {}
    primary = (row.get("quality") or {}).get("primary")
    study = row.get("intrinsic") or {}
    screen = row["screen"]
    model = study.get("model") if study.get("status") == "conditional" else None
    price = row.get("reverse") or "close" in screen
    a = doc["normalization"]
    for name in "common weighted diluted basic_eps".split():
        yield requirement(
            "basic EPS",
            name,
            hist and hist.get(name) is not None,
            "accounting" if a["review"] else "claim",
        )
    yield requirement(
        "basic EPS",
        "allocation",
        hist and hist["allocation"] is not None,
        "claim",
        applicable=not hist or hist["allocation"] is not None,
    )
    for k in ("opening", "closing", "review"):
        yield requirement("common rights", k, claim.get(k), "claim")
    for k in ("net", "income", "shares", "split"):
        yield requirement(
            "capitalization",
            k,
            row.get("reference") or (hist and k in ("income", "net", "split")),
            "claim",
        )
    yield requirement("capitalization", "rates", True, "method")
    for k in ("current", "comparative", "annual", "trailing", "interim_book", "ending_shares"):
        yield requirement("quarter bridge", k, primary, "vintage" if hist else "claim")
    for k in (
        "book",
        "cover",
        "trailing",
        "annual",
        "declared",
        "issued",
        "credit",
        "other",
        "proceeds",
        "stock",
        "days",
        "current_core",
        "prior_core",
        "current_adjustment",
        "prior_adjustment",
        "unit_cost",
    ):
        yield requirement(
            "equity forecast",
            k,
            model and study["forward"]["inputs"].get(k) is not None,
            "claim" if not claim.get("review") else "vintage",
        )
    yield requirement(
        "equity forecast",
        "adjusted",
        model and study["forward"]["inputs"].get("adjusted") is not None,
        "vintage",
        applicable=not model or study["forward"]["policy"]["investment"] == "strip",
    )
    for k in ("awards", "economics", "policy"):
        yield requirement("equity forecast", k, model and study["forward"].get(k), "method")
    yield requirement(
        "equity forecast",
        "financing",
        model and study["forward"].get("financing"),
        "source",
        applicable=not model or bool(study["effects"].get("financing")),
    )
    for k in ("assumptions", "judgments", "source", "forecast"):
        yield requirement(
            "equity forecast", k, model and model[k], "method" if k != "source" else "vintage"
        )
    for k in ("claim", "currency", "split", "session", "close"):
        yield requirement("required EPS", k, price, "price", prices)
    yield requirement("required EPS", "rates", True, "method")
    for name in ("downside", "base", "upside"):
        yield requirement("entry", name, "forward" in screen, "method")
    yield requirement("entry", "matched close", "close" in screen, "price", prices)
    yield requirement("entry", "policy", screen["margin"] is not None, "method")
    # Separate all-or-nothing annual operating admission from candidate measurements.
    from .annual_feed import normalize

    admitted = False
    if metrics:
        try:
            normalize(doc, doc["valid_from"])
            admitted = True
        except (ValueError, ArithmeticError, KeyError, TypeError):
            pass
    lease = next((D(v["value"]) for v in doc["facts"] if v["tag"] == "lease"), None)
    for k in ANNUAL + ["lease_inside", "lease_outside"]:
        conditional = k in ("lease_inside", "lease_outside")
        reason = "claim" if not a["review"] else "mapping" if k in a["missing"] else "accounting"
        yield requirement(
            "annual operating",
            k,
            admitted,
            reason,
            applicable=not conditional or lease != 0,
        )


def measure(
    feed,
    manifest,
    inventory,
    reviews,
    rows,
    statements=None,
    portable=False,
    diagnose_fields=False,
    annual_anchors=False,
):
    import hashlib
    import json

    from .annual_adapter import adapt
    from .annual_feed import release
    from .context_evidence import validate_chain
    from .coverage import index, pinned
    from .inline_inventory import READER, address, key, member

    entries = index(pinned(manifest))
    docs = index([dict(d, cutoff=d["valid_from"]) for d in feed["filings"]])
    research = index(rows)
    check(entries.keys() == docs.keys() == research.keys(), "Supply matching segregated population")
    by_symbol = defaultdict(set)
    records = []
    if statements and feed.get("metrics_allowed") is True:
        from .statement_comparison import compare, provider, summary, verified_export

        seal = verified_export(statements, manifest, entries)
    else:
        seal = None
    for pair, entry in sorted(entries.items()):
        symbol, cutoff = pair
        by_symbol[symbol].add(cutoff)
        doc = docs[pair].copy()
        del doc["cutoff"]
        audit = doc["normalization"]
        proof = audit["proof"]
        check(
            doc["issuer"] == entry["cik"]
            and doc["valid_until"] == cutoff
            and release(doc) <= cutoff,
            "Wrong source vintage",
        )
        metrics = feed.get("metrics_allowed") is True
        if metrics:
            validate_chain(entry)
            source = key(entry)
            (filing,) = entry["chain"]
            link = json.loads((inventory / address(entry)).read_bytes())
            (uid,) = link["inventories"]
            check(
                link["source"] == source == proof["source"]
                and link["reader"] == proof["reader"] == READER
                and link["accessions"] == entry["accessions"]
                and uid == proof["reports"][0]["inventory"]
                and len(uid) == 64
                and all(c in "0123456789abcdef" for c in uid),
                "Changed inventory binding",
            )
            raw = (inventory / (uid + ".json")).read_bytes()
            check(hashlib.sha256(raw).hexdigest() == uid, "Changed inventory")
            data = json.loads(raw)
            primary = member(manifest.parent, filing["files"][filing["primary"]])
            check(
                data["accession"] == doc["accession"]
                and adapt(entry, proof, data, reviews.get(source), primary=primary) == doc,
                "Restaging failed",
            )
            with exact_amounts():
                ledger = Ledger(data, entry["cik"], doc["end"])
                ledger.reconcile(primary)
                fields = inspect(ledger, doc)
        else:
            fields = [field("statement", k, "restricted", "access") for k in ANNUAL] + [
                field("cash flows", k, "restricted", "access") for k in CASH
            ]
        fields.extend(dependencies(research[pair], doc, feed.get("price_allowed") is True, metrics))
        records.append(
            dict(
                symbol=symbol,
                cutoff=cutoff,
                issuer=doc["issuer"],
                binding=audit["scope_id"] if metrics else None,
                reviewed=metrics and bool(audit["review"]),
                fields=fields,
            )
        )
        if seal:
            try:
                incoming = provider(statements.parent, entry, seal)
                records[-1]["trial"] = compare(ledger, doc, incoming)
                if diagnose_fields:
                    from .blockers import diagnose

                    records[-1]["diagnosis"] = diagnose(ledger, records[-1]["trial"]["arms"])
            except (
                ValueError,
                TypeError,
                KeyError,
                AttributeError,
                ArithmeticError,
                OSError,
                IndexError,
            ):
                records[-1]["trial"] = dict(
                    gap="Verify the normalized file digest, original accession, units, scope and local rights."
                )
        if portable and metrics and not research[pair].get("history"):
            from .annual_notes import portable_roles
            from .common_metrics import reconcile

            try:
                roles = portable_roles(ledger, primary)
                roles.update(
                    issuer=doc["issuer"],
                    source_id=source,
                    accession=doc["accession"],
                    start=doc["start"],
                    end=doc["end"],
                    available=release(doc),
                    cutoff=cutoff,
                )
                outcome = reconcile(roles, records[-1].get("trial"))
            except (ValueError, ArithmeticError, TypeError, KeyError, IndexError) as err:
                outcome = dict(
                    gap=str(err)
                    if type(err) is ValueError and str(err).endswith(".")
                    else "Check annual role evidence and filed precision."
                )
            research[pair]["additional_common"] = outcome
        if annual_anchors and metrics:
            from .annual_anchor import inspect as annual_check

            research[pair]["annual_anchor"] = annual_check(research[pair], doc, ledger, primary)
    check(len({tuple(sorted(x)) for x in by_symbol.values()}) == 1, "Unbalanced population")
    return dict(
        version="development-1",
        population=manifest.stem,
        records=records,
        totals=totals([r["fields"] for r in records]),
        active_minutes=None,
        **(dict(comparison=summary(records, statements.stem)) if seal else {}),
    )


def lines(measurement):
    if "comparison" in measurement:
        from .statement_comparison import explain

        yield from explain(measurement["comparison"])
    for label, row in sorted(measurement["totals"].items()):
        yield f"{label} · {row['verified']} / {row['required']} checked for this use."
