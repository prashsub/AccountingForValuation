"""ADR 011. Establish a conditional annual proxy without certifying event history."""

import re
from decimal import Decimal
from pathlib import Path

from . import earnings, ownership
from .annual_notes import primary_xml, text
from .bundles import check
from .common_book import CATEGORIES, inspect
from .coverage import index, pinned
from .history import digest
from .inline_inventory import member
from .observations import instant
from .review import parse
from .settlement import annual_settlement


def read(path):
    return parse(Path(path).read_text(encoding="utf8"))


def instruments(path, snapshot):
    """Use affirmative instrument passages only. No inference from a filing search."""
    from lxml import html

    key = digest(snapshot)
    ref = pinned(path)[key]
    identity = snapshot["identity"]
    check(
        ref["snapshot"] == key
        and ref["security"] == identity["security"]
        and ref["through"] == identity["closing"]
        and ref["terms_from"] <= identity["opening"]
        and digest({k: v for k, v in ref.items() if k != "id"}) == ref["id"],
        "terms",
    )
    documents = {}
    for name, link in snapshot["links"].items():
        receipt = ref["documents"][name]
        check(
            receipt["url"] == link["url"]
            and instant(receipt["observed"]) <= instant(ref["observed"]),
            "instrument",
        )
        documents[name] = text(
            html.fromstring(member(path.parent, receipt), parser=html.HTMLParser(no_network=True))
        )
    for endpoint in ("opening", "closing"):
        findings = ref["dates"][identity[endpoint]]
        check(set(findings) == set(CATEGORIES), "claim scope")
        cited = set()
        for name, finding in findings.items():
            allowed = (
                ("outside parent",)
                if name == "outside"
                else ("within common", "no separate reported allocation")
            )
            check(
                finding["scope"] in allowed and finding["rationale"] and finding["citations"],
                "claim",
            )
            for cite in finding["citations"]:
                source = cite["source"]
                check(
                    cite["passage"].strip() and documents[source].count(cite["passage"]) == 1,
                    "citation",
                )
                cited.add(source)
        check(cited == set(documents), "instruments")
    return dict(
        references=snapshot["links"],
        review=ref["id"],
        observed=ref["observed"],
        categories=list(CATEGORIES),
        scope="Filed capital presentation only. Amendment continuity unverified.",
    )


def annual(cfg, profile, cutoff, out):
    feed = read(cfg["annual"])
    check(
        feed["metrics_allowed"] is True and feed["synthetic"] is False and not feed["quotes"],
        "permission",
    )
    key = profile["symbol"], cutoff
    manifest = Path(cfg["manifest"])
    entry = index(pinned(manifest))[key]
    (doc,) = [d for d in feed["filings"] if (d["symbol"], d["valid_from"]) == key]
    ledger, raw = earnings.restore(
        doc, entry, manifest.parent, Path(cfg["inventory"]), read(cfg["reviews"])
    )
    hist = earnings.history(doc, ledger)
    out["earnings"] = hist
    check(not hist["allocation"] and hist["common"] == hist["gross"], "participation")
    check(
        doc["security_id"] == profile["security"]
        and doc["issuer"] == profile["issuer"]
        and doc["end"][5:] == profile["year_end"]
        and doc["accession"] == profile["accession"]
        and profile["source"] == hist["source"]
        and hist["available"] <= profile["since"],
        "identity",
    )
    parent = ownership.reconcile(doc, ledger, hist)
    fields = ledger.fields
    check(fields["assets"].value == fields["liabilities"].value + fields["book"].value, "balance")
    check(
        all(k not in fields or fields[k].value == 0 for k in ("preferred", "minority")),
        "allocation",
    )
    snap = inspect(doc, ledger, raw, hist, parent)
    check(
        "evidence" in snap and set(doc["normalization"]["issues"]) <= {"note_less_declared"},
        "presentation",
    )
    check(set(profile["mapping"]) == {"book", "income", "shares"}, "mapping")
    for k, concept in profile["mapping"].items():
        check(
            all(ledger.refs[i]["row"]["concept"].split("}")[-1] == concept for i in fields[k].ids),
            "concept",
        )
    refs = {
        str(i): {
            k: ledger.refs[i]["row"][k]
            for k in ("locator", "context", "concept", "unit", "decimals", "value")
        }
        for c in fields.values()
        if c
        for i in c.ids
    }
    values = {k: int(c.value) for k, c in fields.items() if c and c.value == int(c.value)}
    check(values["shares"] > 0 and values["opening_shares"] > 0, "shares")
    out["statement"] = dict(
        identity=snap["identity"],
        presentation=snap["evidence"],
        parent=parent,
        reported=values,
        fields={k: ownership.describe(c) for k, c in fields.items()},
        refs=refs,
        filed=doc["filed"],
        accepted=doc["accepted"],
        url=doc["reference"],
        units="USD and raw shares",
    )
    terms = instruments(Path(cfg["terms"]), snap)
    settlement = annual_settlement(
        raw, doc["end"], values["repurchased_shares"], values["buybacks"]
    )
    settlement.pop("schedule")
    # Use the actual displayed note unit, including trailing decimal places.
    (amount,) = re.findall(
        r"excludes shares repurchased to settle employee tax withholding related to the vesting of stock awards of \$ ([\d.]+) billion",
        text(primary_xml(raw)),
    )
    settlement["half_unit"] = float(
        Decimal(10) ** Decimal(amount).as_tuple().exponent * 500_000_000
    )
    out["proxy"] = dict(
        terms=terms,
        settlement=settlement,
        book=values["book"],
        income=values["income"],
        rationale="Assets less liabilities tie to parent. Common capital, retained earnings and OCI exhaust both endpoints. Common numerator equals consolidated income. Incremental EPS shares tie to awards. Assume the filed common presentation continues.",
        adjustment="No restatement. Use equity debits for declared dividends and retirements. Keep note and payment differences separate.",
    )
    return values
