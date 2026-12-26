"""Read-only views from one reauthorized assessment. No cross-grain sums."""

from .bundles import check
from .history import digest
from .operating_history import FLOW, STOCK

VERSION = "metrics-1"
DEFINITIONS = {
    "consolidated": ("USD", "Consolidated equity including outside claims at fiscal year end."),
    "book": ("USD", "Reported parent equity at period end. Common proxy only where supported."),
    "income": ("USD", "Net income of the parent for the fiscal year. Before class allocation."),
    "trailing": (
        "USD",
        "Parent income for the trailing interval. Annual less prior comparable flow plus current flow when available.",
    ),
    "distribution": (
        "USD",
        "Signed adjustment to the current quarter recurring distribution only.",
    ),
    "owner": ("USD", "One forward year of normalized income plus net replacement."),
    "anchor": ("USD/share", "Level residual value carried to the decision session."),
    "price": ("USD/share", "Permitted raw common close on the decision session."),
    "gap": ("USD/share", "Price less dated anchor. A positive gap is a premium."),
    "growth": ("ratio", "Annual perpetual change in residual earnings starting with year two."),
}
RELATIONS = {
    "issuer_security": "1:N effective alias",
    "filing_issuer": "N:1",
    "measure_fact": "N:M unique edge",
    "result_snapshot": "N:1",
    "comparison_quote": "N:1 optional",
    "observation_filing": "N:1",
}
UNITS = {k: v[0] for k, v in DEFINITIONS.items()}


def comparison(rows, metric, scenario=None):
    result = {}
    for x in rows:
        if x["metric"] != metric or x["scenario"] != scenario:
            continue
        key = x["issuer"], x["security"], x["cutoff"]
        check(
            key not in result
            and x["unit"] == UNITS[metric]
            and ("currency" not in x or x["currency"] == ("USD" if "USD" in x["unit"] else None)),
            "duplicate or incompatible grain",
        )
        result[key] = x
    return [result[k] for k in sorted(result)]


def trace(view, key):
    row = view["measures"][key]
    return dict(
        measure=row,
        observations=[view["facts"][k] for k in view["links"][key]],
        judgment=view["decision"],
        checks=[view["facts"][k] for k in view.get("checks", {}).get(key, [])],
        quote=view["quotes"].get(row["quote"]),
    )


def observations(r):
    knowledge = r["knowledge"]
    if "periods" in r:
        for period in r["periods"]:
            for fact in period["facts"]:
                yield period["source"], fact
        x = knowledge["distribution"]
        if x["payable"] is not None:
            doc = knowledge["filing"]
            yield (
                doc,
                dict(
                    role="payable",
                    concept="DividendsPayableCurrent",
                    value=x["payable"],
                    start=None,
                    end=doc["end"],
                    unit="USD",
                ),
            )
    elif "history" in r and "interim" in r:
        for row in r["history"]["rows"]:
            for k, tag in (FLOW | STOCK | dict(pretax=row["pretax_role"])).items():
                yield (
                    row["source"],
                    dict(
                        role=k,
                        concept=tag,
                        start=None if k in STOCK else row["start"],
                        end=row["source"]["end"],
                        unit="shares" if k == "shares" else "USD",
                        value=row["values"][k],
                    ),
                )
        inter = r["interim"]
        doc = knowledge["filing"]
        for slot in ("prior", "quarter"):
            q = inter[slot]
            for k, tag in FLOW.items():
                if k in q["flows"]:
                    yield (
                        doc,
                        dict(
                            role=k,
                            concept=tag,
                            start=q["start"],
                            end=q["end"],
                            unit="USD",
                            value=q["flows"][k],
                        ),
                    )
        for k, tag in STOCK.items():
            yield (
                doc,
                dict(
                    role=k,
                    concept=tag,
                    start=None,
                    end=doc["end"],
                    unit="shares" if k == "shares" else "USD",
                    value=inter["stock"][k],
                ),
            )
        for y in inter["roles"].values():
            start, end, instant = y["period"]
            yield (
                doc,
                dict(
                    role="inline",
                    concept=y["concept"],
                    start=start,
                    end=instant or end,
                    unit=y["unit"],
                    value=y["value"],
                    locator=y["locator"],
                    context=y["context"],
                    axis=y["axis"],
                    scale=y["scale"],
                    decimals=y["decimals"],
                ),
            )
    else:
        yield from r.get("observations", [])
        if (
            "award_reserve" in r
            or r.get("share_review", {}).get("method") == "immediate-retirement"
        ):
            bridge = r.get("share_review") or r["participating"]
            for slot, review in bridge["periods"].items():
                doc = r["recovery"]["periods"]["current" if slot == "prior" else slot]["source"]
                for role, group in review["facts"].items():
                    for x in group:
                        c = x["context"]
                        yield (
                            doc,
                            dict(
                                role="bridge_" + role,
                                concept=x["concept"],
                                slot=slot,
                                locator=x["locator"],
                                start=c["start"],
                                end=c["instant"] or c["end"],
                                unit=x["unit"][0][1].split("}")[-1],
                                value=x["value"],
                                context=c,
                                axis=c["axes"],
                                decimals=x["decimals"],
                                sha256=x["sha256"],
                            ),
                        )


def project(r, *, metrics, prices):
    check(metrics is True and "snapshot" in r, "restricted snapshot")
    d = r["knowledge"]["company"]
    issuer, security, at = r["issuer"], d["security"], r["cutoff"]
    check(
        d["issuer"] == issuer
        and d["scope"]["cutoff"] == at
        and d["alias"]["since"] <= at <= d["alias"]["through"],
        "dated identity",
    )
    facts = {}
    links = {}
    checks = {}
    measures = {}
    quotes = {}
    vintage = r["knowledge"]["source"]
    for doc, item in observations(r):
        check(
            doc["available"] <= at
            and doc["form"] in ("10-K", "10-Q")
            and item["end"] <= doc["end"],
            "filing scope",
        )
        data = dict(
            issuer=issuer,
            accession=doc["acc"],
            form=doc["form"],
            filed=doc["filed"],
            available=doc["available"],
            locator=item["concept"],
            axis="consolidated",
            scale=0,
            vintage=vintage,
            currency="USD" if "USD" in item["unit"] else None,
        )
        data.update(item)
        if "slot" in item:
            data["vintage"] = (
                item["sha256"]
                if item["role"].startswith("bridge_")
                else r["recovery"]["receipt"]["sha256"]
            )
        key = digest({k: v for k, v in data.items() if k not in ("value", "role")})
        check(key not in facts or facts[key] == data, "conflicting observation")
        facts[key] = data
    quote = None
    if prices is True and "market" in r:
        q = r["market"]["quote"]
        check(
            q["security_id"] == security
            and q["session"] == at
            and q["currency"] == "USD"
            and q["basis"] == "raw",
            "quote scope",
        )
        quote = digest(q)
        quotes[quote] = q

    def add(name, value, roles=None, scenario=None, period=None, asof=None):
        matched = quote if name in ("price", "gap", "growth") else None
        body = dict(
            snapshot=r["snapshot"],
            issuer=issuer,
            security=security,
            cutoff=at,
            metric=name,
            unit=UNITS[name],
            version=VERSION,
            scenario=scenario,
            quote=matched,
            method=d["mapping"],
            decision=d["id"],
            period=period
            or asof
            or (
                d["scope"]["end"]
                if name == "trailing"
                else r.get("forecast", {}).get("end", at)
                if name == "owner"
                else at
            ),
        )
        key = digest(body)
        check(key not in measures, "repeated measure")
        measures[key] = dict(
            body, value=value, state="available" if value is not None else "withheld"
        )
        links[key] = sorted(
            k
            for k, x in facts.items()
            if (roles is None or x["role"] in roles)
            and (not period or x["end"] == period)
            and (
                name != "trailing" or x["form"] == "10-Q" or x["accession"] == d["scope"]["annual"]
            )
        )
        retirement = r.get("share_review", {}).get("method") == "immediate-retirement"
        if ("entitlement" in r or retirement) and name in ("owner", "anchor", "gap", "growth"):
            if "award_reserve" in r:
                from functools import partial

                from .award_anchor import inputs

                uses = partial(inputs, cost=r["award_reserve"]["cost_period"])
            elif retirement:
                from .share_review import uses
            else:
                from .treasury_bridge import uses

            selected = [k for k in links[key] if uses(name, facts[k])]
            checks[key] = sorted(set(links[key]) - set(selected))
            links[key] = selected
        check(value is None or name == "price" or links[key], "missing trace")

    end = d["scope"]["end"]

    def single(role, accession, period):
        values = {
            f["value"]
            for f in facts.values()
            if f["role"] == role and f["accession"] == accession and f["end"] == period
        }
        check(len(values) <= 1, "ambiguous measure")
        return next(iter(values), None)

    annual = d["scope"]["annual"]
    if "annual" in r:
        result = r["annual"]
        if "consolidated" in result:
            add(
                "consolidated",
                result["consolidated"],
                ["assets", "liabilities", "total_equity"],
                period=end,
            )
        rec = r.get("recovery", {})
        add(
            "book",
            rec.get("parent", result["book"]),
            ["book", "total_equity", "total", "minority", "assets", "liabilities"],
            period=rec["balance_date"] if "parent" in rec else end,
        )
        add("income", result["income"], ["net"], period=end)
    else:
        fy = next(
            (
                x["end"]
                for x in facts.values()
                if x["accession"] == annual and x["role"] == "income"
            ),
            None,
        )
        add("income", single("income", annual, fy), ["income"], period=fy)
        add("book", single("book", d["scope"]["interim"] or annual, end), ["book"], period=end)
    add(
        "trailing",
        r.get("trailing", r.get("interim", {}).get("trailing", {})).get("income"),
        ["income", "profit", "outside"] if "recovery" in r else ["income"],
        **({"asof": r["recovery"]["balance_date"]} if "recovery" in r else {}),
    )
    if "distribution" in r["knowledge"]:
        add(
            "distribution",
            r["knowledge"]["distribution"].get("effect"),
            ["declared", "paid", "payable"],
            period=end,
        )
    add("owner", r.get("forecast", {}).get("earnings"))
    add("price", float(quotes[quote]["close"]) if quote else None, [])
    for i, a in enumerate(r.get("anchors", {}).get("rows", [])):
        x = r["market"]["rows"][i] if quote else {}
        add("anchor", a["dated"], scenario=a["rate"])
        for key in ("gap", "growth"):
            add(key, x.get(key), scenario=a["rate"])
    return dict(
        schema=VERSION,
        definitions={k: list(v) for k, v in DEFINITIONS.items()},
        annual_contexts=r.get("statement", {}).get("refs", {}),
        relationships=RELATIONS,
        **({"checks": checks} if checks else {}),
        decision=d,
        measures=measures,
        facts=facts,
        links=links,
        quotes=quotes,
    )
