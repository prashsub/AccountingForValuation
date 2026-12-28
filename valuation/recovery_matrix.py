"""Read-only investigation queue. Never used for claim eligibility or forecasts."""

from collections import Counter, defaultdict

from .equity_diagnostic import investigate
from .financial_inventory import index
from .financial_store import require
from .statement_audit import PERIODS

UNKNOWN = "untested"
NEXT = {
    "identity": "Match the dated cover, venue, class and any intervening listing change.",
    "admission": "Admit the accession index and primary, then check amendments and attachments.",
    "discovery": "Verify eligible annual and interim accessions in the dated submissions index.",
    "allocation": "Tie signed parent earnings to common and test preferred and participating allocations.",
    "outstanding": "Tie issued less treasury by class to actual shares, checking split basis separately.",
    "dividend_payable": "Tie opening payable plus declared less paid to closing payable on the same basis.",
    "direct_equity": "Check comprehensive income, awards, retirement, distributions and other equity columns.",
    "ownership": "Separate permanent parent, minority, temporary and preferred interests.",
    "parent_income": "Tie profit less signed outside income to parent income.",
    "valuation": "Recheck intervening awards, financing, repurchases, events and detached rights.",
    "price": "Match an authorized raw same-claim session after freezing the dated estimate.",
}
EQUALITIES = {"ownership", "parent_income", "outstanding", "dividend_payable"}
BASIS = (
    "shares",
    "issued",
    "treasury_shares",
    "basic",
    "diluted",
    "preferred_outstanding",
    "minority",
    "redeemable",
)


def disposition(row):
    attempted = row["attempted"] and row["stop"] not in ("rights", "integrity")
    return dict(
        first_stop=row["stop"],
        claim=("reconciled" if row.get("reconciled") else "unresolved")
        if attempted and row.get("financial")
        else UNKNOWN,
        estimate="conditional"
        if row.get("penman")
        else ("withheld" if row["stop"] == "valuation" else UNKNOWN),
        price="matched" if row.get("price") else ("withheld" if row.get("penman") else UNKNOWN),
        inversion="verified" if row.get("growth") else ("failed" if row.get("price") else UNKNOWN),
    )


def comparison(check, periods):
    operands = {}
    for path, sign in check["coefficients"].items():
        slot, name = path.split(".")
        p = periods.get(slot)
        if p and name in p["values"]:
            operands[path] = dict(
                sign=sign,
                value=p["values"][name],
                mapping=p["mapping"],
                facts=p["facts"].get(name, []),
            )
    missing = sorted(set(check["coefficients"]) - operands.keys())
    residual = None if missing else sum(v["value"] * v["sign"] for v in operands.values())
    require(
        residual == check["difference"] and missing == sorted(check["missing"]), "operand mismatch"
    )
    return dict(
        operands=operands,
        missing=missing,
        residual=residual,
        state="missing evidence" if missing else "computed",
    )


def rank(cases):
    """Scope of a shared investigation, not an estimate of resulting valuations."""
    work = defaultdict(list)
    for c in cases:
        tasks = {g["task"] for g in c["gaps"]}
        for t in tasks:
            work[t].append((c["position"], tasks - {t}, c["requests"]))
    scores = []
    for task, items in work.items():
        scores.append(
            dict(
                task=task,
                affected=sorted(n for n, _, _ in items),
                isolated=sorted(n for n, other, _ in items if not other),
                other_tasks=sorted(set().union(*(x for _, x, _ in items))),
                known_request_cost=len({url for _, _, urls in items for url in urls}),
            )
        )
    return sorted(
        scores,
        key=lambda x: (
            -len(x["isolated"]),
            -len(x["affected"]),
            len(x["other_tasks"]),
            x["known_request_cost"],
            x["task"],
        ),
    )


def gaps(row, plan, core):
    view = row.get("statements", {})
    results = []

    def add(task, state, evidence, owner="accounting reviewer", test=None):
        results.append(
            dict(task=task, state=state, evidence=evidence, owner=owner, next=test or NEXT[task])
        )

    stage = row["stop"]
    if stage in (
        "unattempted",
        "excluded",
        "integrity",
        "rights",
        "discovery",
        "identity",
        "admission",
        "extraction",
    ):
        add(
            stage,
            "observed failure"
            if stage in ("integrity", "rights")
            else "unresolved judgment"
            if stage in ("excluded", "identity")
            else "missing evidence",
            dict(detail=row.get("detail"), gap=plan.get("gap"), changes=plan.get("changes")),
            "specialist" if stage == "excluded" else "intake reviewer",
            row.get("next") or NEXT.get(stage, "Recheck the original receipt."),
        )
    for doc in plan.get("manifest", {}).get("documents", []):
        if doc["requested"] and doc["state"] != "verified":
            add(
                "admission",
                "observed failure" if doc["state"] == "conflict" else "missing evidence",
                dict(report=doc["report"], gap=doc.get("gap"), members=doc["required"]),
                "intake reviewer",
            )
    if not row["attempted"] or stage in ("integrity", "rights"):
        return results, {}
    for issue in row.get("issues", []):
        code = issue["reason"]
        task = "event" if "event" in str(issue["scope"]) else code
        state = {
            "context": "unresolved judgment",
            "judgment": "unresolved judgment",
            "missing_original": "missing evidence",
            "price": "missing evidence",
        }.get(code, "observed failure")
        add(task, state, issue, test=issue["next"])
    checks = {}
    if view:
        support = core["support"]
        for slot in PERIODS:
            if slot not in support["periods"]:
                add(
                    "fiscal slot",
                    "missing evidence",
                    slot,
                    "intake reviewer",
                    f"Verify the eligible original, fiscal duration and comparative for {slot}.",
                )
                continue
            for name, obstacle in support["periods"][slot]["obstacles"].items():
                add(
                    "field " + name,
                    "missing evidence" if obstacle["reason"] == "absent" else "unresolved judgment",
                    dict(slot=slot, mapping=core["periods"][slot]["mapping"], **obstacle),
                    test=f"Trace {name} in {slot} to a same-context, same-unit original. Check presentation and amendments.",
                )
        for slot, tests in support["comparisons"].items():
            checks[slot] = {}
            for name, c in tests.items():
                item = checks[slot][name] = comparison(c, support["periods"])
                item["interpretation"] = (
                    "identity candidate" if name in EQUALITIES else "signed difference only"
                )
                if name in NEXT:
                    item["next"] = NEXT[name]
                    item["owner"] = "accounting reviewer"
                if item["missing"] or name not in EQUALITIES or item["residual"] == 0:
                    continue
                add(
                    name,
                    "unresolved judgment",
                    dict(slot=slot, comparison=name, residual=item["residual"]),
                )
        if not row.get("reconciled"):
            add(
                "common claim",
                "unresolved judgment",
                dict(financial=row["financial"], decisions=row["reused"]["decisions"]),
                test="Reconcile opening through closing equity, class rights, OCI, awards, repurchases and distributions to originals.",
            )
    if stage in ("valuation", "price", "inversion"):
        add(stage, "unresolved judgment", row.get("detail"), "valuation reviewer", row["next"])
    return results, checks


def matrix(db, report, core):
    run, _, entries = index(db, report["run"])
    verified = {x["position"]: x for x in core["rows"]}
    cases = []
    for i, row in enumerate(report["rows"], 1):
        q = row["request"]
        position = (q["alias"], q["cutoff"])
        excluded = bool(q["excluded"])
        require(
            (i not in verified) == excluded and row["attempted"] == (position in entries),
            "wrong inventory",
        )
        if row["attempted"] and row["stop"] not in ("rights", "integrity"):
            _, plan, _, _ = entries[position]
        else:
            plan = {}
        audit = verified.get(i)
        if audit:
            require(row.get("financial") == audit["financial"], "changed financial")
        missing, checks = gaps(row, plan, audit)
        docs = [
            dict(report=d["report"], state=d["state"], sources=d["sources"], required=d["required"])
            for d in plan.get("manifest", {}).get("documents", [])
            if d["requested"]
        ]
        if plan.get("cover") and not docs:
            d = plan["cover"]
            docs.append(
                dict(
                    report=d["report"],
                    state=d["state"],
                    sources=d["sources"],
                    required=d["required"],
                )
            )
        requests = sorted(
            {
                url
                for doc in docs
                for name, url in doc["required"].items()
                if doc["state"] == "missing" and name not in doc["sources"]
            }
        )
        view = row.get("statements") or {}
        cases.append(
            dict(
                position=i,
                request=q,
                attempted=row["attempted"],
                **disposition(row),
                identity=row.get("identity"),
                profile=row.get("profile"),
                classification=row.get("classification"),
                issuer=row.get("issuer"),
                selection=plan.get("selection"),
                documents=docs,
                events=[d for d in docs if d["report"]["form"] in ("8-K", "8-K/A")],
                statements=audit,
                equations=checks,
                equity=investigate(db, view, audit) if view and audit else {},
                decisions=row.get("reused"),
                revalidation=row.get("refresh"),
                locators={
                    k: dict(
                        receipt=x["receipt"],
                        observation=x["observation"],
                        ordinal=x["row"]["ordinal"],
                        key=x["row"]["key"],
                        concept=x["row"]["concept"],
                        context=x["row"]["context"],
                        unit=x["row"]["unit"],
                    )
                    for k, x in view.get("facts", {}).items()
                },
                share_basis={
                    s: {n: p["values"].get(n) for n in BASIS}
                    for s, p in audit["support"]["periods"].items()
                }
                if view
                else {},
                gaps=missing,
                requests=requests,
                price_tier=(row.get("price") or {}).get("tier"),
            )
        )
    ordinary = [c for c in cases if not c["request"]["excluded"]]
    require(len(ordinary) == len(verified) == core["denominator"], "denominator")
    return dict(
        schema="recovery-matrix-1",
        run=report["run"],
        plan=run["plan"],
        requested=len(cases),
        ordinary=len(ordinary),
        first_stops=dict(Counter(c["first_stop"] or "priced" for c in cases)),
        cases=cases,
        ranking=rank([c for c in ordinary if c["first_stop"]]),
        statement_opportunities=statement_opportunities(ordinary),
        scope="Unresolved review work, not approval. Positions are one-based. Isolated means no other recorded task, not assured recovery. Request cost counts known missing URLs once. Untested stages and missing operands are unknown. Nonzero differences can reflect timing, scope or precision.",
    )


def statement_opportunities(rows):
    """Exact missing-field bundles on dates with all five fiscal periods."""
    grouped = defaultdict(list)
    for row in rows:
        audit = row["statements"]
        if not audit or set(audit["fields"]) != set(PERIODS):
            continue
        for section in audit["summary"]:
            missing = tuple(
                sorted(
                    {
                        name
                        for p in audit["fields"].values()
                        for name, state in p[section].items()
                        if state != "verified"
                    }
                )
            )
            if missing:
                grouped[section, missing].append(row)
    ranked = []
    for (section, missing), affected in grouped.items():
        ranked.append(
            dict(
                statement=section,
                fields=missing,
                positions=[x["position"] for x in affected],
                possible_dates=len(affected),
                known_request_cost=len({k for x in affected for k in x["requests"]}),
                other_tasks=sorted(
                    {
                        g["task"]
                        for x in affected
                        for g in x["gaps"]
                        if g["task"] not in {"field " + f for f in missing}
                    }
                ),
            )
        )
    return sorted(
        ranked,
        key=lambda x: (
            -x["possible_dates"],
            len(x["fields"]),
            x["known_request_cost"],
            x["statement"],
        ),
    )
