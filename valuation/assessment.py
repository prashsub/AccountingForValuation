"""Versioned, opt-in annual research boundary. Local storage is a private trust domain."""

import re
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from decimal import Context, Decimal, localcontext
from uuid import uuid4
from zoneinfo import ZoneInfo

from .case import calculate, require
from .decisions import day
from .history import digest, encode, revision
from .model import numbers
from .observations import amount, instant
from .report import h, table
from .review import parse
from .screen import quotes_for

VERSION = "assessment-2"
POLICY = "annual-flat-1"
METHODS = ("residual-1", "fcff-1")
REASONS = {
    "claim": "Confirm a single common claim, share roll and EPS counts.",
    "provider": "Check local source availability and retry.",
    "missing_close": "Supply a raw USD close for this session.",
    "invalid_close": "Check the quote date, currency, provider and claim.",
    "restricted_price": "Price and price-derived measures are restricted.",
    "restricted_metrics": "This view has no permission to display the estimates.",
    "missing": "Supply the missing statement observations.",
    "inapplicable": "Review nonapplicable fields before using the common model.",
    "conflict": "Resolve conflicting facts or filing versions.",
    "context": "Verify scope, units, dimensions and reporting periods.",
    "equity": "Reconcile the equity roll and signed movements.",
    "financing": "Reconcile operating assets, financial obligations and equity.",
    "lease": "Verify the lease interest already included in operating costs.",
    "stale": "Provide a more recent annual filing.",
    "unsupported": "Review business mix and competing claims before valuation.",
    "unavailable": "No eligible annual filing. Check the symbol and cutoff.",
    "forecast": "Review the forecast, tax and capital assumptions.",
    "decision": "Verify the adjustment target, chronology and tax basis.",
}


@dataclass(frozen=True)
class Request:
    symbol: str
    issuer: str
    claim: str | None
    cutoff: str
    period: str | None
    available: str | None
    accession: str | None
    observed: str
    snapshot: str
    economics: dict | None = None
    quote: dict | None = None
    reason: str | None = None
    synthetic: bool = False
    audit: dict | None = None
    decisions: tuple[str, ...] = ()
    price_allowed: bool | None = None
    metrics_allowed: bool | None = None
    share_basis: str = "raw"
    security_id: str | None = None
    evidence_id: str | None = None
    split: str = "1"
    known_at: str | None = None


def continuity(req, previous, root):
    """Check the pinned request even for a caller-supplied predecessor."""
    old = load(root, "requests", previous["request_id"])
    if not (
        req.issuer
        and req.issuer == old["issuer"]
        and req.claim == old["claim"] == "common"
        and req.share_basis
        and req.share_basis == old.get("share_basis", "raw")
        and req.security_id == old.get("security_id")
        and (
            req.split == "1" if req.period != old["period"] else req.split == old.get("split", "1")
        )
        and req.cutoff >= old["cutoff"]
        and req.known_at == old.get("known_at")
        and req.synthetic is old["synthetic"]
        and req.metrics_allowed is old["metrics_allowed"]
        and req.price_allowed is old["price_allowed"]
    ):
        return False
    return bool(
        req.symbol == old["symbol"]
        or req.security_id
        or (
            req.accession
            and req.accession == old["accession"]
            and req.evidence_id
            and req.evidence_id == old.get("evidence_id")
        )
    )


def number(x):
    if x is None:
        return None
    numbers(x)
    return amount(Decimal(str(x)))


def store(root, kind, data):
    uid = digest(data)
    path = root / kind / (uid + ".json")
    path.parent.mkdir(exist_ok=True, parents=True)
    if path.exists():
        require(
            parse(path.read_text(encoding="utf8")) == parse(encode(data)),
            "immutable content changed",
        )
    else:
        with path.open("x", encoding="utf8") as f:
            f.write(encode(data))
    return uid


def load(root, kind, uid):
    require(isinstance(uid, str) and re.fullmatch("[0-9a-f]{64}", uid), "invalid local identifier")
    data = parse((root / kind / (uid + ".json")).read_text(encoding="utf8"))
    require(digest(data) == uid, "changed local record")
    return data


FIELDS = set(
    """schema request_id symbol cutoff timezone currency unit scale financial_unit period available filing
synthetic status reason recovery forward_id methods policy value premium price price_date basis implied_nopat
grid assumptions prior change judgment_count as_of""".split()
)


def decode(text):
    obj = parse(text)
    if not isinstance(obj, dict) or obj.get("schema") not in (VERSION, "assessment-1"):
        raise ValueError("unsupported assessment version")
    fields = FIELDS
    if obj["schema"] == VERSION:
        fields = fields | {"attribution"}
        bridge = obj.get("attribution", {})
        categories = {"filing", "judgment", "assumptions", "timing"}
        require(
            set(bridge) == {"drivers", "effects", "remainder"}
            and set(bridge["drivers"]) <= categories | {"technical", "quote"}
            and set(bridge["effects"]) <= categories,
            "invalid attribution",
        )
    uid = obj.pop("id", None)
    require(
        set(obj) in (fields, fields | {"judgments"})
        and all(
            set(x) == {"recorded", "effective", "effect", "replaces"}
            for x in obj.get("judgments", [])
        )
        and set(obj["methods"]) == set(METHODS)
        and set(obj["change"]) == {"driver", "value", "price"}
        and all(set(r) == {"rate", "value", "cash_value", "nopat"} for r in obj["grid"])
        and set(obj["assumptions"])
        <= set("tax rate profit adjustment capital shares days cash debt basic diluted".split()),
        "invalid assessment fields",
    )
    require(uid == digest(obj), "assessment integrity failure")
    return dict(obj, id=uid)


def read(root, uid):
    return decode(encode(dict(load(root, "views", uid), id=uid)))


def forecast(req, root, trace):
    e = req.economics
    r = e["rate"]
    numbers(
        *[e[k] for k in ("profit", "tax", "capital", "cash", "debt", "adjustment", "days", "rate")]
    )
    require(0.02 < r < 1 and 0 <= e["tax"] < 1 and 0 <= e["days"] < 365, "forecast")
    require(e["days"] == (day(req.cutoff) - day(req.period)).days, "forecast")
    key = digest(
        [
            POLICY,
            METHODS,
            revision(),
            req.issuer,
            req.claim,
            req.share_basis,
            req.synthetic,
            req.evidence_id or req.snapshot,
            req.decisions,
            e,
        ]
    )
    path = root / "forward" / (key + ".json")
    if path.exists():
        cache = load(root, "calculations", path.read_text(encoding="ascii"))
        require(cache["key"] == key, "mismatched calculation")
        return key, cache["runs"]
    trace.append("forecast")
    runs = [calculate(e, req.issuer, req.period, x) for x in (r - 0.02, r, r + 0.02)]
    ref = store(root, "calculations", dict(key=key, runs=runs))
    path.parent.mkdir(exist_ok=True, parents=True)
    with path.open("x", encoding="ascii") as out:
        out.write(ref)
    return key, runs


def attribute(req, previous, current, price, value, root, code):
    """Sequential bridge at the current method. Interactions accrue to later steps."""
    delta = {"value": None, "price": None, "driver": None}
    detail = {"drivers": [], "effects": {}, "remainder": None}
    if not previous or value is None or previous["value"] is None:
        return delta, detail
    old = load(root, "requests", previous["request_id"])
    prior = previous["assumptions"]
    drivers = detail["drivers"]
    with localcontext(Context(prec=64)):
        movement = Decimal(str(value)) - Decimal(previous["value"])
        delta["value"] = amount(movement)
        if price is not None and previous["price"] is not None:
            delta["price"] = amount(Decimal(str(price)) - Decimal(previous["price"]))

        def reference(a):
            # Flat enterprise perpetuity, carried to the comparison date.
            d = {k: Decimal(v) for k, v in a.items()}
            r = d["rate"]
            return (
                (d["profit"] + d["adjustment"]) * (1 - d["tax"]) / r * (1 + r) ** (d["days"] / 365)
                - d["debt"]
                + d["cash"]
            ) / d["shares"]

        state = prior.copy()
        residual = movement
        for label, keys, flag in [
            (
                "filing",
                ("profit", "capital", "cash", "debt", "basic", "diluted", "shares"),
                req.accession != old["accession"] or req.period != old["period"],
            ),
            ("judgment", ("adjustment",), list(req.decisions) != old["decisions"]),
            ("assumptions", ("tax", "rate"), False),
            ("timing", ("days",), False),
        ]:
            if flag or any(prior[k] != current[k] for k in keys):
                drivers.append(label)
                before = reference(state)
                state.update({k: current[k] for k in keys})
                effect = round(reference(state) - before, 14)
                detail["effects"][label] = amount(effect)
                residual -= effect
        detail["remainder"] = amount(residual)
    if delta["price"] not in (None, "0") or (price is None) != (previous["price"] is None):
        drivers.append("quote")
    if (
        code != old["code"]
        or req.symbol != old["symbol"]
        or (req.snapshot != old["snapshot"] and "filing" not in drivers)
    ):
        drivers.append("technical")
    delta["driver"] = drivers[0] if drivers else "unchanged"
    return delta, detail


def recovery(req, reason):
    base = REASONS.get(reason)
    if reason not in ("claim", "conflict", "financing", "missing", "context"):
        return base
    audit = (req.audit or {}).get("source", {}).get("normalization")
    if not isinstance(audit, dict) or audit.get("version") != "annual-inventory-1":
        return base
    # No provider text, private references, amounts or unvalidated field names.
    messages = {
        "common_income": "Common earnings differ from net income.",
        "note_less_declared": "Dividend disclosures disagree.",
        "payable": "Verify the distribution liability.",
        "lease_inside": "Inside lease interest needs a verified allocation path.",
        "lease_outside": "Outside lease interest needs a verified allocation path.",
        "assets": "Check consolidated assets at closing.",
        "liabilities": "Check consolidated liabilities at closing.",
        "total_equity": "Verify total equity including other owners.",
        "book": "Check closing parent equity.",
        "opening": "Check opening parent equity.",
        "cash": "Locate closing cash and equivalents.",
        "investments": "Verify short-term investments.",
        "current": "Verify current long-term debt.",
        "debt": "Verify noncurrent long-term debt.",
        "net": "Reconcile profit attributable to the parent.",
        "operating": "Locate annual operating profit.",
        "pretax": "Check annual pretax earnings scope.",
        "tax": "Verify the annual tax expense.",
        "comprehensive": "Reconcile comprehensive income.",
        "basic": "Locate basic weighted average shares.",
        "diluted": "Locate diluted weighted average shares.",
        "opening_shares": "Verify opening outstanding shares.",
        "issued_shares": "Verify gross shares issued or released.",
        "repurchased_shares": "Verify gross shares repurchased.",
        "oci": "Check other comprehensive income.",
        "issues": "Reconcile issuance amounts in equity.",
        "dividends": "Locate declared common dividends in equity.",
        "buybacks": "Verify reductions in equity from buybacks.",
        "direct": "Verify other direct equity movements.",
        "lease": "Verify the lease interest total.",
        "split": "Check split history through the cutoff.",
        "scope_review": "Review operating scope and security rights.",
        "minority": "Verify noncontrolling interests.",
        "preferred": "Verify any senior equity claim.",
        "income": "Check the basic earnings numerator.",
        "shares": "Reconcile closing shares with issued less treasury.",
        "reported_counts": "Reconcile gross share movements.",
        "reported_equity": "Check signed changes in equity.",
    }
    issues, missing = audit.get("issues"), audit.get("missing")
    if not isinstance(issues, dict) or not isinstance(missing, list):
        return base
    flags = set(issues) | {k for k in missing if isinstance(k, str)}
    if "payable" in issues:
        messages["payable"] = "Annual policy excludes outstanding distributions."
    if "minority" in issues:
        messages["minority"] = "Annual policy excludes a nonzero noncontrolling interest."
    if "preferred" in issues:
        messages["preferred"] = "Annual policy excludes a senior equity claim."
    if "common_income" in flags:
        messages["common_income"] += " Annual policy requires a single common claim."
    if reason == "context":
        base += " Recheck the staged source, security, review dates and split evidence."
    return " ".join([base] + [v for k, v in messages.items() if k in flags])


def evaluate(req, root, *, previous=None, trace=None):
    """Evaluate one resolved snapshot, returning only the allowed display fields."""
    if trace is None:
        trace = []
    require(re.fullmatch("[A-Z][A-Z0-9.-]{0,14}", req.symbol), "invalid symbol")
    require(type(req.synthetic) is bool, "invalid synthetic flag")
    day(req.cutoff)
    if req.known_at and req.economics:
        require(instant(req.observed) <= instant(req.known_at), "receipt after knowledge limit")
    instant(req.observed)
    require(req.reason is None or req.reason in REASONS, "unknown reason")
    for dt in [req.period, req.available]:
        if dt is not None:
            require(day(dt) <= day(req.cutoff), "future filing")
    if previous is not None:
        previous = read(root, previous)
        require(
            continuity(req, previous, root),
            "invalid comparison",
        )
    pins = asdict(req)
    for name in ("audit", "observed"):
        pins.pop(name)
    pins.update(
        code=revision(),
        policy=POLICY,
        methods=METHODS,
        timezone="America/New_York",
        currency="USD",
        units="USD millions, shares millions",
        prior=previous["id"] if previous else None,
    )
    request_id = store(root, "requests", pins)
    reason = req.reason
    if not reason and req.claim != "common":
        reason = "claim"
    if not reason and not req.economics:
        reason = "missing"

    def permitted(flag):
        return flag is True or (flag is None and req.synthetic is True)

    if not permitted(req.metrics_allowed) and not reason:
        reason = "restricted_metrics"
    value = price = implied = premium = fid = None
    grid = []
    assumptions = {}
    status = "failed" if reason == "provider" else "withheld"
    if not reason:
        try:
            require(
                req.period and req.available and req.snapshot and req.issuer, "incomplete request"
            )
            fid, runs = forecast(req, root, trace)
        except (ValueError, TypeError, KeyError, ArithmeticError):
            reason = "forecast"
        else:
            e = req.economics
            for row, _ in runs:
                grid.append({k: number(row[k]) for k in ("rate", "value", "cash_value", "nopat")})
            value = runs[1][0]["value"]
            assumptions = {
                k: number(e[k])
                for k in (
                    "tax",
                    "rate",
                    "profit",
                    "adjustment",
                    "capital",
                    "shares",
                    "days",
                    "cash",
                    "debt",
                    "basic",
                    "diluted",
                )
            }
            status = "forward"
            if not permitted(req.price_allowed):
                reason = "restricted_price"
            elif not req.quote:
                reason = "missing_close"
            else:
                try:
                    require(
                        req.quote.get("share_basis", "raw") == req.share_basis
                        and req.quote.get("issuer", req.issuer) == req.issuer
                        and req.quote.get("claim", req.claim) == req.claim,
                        "claim",
                    )
                    if req.known_at:
                        require(
                            instant(req.quote["observed"]) <= instant(req.known_at), "future quote"
                        )
                    q = quotes_for([req.quote], req.symbol, day(req.cutoff))
                    require(q["date"] == req.cutoff, "stale")
                except (ValueError, TypeError, KeyError):
                    reason = "invalid_close"
                else:
                    price = q["close"]
                    premium = price - value
                    implied = (
                        (price * e["shares"] + e["debt"] - e["cash"])
                        * e["rate"]
                        / (1 + e["rate"]) ** (e["days"] / 365)
                    )
                    status = "priced"
                    trace.append("comparison")
    judgments = []
    if grid and req.decisions:
        records = {digest(x): x for x in (req.audit or {}).get("decisions", [])}
        if records:
            for i, uid in enumerate(req.decisions):
                row = records[uid]
                judgments.append(
                    dict(
                        recorded=day(row["recorded"]).isoformat(),
                        effective=day(row["effective"]).isoformat(),
                        effect=amount(Decimal(str(row["pretax_millions"]))),
                        replaces=i or None,
                    )
                )
    delta, attribution = attribute(req, previous, assumptions, price, value, root, pins["code"])
    view = dict(
        schema=VERSION,
        request_id=request_id,
        symbol=req.symbol,
        cutoff=req.cutoff,
        as_of=datetime.combine(
            day(req.cutoff), datetime.min.time(), tzinfo=ZoneInfo("America/New_York")
        )
        .replace(hour=23, minute=59, second=59)
        .isoformat(),
        timezone=pins["timezone"],
        currency="USD",
        unit="USD per ending share",
        scale="1",
        financial_unit="USD millions",
        period=req.period,
        available=req.available,
        filing=req.accession if re.fullmatch(r"\d{10}-\d{2}-\d{6}", req.accession or "") else None,
        synthetic=req.synthetic,
        status=status,
        reason=reason,
        recovery=recovery(req, reason),
        forward_id=fid,
        methods={k: bool(grid) for k in METHODS},
        policy=POLICY,
        value=number(value),
        premium=number(premium),
        price=number(price),
        price_date=req.cutoff if price is not None else None,
        basis="raw" if price is not None else None,
        implied_nopat=number(implied),
        grid=grid,
        assumptions=assumptions,
        prior=pins["prior"],
        change=delta,
        attribution=attribution,
        judgments=judgments,
        judgment_count=len(req.decisions) if grid else None,
    )
    uid = store(root, "views", view)
    store(
        root,
        "attempts",
        dict(
            attempt=uuid4().hex,
            request_id=request_id,
            view=uid,
            observed=req.observed,
            at=datetime.now(UTC).isoformat(),
            status=status,
            trace=trace,
            audit=req.audit,
        ),
    )
    return dict(view, id=uid)


def render(view):
    v = decode(encode(view))
    return (
        f"<article><h2>{h(v['symbol'])} · {h(v['status'])}</h2><p>{h(v['id'])}</p>"
        + f"<p>{h(v['cutoff'])} · {h(v['unit'])}</p><p>{h(v['reason'] or '')} {h(v['recovery'] or '')}</p>"
        + table(
            ["Estimate", "Close", "Premium"],
            [[v[k] if v[k] is not None else "Unavailable" for k in ("value", "price", "premium")]],
        )
        + "</article>"
    )
