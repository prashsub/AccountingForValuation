"""Private, versioned comparison of already verified forecasts and resolved closes."""

from decimal import Decimal as D

from .history import digest
from .observations import amount, exact_amounts
from .purchase import UNKNOWN, evaluate, transition
from .report import h

STYLE = """
.decision{border:1px solid #b4d2c9;border-radius:12px;background:#f0f8f6;padding:16px;margin:.5em 0 1em}
.decision .badge{display:inline-block;font-weight:750;letter-spacing:.04em;padding:.25em .7em;border-radius:6px;background:#d8e4e2}
.decision .pass{background:#13664b;color:white}.decision .miss{background:#843c1f;color:white}
.grid{display:grid;gap:8px;grid-template-columns:repeat(4,minmax(0,1fr));margin:1em 0}
.grid>div{font-size:13px;padding:.7em;background:#fff;border-radius:7px}
.grid strong{display:block;font-size:clamp(17px,3vw,26px);font-variant-numeric:tabular-nums}
.grid span{display:block;color:#42605e}
@media(max-width:680px){.grid{grid-template-columns:repeat(2,minmax(0,1fr))}.decision{padding:10px}}
"""


def assess(rows, observations, margin, trial=False):
    """Pure repricing of trusted rows after the caller rechecks data permissions."""
    if trial and margin is not None:
        raise ValueError("Select the demonstration or a personal margin.")
    output = []
    previous = {}
    for original in rows:
        row = {
            k: v
            for k, v in original.items()
            if k
            not in (
                "change",
                "screen",
                "reverse",
                "assessment",
                "price_gap",
                "persistence",
                "residual_growth",
            )
        }
        key = row["symbol"], row["cutoff"]
        question, quote = observations.get(key, (None, None))

        study = row.get("intrinsic") or {}
        model = study.get("model") if study.get("status") == "conditional" else None
        r = evaluate(model, quote, "0.20" if trial else margin, trial=trial)
        row["reverse"] = (
            question
            if (
                quote
                and quote.get("permitted") is True
                and quote.get("available") is True
                and (not model or "price" in r)
            )
            else None
        )
        if not model:
            r["reason"] = (
                row.get("forecast_gap")
                or study.get("recovery")
                or row.get("reason")
                or (
                    "Verify interim events through the decision date. A retrospective balance cannot support a comparison."
                    if study
                    else r["reason"]
                )
            )
        row["screen"] = r
        if "forward" in r:
            row["assessment"] = digest(r)
            security = r["security"]
            prior = previous.get(security)
            if (
                prior
                and prior["screen"]["session"] < r["session"]
                and all(prior["screen"][k] == r[k] for k in ("claim", "currency", "basis", "split"))
            ):
                old = prior["intrinsic"]["forward"]
                new = study["forward"]
                row["change"] = dict(
                    previous=prior["assessment"],
                    since=prior["cutoff"],
                    bridge=transition(prior["screen"], r),
                    elections=[x["policy"]["investment"] for x in (old, new)],
                    trailing=[x["inputs"]["trailing"] for x in (old, new)],
                    books=[x["inputs"]["book"] for x in (old, new)],
                    increments=[x["paths"]["base"]["increment"] for x in (old, new)],
                )
                if study.get("reversal") and row["change"]["elections"] == ["retain", "strip"]:
                    with exact_amounts():
                        retained = D(study["reversal"]["base"])
                        row["change"]["attribution"] = dict(
                            judgment=amount(D(r["base"]) - retained),
                            evidence_and_forecast=amount(retained - D(prior["screen"]["base"])),
                        )
            if "analysis" in row:
                from .common_attribution import comparison

                gap = comparison(r, prior["screen"] if "change" in row else None)
                if gap:
                    row["price_gap"] = gap
            if "challenge" in row:
                from .challenge import question as implied

                solution = implied(row["challenge"], r)
                if solution:
                    row["persistence"] = solution
            if "finite" in row and "gap" not in row["finite"]:
                from .residual_growth import question as growth_question

                growth = growth_question(row["finite"], r)
                if growth:
                    row["residual_growth"] = growth
            previous[security] = row
        output.append(row)
    return output


def counts(rows):
    return dict(
        history=sum(bool(x.get("history")) for x in rows),
        references=sum(bool(x.get("reference")) for x in rows),
        required=sum(bool(x.get("reverse")) for x in rows),
        forecasts=sum("forward" in x["screen"] for x in rows),
        comparisons=sum("close" in x["screen"] for x in rows),
        screens=sum(x["screen"]["outcome"] != UNKNOWN for x in rows),
        operating=sum(x.get("operating") == "supported" for x in rows),
    )


def summary(c):
    return (
        f"{c['history']} historical presentations · {c['references']} conditional references · {c['required']} price hurdles · "
        f"{c['forecasts']} conditional forecasts · {c['comparisons']} permitted comparisons · {c['screens']} completed screens · {c['operating']} legacy operating results"
    )


def explain(row):
    r = row["screen"]
    if r["policy"] == "test":
        yield "Demonstration only · 20% margin on downside. No personal threshold or trade instruction."
    elif r["margin"] is not None:
        yield f"Personal margin on downside · {D(r['margin']):.2%}."
    else:
        yield "Personal margin unset or invalid."
    if "close" in r:
        yield f"Close {r['relative']} base and {r['range']} the scenario range. Signed discount to base {D(r['discount']):+.2%} (negative means a premium). Potential price return to base {D(r['upside_to_base']):+.2%} of cost, before distributions."
        allowed = f"{D(r['largest_margin']):.2%}" if r["largest_margin"] is not None else "none"
        yield f"Cushion against downside {D(r['cushion']):+.2%}. Largest nonnegative margin supported by this close · {allowed}."
    if "distance" in r:
        yield f"Ceiling less close ${D(r['distance']):+,.2f}. At this close, downside needs to reach approximately ${D(r['minimum_low']):,.2f}. The comparison uses the unrounded ceiling."
    if "analysis" in row:
        from .common_attribution import lines

        yield from lines(row)
    if "challenge" in row:
        from .challenge import lines as challenge_lines

        yield from challenge_lines(row)
    if "finite" in row:
        from .residual_growth import lines as growth_lines

        yield from growth_lines(row)
    reverse = row["intrinsic"].get("reversal")
    if reverse:
        yield f"Reinstating the investment effect at this date gives a ${D(reverse['base']):,.2f} base. This sensitivity does not set the purchase limit."
    if "reason" in r:
        yield r["reason"]
    if "change" in row:
        c = row["change"]
        b = c["bridge"]
        yield f"Since {c['since']} · changed groups · {', '.join(b['changed'])}. Base change ${D(b['base']):+,.2f}. This includes updated evidence and judgments."
        yield "Evidence and assumptions, earlier to later · " + " / ".join(
            f"Interim book {D(book) / 1000000000:.3f} billion, trailing {D(net) / 1000000000:.3f} billion, {choice} investment effects, incremental return {D(rate):.2%}"
            for book, net, choice, rate in zip(
                c["books"], c["trailing"], c["elections"], c["increments"], strict=True
            )
        )
        if "attribution" in c:
            a = c["attribution"]
            yield f"At the earlier investment election, changes in evidence and forecast together move base by ${D(a['evidence_and_forecast']):+,.2f}. Removing the later net investment effect then changes it by ${D(a['judgment']):+,.2f}. This bridge depends on order."
        if "distance" in b:
            yield f"Change in ceiling less close ${D(b['distance']):+,.2f} · downside effect ${D(b['value_effect']):+,.2f}, margin effect ${D(b['policy_effect']):+,.2f}, price effect ${D(b['price_effect']):+,.2f}. Rounded independently."


def render(row):
    r = row["screen"]

    def money(k):
        return f"${D(r[k]):,.2f}" if k in r else "Unavailable"

    css = {"GO": "pass", "NO-GO": "miss"}.get(r["outcome"], "")
    tiles = (
        ("Intrinsic base", money("base"), "USD per common share"),
        ("Market close", money("close"), r["session"]),
        ("Downside", money("downside"), "Upside " + money("upside")),
        (
            "Maximum entry",
            money("whole_cent") if "whole_cent" in r else "Unset",
            "Whole cents, rounded down",
        ),
    )
    return (
        '<section class="decision"><h3>Intrinsic value and entry rule</h3>'
        + f'<span class="badge {css}">{h(r["outcome"])}</span>'
        + '<div class="grid">'
        + "".join(
            f"<div>{h(label)}<strong>{h(val)}</strong><span>{h(detail)}</span></div>"
            for label, val, detail in tiles
        )
        + "</div>"
        + "".join(f"<p>{h(x)}</p>" for x in explain(row))
        + "<details><summary>Assessment identity and exact limit</summary>"
        + f"<p>{h(row['assessment'])}</p><p>Forward · {h(r['forward'])}</p><p>Exact ceiling · {h(r.get('ceiling', 'unset'))}</p></details></section>"
    )
