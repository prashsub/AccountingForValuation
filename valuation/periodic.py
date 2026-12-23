"""Two-date synthetic comparison. Render only the stored numbers."""

from .history import digest, encode
from .report import h, money, pct, table
from .review import atomic, parse
from .watchlist import refresh


def staged_cases(base, period):
    for issuer, overrides in period["cases"].items():
        item = dict(base | overrides, issuer=issuer)
        price = item.pop("price")
        if price is not None:
            item["quote"] = dict(
                security=issuer,
                date=period["date"],
                currency="USD",
                basis="raw",
                provider="Synthetic",
                close=price,
            )
        yield item


def compare_dates(document):
    if document["schema"] != 1 or document["synthetic"] is not True:
        raise ValueError("expected original synthetic comparison v1")
    first, last = document["periods"]
    if first["date"] >= last["date"]:
        raise ValueError("require two increasing dates")
    batches = []
    for period in (first, last):
        batches.append(
            refresh(
                staged_cases(document["base"], period),
                period["date"],
                prior=batches[0] if batches else None,
                cushion=period["cushion"],
            )
        )
    a, b = [batch["rows"] for batch in batches]

    def incomplete(key):
        row = b.get(key, {})
        return "policy" not in row or row["methods"]["fcff"] is None

    order = sorted(set(a) | set(b), key=lambda k: (incomplete(k), k))
    changes = {}
    for issuer in order:
        old, new = a.get(issuer, {}), b.get(issuer, {})
        delta = dict(value=None, quote=None)
        if "values" in old and "values" in new:
            delta["value"] = (
                new["values"]["projection"]["value"] - old["values"]["projection"]["value"]
            )
        if "quote" in old and "quote" in new:
            delta["quote"] = new["quote"]["close"] - old["quote"]["close"]
        changes[issuer] = delta
    data = dict(schema=1, batches=batches, order=order, changes=changes)
    return dict(data, id=digest(data))


def summary(row):
    if not row:
        return "Absent"
    if row["reason"]:
        return row["reason"]
    return row["status"] + " at threshold " + money(row["policy"]["review"])


def detail(batch, row):
    if not row:
        return "<p>Absent</p>"
    text = [
        f"<h3>{h(batch['date'])} · {h(summary(row))}</h3>",
        f"<small>Assessment {h(row['id'])}</small>",
    ]
    if "evidence" in row:
        e = row["evidence"]
        text.append(
            f"<p>Filing {h(e['filing'])} · ended {h(e['end'])} · filed {h(e['filed'])} · observed {h(row['observed'])}</p><small>Source {h(row['source_id'])}</small>"
        )
    if "quote" in row:
        text.append(
            f"<p>Raw close {money(row['quote']['close'])} · implied growth {pct(row.get('inverse', {}).get('growth'))}</p>"
        )
    if "methods" in row:
        m = row["methods"]
        text.append(
            f"<p>Operating residual {money(m['residual']['diluted_per_share'])} · FCFF {money((m['fcff'] or {}).get('diluted_per_share'))} · {h(m['status'])} {h(m.get('reason', ''))}</p>"
        )
        text.append(
            f"<p>Difference {money(m['difference'])} · tail effect {money(m['tail_effect'])} · unexplained {money(m['unexplained'])}</p><small>Operating forecast {h(m['forecast_id'])} · claim {h(m['claim_id'])}</small>"
        )
    if "values" in row:
        v = row["values"]
        text.append(
            f"<p>Flat reference {money(v['projection']['value'])} · range {money(v['low'])} to {money(v['high'])} · cushion {pct(batch['cushion'])}</p>"
        )
        text.append(
            "<details><summary>Rate and earnings sensitivities</summary>"
            + table(
                ["Rate", "Shock", "Flat", "Expiry"],
                [
                    (pct(x["rate"]), pct(x["shock"]), money(x["flat"]), money(x["expire"]))
                    for x in v["grid"]
                ],
            )
            + "</details>"
        )
    return "".join(text)


def render(report):
    if digest({k: v for k, v in report.items() if k != "id"}) != report["id"]:
        raise ValueError("report digest mismatch")
    first, last = report["batches"]
    html = [
        """<!doctype html><html lang="en"><meta charset="utf-8"><title>Watchlist comparison</title>
    <style>body{font:16px/1.55 system-ui;color:#142a37;margin:3% auto;padding:1rem;max-width:66rem}
    h2{border-top:2px solid #28776d;padding-top:1em}h3,summary{color:#146055}
    small{overflow-wrap:anywhere;color:#425765}table{border-collapse:collapse;width:100%}
    td,th{text-align:left;padding:.5rem;border-bottom:1px solid #ccd9da}.scroll{overflow:auto}</style>
    <h1>Watchlist comparison</h1><p>Synthetic · USD per common share · research only</p>""",
        f"<small>Comparison {h(report['id'])}</small>",
        "<p>Changes are endpoint differences. No causal allocation across dates. The threshold applies to the residual grid. A dash means unavailable.</p>",
    ]
    for issuer in report["order"]:
        delta = report["changes"][issuer]
        html.append(
            f"<h2>{h(issuer)}</h2><p>Price change {money(delta['quote'])} · reference change {money(delta['value'])}</p>"
        )
        for batch in (first, last):
            html.append(detail(batch, batch["rows"].get(issuer)))
    return "".join(html) + "</html>"


def publish(source, folder):
    report = compare_dates(parse(source.read_text(encoding="utf-8-sig")))
    page = render(report)
    folder.mkdir(exist_ok=True, parents=True)
    atomic(folder / "comparison.html", page)
    atomic(folder / "comparison.json", encode(report))
    print("Comparison", report["id"])
    for batch in report["batches"]:
        for name in report["order"]:
            row = batch["rows"].get(name)
            print(batch["date"], name, summary(row), row["id"] if row else "")
