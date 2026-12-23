"""Offline two-environment trial. See docs/PROVIDER-TRIAL.md for the private input contract."""

import json
import sys
from dataclasses import replace
from decimal import Decimal
from importlib.metadata import version
from pathlib import Path

TARGETS = {"us-gaap:Liabilities", "us-gaap:ProfitLoss"}
PAIR = {"0000716634-24-000025": "rdi-20240630x10q", "0000716634-25-000004": "rdi-20240630x10qa"}


def offline(event, args):
    # Windows asyncio may implement a local socket pair using a loopback connection.
    if (
        event == "socket.connect"
        and args[1][0] in ("127.0.0.1", "::1")
        and sys._getframe(1).f_code.co_name == "_fallback_socketpair"
    ):
        return
    if event in ("socket.connect", "socket.getaddrinfo", "subprocess.Popen", "os.system"):
        raise PermissionError("offline trial")


def extract(root):
    from edgar.documents.inline_xbrl_set import parse_inline_xbrl_set
    from edgar.xbrl.xbrl import XBRL

    if version("edgartools") != "6.7.0":
        raise ValueError("trial requires edgartools 6.7.0")
    views = {"inline": [], "instance": []}
    for acc, primary in PAIR.items():
        directory = root / acc
        path = directory / (primary + ".htm")
        doc = parse_inline_xbrl_set({path.name: path.read_text(encoding="utf8")})[path.name]
        for f in doc.xbrl_facts:
            if f.concept not in TARGETS:
                continue
            c = f.context
            views["inline"].append(
                dict(
                    accession=acc,
                    context=f.context_ref,
                    concept=f.concept,
                    entity=c["entity"],
                    start=c.get("start_date"),
                    end=c.get("instant", c.get("end_date")),
                    dimensions=c.get("dimensions", {}),
                    unit=f.unit,
                    value=str(f.value),
                    scale=int(f.scale),
                )
            )
        x = XBRL.from_files(
            instance_file=directory / (primary + "_htm.xml"),
            schema_file=directory / "rdi-20240630.xsd",
            **{
                kind + "_file": directory / f"rdi-20240630_{kind[:3]}.xml"
                for kind in ("presentation", "calculation", "definition", "label")
            },
        )
        for f in x.parser.facts.values():
            if f.element_id not in TARGETS:
                continue
            if f.namespace != "http://fasb.org/us-gaap/2024":
                raise ValueError("unexpected taxonomy")
            c = x.contexts[f.context_ref]
            p = c.period
            u = x.parser.units[f.unit_ref]
            views["instance"].append(
                dict(
                    accession=acc,
                    context=f.context_ref,
                    concept=f.element_id,
                    entity=c.entity["identifier"],
                    start=p.get("startDate"),
                    end=p.get("instant", p.get("endDate")),
                    dimensions=c.dimensions,
                    unit="USD" if u["type"] == "simple" and u["measure"] == "iso4217:USD" else None,
                    value=str(f.value),
                    scale=0,
                )
            )
    return views


def compare(rows, views):
    from valuation.filing_pair import audit_pair, require

    direct = audit_pair(rows)
    for kind, scale in (("inline", 3), ("instance", 0)):
        checked = []
        for r in rows:
            matches = [
                f
                for f in views[kind]
                if (f["accession"], f["concept"], f["context"])
                == (r.source.accession, "us-gaap:" + r.concept, r.context)
            ]
            require(matches, f"missing {kind} fact")
            for f in matches:
                # Both SDK paths already return scaled dollars.
                require(
                    (
                        f["entity"],
                        f["start"],
                        f["end"],
                        f["dimensions"],
                        f["unit"],
                        f["scale"],
                        Decimal(f["value"]),
                    )
                    == (r.issuer, r.start, r.end, dict(r.dimensions), r.unit, scale, r.value),
                    f"{kind} disagreement",
                )
            source = replace(r.source, provider="edgartools-6.7.0-" + kind)
            checked.append(replace(r, source=source, raw=Decimal(matches[0]["value"]), scale=0))
        require(audit_pair(checked) == direct, "selection disagreement")
    return direct


def main(mode, root, path):
    sys.addaudithook(offline)
    if mode == "extract":
        result = extract(Path(root))
        with Path(path).open("x", encoding="utf8") as out:
            json.dump(result, out)
    elif mode == "compare":
        from valuation.filing_pair import read_pair

        result = compare(read_pair(Path(root)), json.loads(Path(path).read_text(encoding="utf8")))
        if result["original"] != [485324000, -9536000, -22939000] or result["amended"] != [
            488789000,
            -13001000,
            -26404000,
        ]:
            raise ValueError("disagreement with independent statement checks")
        print(json.dumps(result))
    else:
        raise ValueError("expected extract or compare")


if __name__ == "__main__":
    main(*sys.argv[1:])
