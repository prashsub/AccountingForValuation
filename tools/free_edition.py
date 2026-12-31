"""Create a local Free Edition experiment. No workspace access or source downloads."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import shutil
import sys
import uuid
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
TEMPLATE = ROOT / "examples/serverless/free_edition.py"


def verify_wheel(wheel):
    with ZipFile(wheel) as archive:
        paths = archive.namelist()
        if len(paths) != len(set(paths)) or not wheel.name.startswith("accounting_for_valuation-"):
            raise ValueError("unexpected package")
        expected = {p.relative_to(ROOT).as_posix() for p in (ROOT / "valuation").glob("*.py")}
        if not expected <= set(paths):
            raise ValueError("missing modules")
        for name in paths:
            if name.startswith("valuation/"):
                if ".." in name or "\\" in name or archive.read(name) != (ROOT / name).read_bytes():
                    raise ValueError("different package sources")
            elif ".dist-info/" not in name or not name.startswith("accounting_for_valuation-"):
                raise ValueError("unexpected wheel member")


def build_kit(wheel, out):
    import duckdb
    from valuation.index_sources import ROSTER_BLOB, URLS
    from valuation.periodic import compare_dates

    verify_wheel(wheel)
    fixture = ROOT / "examples/periodic.json"
    result = compare_dates(json.loads(fixture.read_bytes()))
    rows = sorted([b["date"], key, row["status"], row.get("values", {}).get("projection", {}).get("value")]
                  for b in result["batches"] for key, row in b["rows"].items())
    counts = Counter(r[0] for r in rows if r[2] == "withheld")
    expected = [[date, counts[date]] for date in sorted({r[0] for r in rows})]
    out.mkdir(parents=True, exist_ok=False)
    inputs = out / "incoming"
    inputs.mkdir()
    for path in (fixture, wheel):
        shutil.copyfile(path, inputs / path.name)
    with duckdb.connect() as db:
        db.execute("CREATE TABLE cases(as_of VARCHAR, issuer VARCHAR, status VARCHAR, anchor_usd DOUBLE)")
        db.executemany("INSERT INTO cases VALUES (?,?,?,?)", rows)
        db.table("cases").to_parquet(str(inputs / "cases.parquet"))
    spec = dict(wheel=wheel.name, rows=rows, expected=expected, id=result["id"],
                run=uuid.uuid4().hex[:12], blob=ROSTER_BLOB,
                urls={"SEC API": "https://data.sec.gov/api/xbrl/companyfacts/CIK0000320193.json",
                      "SEC bulk": URLS["companyfacts.zip"], "Roster": URLS["constituents.csv"],
                      "GitHub": "https://github.com/prashsub/AccountingForValuation",
                      "PyPI": "https://pypi.org/pypi/duckdb/json"},
                hashes={p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in inputs.iterdir()})
    notebook = TEMPLATE.read_text(encoding="utf8").replace("SPEC = None", "SPEC = " + repr(spec), 1)
    compile(notebook, "AFV-Checks.py", "exec")
    (out / "AFV-Checks.py").write_text(notebook, encoding="utf8", newline="\n")
    (out / "expected.json").write_text(json.dumps(spec, indent=2), encoding="utf8")
    return spec


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheel", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    print(build_kit(args.wheel, args.out)["id"])
