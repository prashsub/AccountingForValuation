# Databricks notebook source
# MAGIC %md
# MAGIC # AFV Free Edition checks
# MAGIC Run one section at a time in your personal Free Edition workspace only.
# MAGIC The first cell only defines checks. No credentials or account information in outputs.
# MAGIC Leave the bulk switch off until the single-company request passes.
# COMMAND ----------
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from zipfile import ZipFile

SPEC = None  # populated by the local builder
results = {}


def expect(ok, message):
    if not ok:
        raise ValueError(message)


def check(name, function):
    try:
        value = function()
        result = ("pass", value)
    except urllib.error.HTTPError as error:
        result = ("failed", "HTTP " + str(error.code))
    except urllib.error.URLError as error:
        result = ("failed", type(error.reason).__name__)
    except Exception as error:
        result = ("failed", type(error).__name__)
    results[name] = result
    print(name, *result)
    return result[0] == "pass"


class Direct(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def download(url, identity, path, limit):
    request = urllib.request.Request(url, headers={"User-Agent": identity, "Accept-Encoding": "identity"})
    get = urllib.request.build_opener(Direct()).open
    with get(request, timeout=180) as response:
        expect(response.status == 200 and response.geturl() == url, "unexpected endpoint")
        size = int(response.headers.get("Content-Length", -1))
        expect(size == -1 or 0 < size <= limit, "invalid length")
        with path.open("xb") as out:
            while block := response.read(1024 ** 2):
                expect(out.tell() + len(block) <= limit, "oversized source")
                out.write(block)
            expect(out.tell() and size in (-1, out.tell()), "incomplete transfer")


def sec_document(raw):
    doc = json.loads(raw)
    expect(int(doc["cik"]) == 320193 and doc["facts"]["us-gaap"], "wrong SEC member")


def probe(name, agent="AFV-research"):
    url = SPEC["urls"][name]
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "payload"
        if name == "SEC bulk":
            import shutil
            limit = 4096 * 1024 ** 2
            expect(shutil.disk_usage(tmp).free > limit + 512 * 1024 ** 2, "insufficient local space")
            download(url, agent, path, limit)
            with ZipFile(path) as archive:
                member = archive.getinfo("CIK0000320193.json")
                expect(member.file_size <= 128 * 1024 ** 2, "oversized member")
                sec_document(archive.read(member))
            return {"bytes": path.stat().st_size, "sample": "verified"}
        download(url, agent, path, 64 * 1024 ** 2)
        raw = path.read_bytes()
        if name == "SEC API":
            sec_document(raw)
        elif name == "GitHub":
            expect(b"prashsub/AccountingForValuation" in raw, "wrong repository")
        elif name == "Roster":
            blob = f"blob {len(raw)}\0".encode() + raw
            expect(hashlib.sha1(blob, usedforsecurity=False).hexdigest() == SPEC["blob"], "roster mismatch")
        elif name == "PyPI":
            expect(json.loads(raw)["info"]["name"] == "duckdb", "wrong package")
        else:
            raise ValueError("unknown check")
        return {"bytes": len(raw)}


def validated(root, name):
    path = root / name
    expect(hashlib.sha256(path.read_bytes()).hexdigest() == SPEC["hashes"][name], "transfer mismatch")
    return path


def wheel_test(root, staged):
    wheel = validated(root, SPEC["wheel"])
    fixture = validated(root, "periodic.json")
    with tempfile.TemporaryDirectory() as folder:
        install = [sys.executable, "-m", "pip", "install", "--disable-pip-version-check",
                   "--target", folder, str(wheel)]
        if not staged:
            install.extend(["--no-index", "--no-deps"])
        subprocess.run(install, timeout=240, check=True, capture_output=True)
        code = """import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from valuation import staging
if not Path(staging.__file__).resolve().is_relative_to(Path(sys.argv[1]).resolve()):
    raise RuntimeError("wrong installation")
for _ in range(2):
    uid = staging.stage(Path(sys.argv[2]), Path(sys.argv[3]))
    if uid != sys.argv[4]:
        raise RuntimeError("parity mismatch")
print(uid)
"""
        run = subprocess.run([sys.executable, "-c", code, folder, str(fixture),
                              str(root / "results" if staged else Path(folder) / "stage"), SPEC["id"]],
                             timeout=120, check=True, capture_output=True, text=True)
        expect(run.stdout.strip() == SPEC["id"], "incorrect comparison")
    return SPEC["id"]


def names(catalog):
    expect(re.fullmatch("[a-zA-Z_][a-zA-Z_0-9-]*", catalog) and
           catalog.lower() not in {"hive_metastore", "samples", "system"}, "select a writable UC catalog")
    name = "afv_check_" + SPEC["run"]
    return f"`{catalog}`.{name}", Path("/Volumes") / catalog / name / "incoming"


def setup():
    spark.sql(f"CREATE SCHEMA {schema}")
    spark.sql(f"CREATE VOLUME {schema}.incoming")
    return str(volume)


def verify_upload():
    for name in SPEC["hashes"]:
        validated(volume, name)
    return len(SPEC["hashes"])


def load_delta():
    path = validated(volume, "cases.parquet")
    frame = spark.read.parquet(str(path))
    frame.write.format("delta").mode("errorifexists").saveAsTable(f"{schema}.cases")
    table = spark.table(f"{schema}.cases")
    expect(sorted([list(r) for r in table.orderBy("as_of", "issuer").collect()]) == SPEC["rows"],
           "Delta records differ")
    expect(spark.sql(f"DESCRIBE DETAIL {schema}.cases").first()["format"] == "delta", "wrong format")
    return table.count()


def metrics():
    spark.sql(f"""CREATE VIEW {schema}.review_metrics WITH METRICS LANGUAGE YAML AS $$
version: 1.1
source: '{schema}.cases'
dimensions:
  - name: reporting_date
    expr: as_of
measures:
  - name: withheld_count
    expr: "SUM(CASE WHEN status = 'withheld' THEN 1 ELSE 0 END)"
$$""")
    rows = spark.sql(f"""SELECT reporting_date, MEASURE(withheld_count)
                         FROM {schema}.review_metrics GROUP BY reporting_date ORDER BY reporting_date""")
    answer = [list(row) for row in rows.collect()]
    expect(answer == SPEC["expected"], "metric mismatch")
    return answer

# COMMAND ----------
# MAGIC %md
# MAGIC ## Internet access
# MAGIC Each check is independent. A failed website does not invalidate the upload test.
# COMMAND ----------
for source in ["GitHub", "Roster", "PyPI"]:
    check(source, lambda: probe(source))
# COMMAND ----------
dbutils.widgets.text("sec_agent", "", "Public project and role mailbox for SEC requests")
dbutils.widgets.dropdown("full_archive", "no", ["no", "yes"])
# COMMAND ----------
def sec_tests():
    agent = dbutils.widgets.get("sec_agent").strip()
    if not re.fullmatch(r"[ -~]+ [^\s@]+@[^\s@]+\.[^\s@]+", agent):
        print("SEC checks pending a declared public contact")
        return
    if check("SEC API", lambda: probe("SEC API", agent)) and dbutils.widgets.get("full_archive") == "yes":
        time.sleep(1)
        check("SEC bulk", lambda: probe("SEC bulk", agent))


sec_tests()
# COMMAND ----------
# MAGIC %md
# MAGIC ## Scratch objects
# MAGIC Confirm the active catalog is in Free Edition. Run this creation cell once.
# COMMAND ----------
schema, volume = names(spark.sql("SELECT current_catalog()").first()[0])
check("Unity Catalog", setup)
# COMMAND ----------
# MAGIC %md
# MAGIC Upload only the three files in the generated incoming directory to the printed volume.
# MAGIC Run the next cell after upload. The package check uses pip, runs the installed AFV
# MAGIC comparison twice and validates its full content ID. Other tests can proceed independently.
# COMMAND ----------
check("Upload", verify_upload)
check("AFV package", lambda: wheel_test(volume, True))
if check("Delta", load_delta):
    check("Metric view", metrics)
print(json.dumps(results, sort_keys=True))
# COMMAND ----------
# MAGIC %md
# MAGIC ## Genie and Unity Ontology
# MAGIC Ask a Genie Agent using only the cases table to count rows where status was withheld
# MAGIC on each reporting date. Check the SQL and both results against the metric.
# MAGIC In Discover, test creation of a draft domain for this schema. Leave it unpublished.
# MAGIC Verify workstation authentication independently. Record and remove only the trial assets.
