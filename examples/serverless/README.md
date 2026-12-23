# Optional serverless packaging trial

**Local only.** The [bundle](databricks.yml) describes a single unscheduled wheel task using JSON-compatible YAML. Its location is separate from the checkout root. This configuration was checked structurally against the [bundle resource reference](https://docs.databricks.com/aws/en/dev-tools/bundles/resources) and [wheel task documentation](https://docs.databricks.com/aws/en/jobs/tasks/python-wheel). No workspace validation, upload, remote execution, entitlement, cost or parity claim is implied.

## Offline parity

After installing the distribution, run these commands from the checkout. Use a fresh folder.

```powershell
valuation compare --offline --config examples/periodic.json --out private/comparison
afv_stage --input examples/periodic.json --output private/staged
afv_stage --input examples/periodic.json --output private/staged
python -c "import json,pathlib; from valuation.staging import read; p=pathlib.Path('private'); a=json.loads((p/'comparison/comparison.json').read_text(encoding='utf8')); assert a==read(p/'staged',a['id']); print(a['id'])"
python -m pytest -q tests/test_staging.py
```

Use the same wheel for both paths. Build with `python -m pip wheel . --no-deps --wheel-dir dist`. Deterministic report IDs include the implementation revision. The equality check covers numerical values, thresholds, warnings, withheld cases and provenance. The stage accepts explicit filesystem paths. It publishes a full JSON result before marking the run complete. Read through `staging.read`. An interrupted write with an intact result can resume. Treat inconsistent or partially corrupted output as a failed trial. Preserve it and use a new destination. Assume a single writer.

## Outstanding owner gate

M6-02 requires explicit authorization and a separate recorded run. Parameters are catalog, schema, volume, relative input file and output directory, full staged wheel path and environment version. Stage only the original public fixture and inspected project wheel. Verify CLI schema validation, environment compatibility with Python and wheel dependencies, volume access, path behavior, quota, isolation and cleanup separately. Confirm whether file replacement and the completion marker are reliable on the target runtime. The demonstration does not use a shared mutable DuckDB file. Delta storage, cloud identity and job orchestration remain outside the core.
