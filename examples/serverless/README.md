# Optional serverless packaging trial

**Local by default.** The [bundle](databricks.yml) describes a single unscheduled wheel task using JSON-compatible YAML. Its location is separate from the checkout root. This configuration was checked structurally against the [bundle resource reference](https://docs.databricks.com/aws/en/dev-tools/bundles/resources) and [wheel task documentation](https://docs.databricks.com/aws/en/jobs/tasks/python-wheel). The [verified Free Edition run](../../docs/PROGRESS.md#m6-02-free-edition-parity) covers only the public two-date fixture.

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

## One-shot wheel parity trial

For M6-02, use a clean checkout and a fresh Python environment. Build and inspect the wheel as above, then install **that file** with pip in the environment. Install the current Databricks CLI separately for the live step. The runner checks the pip installation digest, imports the installed package in isolated mode and rejects changes to the public two-date input. No source downloads or credentials are needed for the local command.

```powershell
$wheel = (Get-Item 'dist/accounting_for_valuation-*.whl').FullName
python -I -m pip install $wheel
python -I tools/run_free_edition.py --wheel $wheel --out private/afv-reference
```

Use a new output directory for each attempt. The local step compares the direct valuation with two staged invocations on the same path. The following **live** step requires a separately authorized personal Free Edition workspace, its bare AWS URL in `$workspaceUrl`, a dedicated CLI OAuth profile and an existing writable catalog in `$catalog`. Verify the edition yourself. A workspace URL does not establish the billing tier. Do not use a paid or employer workspace.

```powershell
databricks auth login --host $workspaceUrl --profile AFV_FREE
python -I tools/run_free_edition.py --wheel $wheel --out private/afv-trial --free-workspace $workspaceUrl --profile AFV_FREE --catalog $catalog --cleanup
```

The runner repeats the local calculation and validates a separate copy of the bundle with a unique name and a 20-minute job timeout. It creates a fresh schema and managed volume, uploads only the wheel and fixture, and checks both downloads before deploying one unscheduled serverless job on environment 4. The job runs once. The runner checks the job identity and success state, downloads the completion marker and full JSON, validates their content ID and compares all fields against the reference. No local results are uploaded. This trial covers the synthetic comparison only. It does not test live filings, full-universe coverage or downstream analytics.

Read `events.jsonl` in the output directory. Only the `parity` event establishes a match after a successful live run. The subsequent three cleanup events separately record destruction of the isolated bundle and deletion of the trial volume and empty schema. Keep CLI output and quota observations locally. Record any remaining assets, including run history. Free Edition quotas and retention are workspace controls.

On failure the runner stops and retains evidence. Review the last event, the unique name and the actual workspace inventory before removing anything. In the same profile, restore the seven `BUNDLE_VAR_` values from `variables.json`, change to the generated `bundle` directory and inspect `databricks bundle summary`. For a confirmed disposable deployment with no active run, use interactive `databricks bundle destroy`, then delete only its confirmed trial volume and empty schema. Never use cascading deletion. An interrupted cleanup does not invalidate an already recorded parity match. An interrupted comparison does not establish one.

References include [bundle commands](https://docs.databricks.com/aws/en/dev-tools/cli/bundle-commands), [volume transfers](https://docs.databricks.com/aws/en/dev-tools/cli/reference/fs-commands) and [environment 4](https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/four).

## Scope and authorization for future runs

Each new trial requires explicit authorization and separate evidence. Parameters are catalog, schema, volume, relative input file and output directory, full staged wheel path and environment version. Stage only the original public fixture and inspected project wheel. Verify CLI schema validation, environment compatibility with Python and wheel dependencies, volume access, path behavior, quota, isolation and cleanup separately. Confirm whether file replacement and the completion marker are reliable on the target runtime. The demonstration does not use a shared mutable DuckDB file. Delta storage, cloud identity and job orchestration remain outside the core.

## Free Edition feasibility check

Use a personal [Free Edition workspace](https://docs.databricks.com/aws/en/getting-started/free-edition) for this noncommercial experiment. The workspace test is distinct from the production ingestion milestone. Do not start the commercial trial, add payment information, grant access to other users or schedule compute. Check [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations), the [terms](https://www.databricks.com/legal/databricks-free-edition) and [acceptable use policy](https://www.databricks.com/legal/acceptable-use-policy-fe) before proceeding. Use only the public package, the existing synthetic fixture and its generated Parquet projection. Keep account details, contact information, notebook outputs and evidence outside Git.

### Prepare locally

Run from a clean repository with the project dependencies installed. Use a fresh directory for each attempt and the inspected wheel built from the same revision. The builder is an offline tool. It never chooses a workspace, logs in, uploads files or executes a job.

```powershell
python -m pytest -q tools/test_free_edition.py tests/test_staging.py
python tools/free_edition.py --wheel $wheel --out $kit
```

The generated AFV-Checks.py is a Databricks source notebook. The template next to this guide has no run configuration. Keep expected.json locally. The incoming folder contains exactly one project wheel, periodic.json and cases.parquet. Inspect the whole wheel and compare its checksum to the build receipt before installing it. The content ID depends on the package source. Regenerate the kit after changes.

### Live checks

Import AFV-Checks.py into the personal workspace. Confirm Free Edition and run the cells individually. Record each result separately and distinguish a failed request, a dependency failure, a quota limit and a test that never ran. A successful browser request or workstation download cannot establish notebook connectivity.

1. Verify GitHub repository access, the pinned roster blob and DuckDB package index metadata. PyPI metadata alone cannot establish dependency installation.
2. For [SEC requests](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data), use only a permitted public project contact suitable for Free Edition. Do not enter personal information, secrets or tokens into notebook widgets. The API test checks a public Companyfacts identity and taxonomy. With the bulk switch enabled, the notebook also streams a complete archive to temporary driver storage, checks the declared size if present, reads a known member and verifies its identity. The bulk check has a 4 GiB safety limit. It does not validate every member. Record a blocked or oversized archive independently. Do not try to evade outbound controls.
3. Confirm that the current catalog is writable. The setup cell creates one fresh schema and a managed incoming volume. Use the generated name, never a preexisting schema. Record any creation failure before proceeding.
4. Test workstation login separately with a new local profile. With a current [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/auth/config-profiles) and the Free Edition host selected, run the following commands. Check the returned identity locally. Record no credentials, user names or workspace URLs in Git. If OAuth or transfer fails, try the browser upload independently.

```powershell
databricks auth login --host $workspaceUrl --profile AFV_FREE
databricks current-user me --profile AFV_FREE
databricks fs cp "$kit/incoming" "dbfs:$volumePath" --recursive --profile AFV_FREE
```

5. Use the volume path printed by the notebook including /Volumes. With [Catalog Explorer](https://docs.databricks.com/aws/en/volumes/volume-files), verify that the three files are directly inside that volume. The notebook hashes all three and installs the wheel with dependencies in temporary storage. It runs the comparison twice on the volume. Compare the returned ID to expected.json. A filesystem error after installation should be investigated separately from a blocked package download.
6. Verify Delta format and the full set of 16 rows, including withheld cases. The [metric view](https://docs.databricks.com/aws/en/uc-semantics/metric-views/create) must reproduce two withheld cases on the first date and five on the second. Do not equate a missing valuation amount with a withheld status.
7. In Genie, create an isolated agent with only the new cases table. Ask “How many cases were withheld on each reporting date?” Inspect the generated SQL, source table, status filter, grouping and both counts. Record whether the metric view is selectable separately.
8. In Discover, test a [draft domain](https://docs.databricks.com/aws/en/getting-started/starter-journey/genie-ontology/domains-subdomains-pages) using the generated schema name. Check whether a definition and related asset can be added. Keep it unpublished. Record missing permissions or unavailable features explicitly.
9. For M6-02 separately validate the existing bundle from this directory using the selected profile and explicit parameters for all seven variables. Use the same staged wheel and fixture and a new output path. Record the environment version and actual run evidence before claiming job parity. Validation alone cannot close that gate.
10. Keep the local reference artifacts. Inventory the experiment, record quota and outcomes, and clean up only the disposable assets confirmed as belonging to this run. Never drop a shared schema or tag. Retain the recorded status of any remaining objects.

If live SEC acquisition fails but file transfer succeeds, use workstation acquisition and import dated Parquet releases. Verify the release ID before selecting a new vintage. This isolated fixture does not establish full-universe parity.
