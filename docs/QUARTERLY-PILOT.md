# Quarterly research pilot

This is a separate research workflow under #8. The historical accounting sample, specialist exclusions, withheld prices, issuer decisions and R19 production gate are unchanged. A research release is a dated screen. A technical replay cannot approve a financial interpretation.

## Local refresh

Install the same reviewed AFV wheel as the quarterly platform and the DuckDB extra in an isolated Python environment. Use the repository's tools with that interpreter. Keep all outputs in a dedicated private directory outside source control. Reuse the approved quarterly plan, supplement and statement manifest. Use a single writer.

```powershell
python -E -s -B tools/quarterly_pilot.py --config $plan --out $out --supplement $supplement --statements $statements
node examples/research/check.mjs "$out/research/current.json"
node examples/research/build.mjs local "$out/research/current.json" "$out/AFV-Research.html"
```

For a later period, add both `--cutoff YYYY-MM-DD` and `--facts PATH` to the first command. Use a new immutable SEC Companyfacts ZIP acquired under applicable access rules. The cutoff is exclusive. The tool records the file hash and writes a separate candidate plan alongside the old plan. Include refreshed reviewed statement documents as available. For independently approved market inputs, supply them in a new quarterly plan following the existing quarterly contract. An appended filing period does not borrow an old quote. This workflow makes no network acquisition and schedules nothing.

Retain prior plan versions, evidence and the entire output directory. Use the plan recorded in `verified-plan.json` as the next input after verification. To check an existing unified release, substitute `--release PATH` for the configuration, statement and supplement arguments. The underlying platform has its own latest pointer. The pilot only promotes the private research file after checking the release and all prefixes. If interrupted, repeat the same invocation. If checks reject changed historical rows, use a separate output directory to investigate corrections. Recover an old view from its immutable JSON after rerunning its release verification.

The screen provides all three hurdle rates, a comparison against the preceding snapshot, annual data, observed flags and evidence links. Changes can reflect both new filings and price changes. A blank delta can mean different measurement bases. An EPS growth rate uses four annual intervals between five reported observations, with positive endpoints. Splits and repurchases can affect it. It is not a direct test of implied residual earnings growth. Opening book equity and net income have different scopes for some issuers. Treat the displayed ROE and cash conversion as diagnostics. Watchlists use browser storage when available.

## Personal Free Edition rehearsal

```powershell
python -E -s -B tools/run_quarterly_pilot.py --release $release --out $evidence --wheel $wheel
```

This default command is offline. Check the installed package, wheel contents, approved SEC inputs, statement provenance and selected adjustment evidence. The allowlist is defined in `tools/pilot_job.py`. It omits the local valuation table, all quote and market comparison tables, the private research export and the source directory. The only price example inside the reviewed package is synthetic. The local replay compares every valuation ID, method, scenario, input, result, adjustment and refusal, with exact equality. Expected rows remain local.

For the separately authorized personal Free Edition workspace only, set `AFV_PILOT_OWNER` to the expected login, select the appropriate OAuth configuration and add `--free-workspace $hostUrl --profile AFV_FREE`. Review the selected workspace before invocation. The generated Declarative Automation Bundle defines one unscheduled serverless Python task. It uses the shared wheel, requires the DuckDB dependency and stages files in a unique directory in the dedicated managed volume. Job runs require Free Edition quota. Launch only one at a time. A future run redeploys with fresh temporary input paths.

The job recomputes price-independent method results in the driver. It retains the financial tables and recomputed valuations under `workspace.afv_quarterly_research` with a content-based pilot release column. For each table it compares both multiset differences and the schema after Delta readback. Full valuation rows read back from Delta must reproduce the local fingerprint. A retry verifies existing data for that release. A partial run is never an accepted version. Query only a release with a matching local completion receipt. To roll back, select the last verified release ID. Preserve failed run folders for diagnosis. After success only that run's temporary volume directory is removed. A local proof, a bundle validation or a successful job without a matching receipt cannot establish parity.

## Deployment checks and recovery

The runner builds a fresh bundle outside Git worktrees with only the configuration, `pilot_job.py` and `replay_platform.py`. It checks the personal identity and schema and reads the shared wheel back from `incoming/artifacts/<sha256>/<wheel>` before deployment. The artifact stays available when staging is removed. No grants, schedules or run identity overrides are added.

Before any financial copy, the runner checks the deployed job ID, effective run identity, workspace path, parameters and dependencies. It downloads both scripts as that user and requires byte equality. The manifest and 14 allowed Parquet inputs then go to `incoming/<token>/`. The job writes a temporary valuation Parquet and verification receipt there. Only the exact run ID returned for this token is followed. The runner saves the deployment configuration, script copies and progress under the local run token. Use `events.jsonl` to distinguish an early stop from a submitted run. On timeout inspect that run before starting another.

A match writes `parity.json` locally. Only a completed cleanup produces `complete.json`. If a previous attempt left a stage, first verify a fresh successful retry for the same release. With the same interpreter, paths, owner and profile, use the following separate operation only for the specific failed token.

```powershell
python -E -s -B tools/run_quarterly_pilot.py --release $release --out $evidence --wheel $wheel --free-workspace $hostUrl --profile AFV_FREE --cleanup-failed $failedToken $verifiedToken
```

Recovery checks the local receipts, remote success, old deployment or stage record, manifest hash and job inactivity. It refuses unknown files or subdirectories. It removes only the named stage, including the old per-run wheel for legacy deployments. If records or the manifest are missing, preserve the folder for review. The shared artifact, Delta history, job, local evidence and other runs remain in place.

## Private research app

Open the generated HTML on the workstation. The local file embeds market data and must stay on the authorized device. It works without a server. For the separate owner-only Site use the financial build below in a dedicated private checkout. Never commit either generated file to the public repository.

```powershell
node examples/research/build.mjs site "$out/research/current.json" "$site/dist/server/index.js"
node examples/research/check-app.mjs "$site/dist/server/index.js" "$out/AFV-Research.html"
```

The worker exposes a price-free subset and five read-only tools for coverage, company details, history, changes and screening. It omits unit-dependent results when a trading-unit conversion is required. The owner-only hosting manifest must enable MCP. Restrict access to the owner before deployment. Review the allowlist and regenerate on each accepted refresh. The app checks exercise both rendered scripts against the real panel using a simulated document and the worker endpoints directly. Browser checks and a live connection are separate verification steps.
