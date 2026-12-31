# Workstation investment refresh

Run from a checkout with the standard local environment or from the installed wheel. Use a dedicated private output directory. See [ADR 030](ADR-030.md) for economics, tier definitions and rollback.

```powershell
python -m valuation.index_investment --roster $rosterRun --facts $factsZip --profiles $registry --cutoff $exclusiveDate --out $privateResults --method penman-sensitivity-1 --files $halfA $halfB --session $tradeDate --permission $localGrant
```

* Use a verified index run directory, the SEC Company Facts ZIP, registry roots containing issuers, and ISO dates. Omit profiles if none are used. An earlier session produces historical comparisons even when the financial cutoff is newer.
* To run price-free omit files, session and permission. Flat-only is the default. Optional sensitivity arguments are `--years 5 --cap 0.05 --margin 0.20`. The exact-session default is preferable. `--window` selects the latest eligible observation within the requested month per issuer and flags mixed shortlist dates. A session-specific grant forbids this switch.
* For a previously verified exact date only, add `--packet $originalAssessmentInputs --original $statementRun` to replay the prior exception evidence. It requires the same facts archive. Omit both for new data. Supply `--prior $runId` to compare to a particular earlier run. Otherwise the last successful run in that directory is the reference.
* For a new batch replace local facts and files with `--download $newDirectory`. Use an identifiable SEC contact via the process environment variable `AFV_SEC_AGENT`. No scheduler or stored contact. Financial intake uses [Company Facts](https://www.sec.gov/search-filings/edgar-application-programming-interfaces). Market intake requires separate automatic rights and both published [SEC settlement halves](https://www.sec.gov/data-research/sec-markets-data/fails-deliver-data). They contain previous trading day indications for a subset of securities. They lag and can disagree with other providers. Never infer a same-day close from the settlement date. A new batch cannot silently replace an old one.

## Local permissions

Keep grants, review records, provider files, historical packets, outputs and reports private. An approval is an owner decision. The tests demonstrate the structure with fictitious transport data and grant no rights.

The permission JSON names the policy `settlement-window-1`, origin `SEC fails-to-deliver`, relative review file and its raw SHA-256 under `review_sha256`. Require enabled, private and indicative booleans and the existing rights object for local use, derived use, reputable origin, HTTPS terms and explicit automation election. Use a session restriction for one date. Future months beyond a pinned review require a separate recurring decision. Omit or disable the permission to withdraw.

The review contains the same origin, the cohort run ID, archives keyed by YYYY-MM with filenames and digests, and entries keyed by primary symbol. Each entry requires string CIK with leading zeros, company name, CUSIP and exact settlement description. Maintain restriction text, ceiling status and block_from dates where applicable. A changed identifier needs review. Preserve restricted events even when prices exist.

## Private tables

The command returns an ID. Under runs/ID, read UTF-8 CSV with headers, string CIK, ISO dates, decimal fractions, dollar amounts and blank missing values. Keep run ID from the directory as a partition key. Do not infer numeric identifier types. Load to private Delta tables only under separate deployment authority.

| File | Grain and use |
| --- | --- |
| latest.csv | One issuer at the filing cutoff, price independent |
| direct.csv | One issuer at its price session, with diagnostics at the filing cutoff for unpriced rows |
| assessments.csv | Same grain, including separately labeled whole historical exceptions |
| scenarios.csv | Issuer and hurdle in percentage points, with optional economic cases and hold reasons |
| history.csv | Issuer and annual fiscal end for eligible five-year histories |
| shortlist.csv | Ranked research candidates. Tier, reason, margins, dates and coverage limitations |
| quotes.json | Observations including source file, line, event restrictions and session |
| state.json and coverage.json | Private inputs, policy, source identities, metrics and aggregate reconciliation |

Changes are stored under changes/runs/ID with the two run keys, financial.csv and market.csv. Market differences require compatible authorizations and matching historical evidence. A repeated identical run reuses its ID without generating another change report. Never interpret an empty comparison file as zero movement. A historical margin can be positive even where a growth inverse is withheld. Read the session and the reason before relying on any row.
