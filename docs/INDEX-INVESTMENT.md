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

## Revisit a fixed research cohort

Use the installed module with the original investment run directory and its current permission file. Supply a second grant for the dated price evidence. The command works offline. Do not expose any of the private paths, prices, coverage decisions or company-level results in a public repository.

```powershell
python -m valuation.index_followup --original $originalRun --original-permission $originalGrant --roster $rosterRun --facts $factsZip --profiles $registry --cutoff $exclusiveDate --permission $followupGrant --out $newPrivateResults
```

The new permission JSON uses policy `investment-followup-1`, enabled and private booleans, original run ID under study, cutoff, relative evidence filename under file, its SHA-256 digest under digest, and origin-specific grants, host lists and path prefixes under origins, hosts and paths. The original price authorization must still match. Removing either grant suppresses the research cohort, including historical observations. Previously saved private outputs remain sensitive. Use a separate private output location for each policy. The prior direct sensitivity method determines cohort membership, including the original margin threshold and ordering. No historical exception can enter it.

Use an evidence object keyed by ten-digit CIK. Each entry identifies the issuer, company, symbol, listed common security, applicable earnings accession, positive two-decimal USD raw session close, observation time, source, approved origin, export mode, receipt rights, HTTPS locator and table detail. Supply the verified identity URL, event and split sources, through date, same claim and event confirmations, entitlement and positive integer forward split ratio. For an actual split supply the verified ex-date and the pre-event earnings accession. See the offline contract tests for exact field names. An authorized reviewer must establish what the filing price column means and check the security and corporate events. The software does not independently authenticate a quoted price.

Use the trading day identified by the filing, including the prior trading day when that convention is explicit. Exclude adjusted histories, interpolations, offering prices and computed position-value ratios. Use one representative observation per issuer. A detached, unpaid distribution is a hold. Preserve the pre-event source facts. A confirmed split rescales both EPS and book per share and the prior comparison price. Suppress historical growth extrapolation across this change. Report price-only changes without adding distributions. The change in flat value less price is the sum of the change in flat value and the negative change in price, all in the same units.

Read candidates.csv for the original names, separately dated observations, holds and later reporting periods. Read scenarios.csv for financials at the observed session or, if no observation exists, the financial cutoff. The latest.csv table covers the full financial roster without prices. The manifest and original receipts support private replay. A missing close never becomes a zero, a new rank or an assumption that the old price is current. An unchanged archive cannot establish that a newer filing has not been made. Recheck nonrecurring gains, cash flow and capital needs before drawing conclusions from a flat or fade margin.

## Single-session earnings sensitivities

Use an immutable investment run whose financial cutoff matches the reviewed close. First run the dated follow-up with the same evidence to refresh the standalone financial table. For a changed filing, profile or cutoff, rebuild the financial inputs and review cohort membership before running a new study. The sensitivity step reads the pinned run and does not fetch prices, refresh filings or select replacements.

```text
python -m valuation.index_sustainable --original PRIVATE_RUN --roster FROZEN_ROSTER --out DEDICATED_DIRECTORY --permission PRIVATE_GRANT --original-permission ORIGINAL_GRANT
```

Use the dated export contract above and the exact original shortlist. Keep a raw USD close and open, high, low, last and change as decimal strings. Record check_session, UTC time (HH:MM:SS), and the source for the absolute move from the previous close. The next session's last minus change must equal the close exactly. The close and open must lie inside the day's range. Check the listing, time, currency, event coverage and source entitlement manually. The time check uses a broad US daylight and standard time envelope. It cannot authenticate a feed, prove sources independent or resolve early closes. Use ex and paid for a distribution and keep any split ex_date separate. Unpaid detached dividends remain holds.

Add sensitivity set to investment-sustainability-1 and adjustments_sha256 for the exact bytes of adjustments.json beside the private grant. Key the file by padded CIK with at most one entry per issuer. Include cik, accession and end for the matching earnings filing, description, a public SEC source for that issuer, positive whole-dollar usd deduction, and kind. Use net for an identified after-tax amount, gross stress to test full removal before tax relief, or risk stress for an explicit hypothetical cost. Review the amount, period, tax character and overlap against the filing before granting access. The digest pins that choice. It cannot validate the economic judgment.

The deduction changes only the trailing income numerator in the alternative case. Earnings use the same rolling shares and book stays unchanged. No additional historical growth extrapolation is applied to the sensitivity. In cases.csv compare reported and alternative rows by CIK and hurdle. Nonpositive sensitivity earnings suppress capitalization and inversion. Read candidates.csv for reported price holds and the reported comparison. Both grants are required. Missing or disabled authority produces an empty current study and changed evidence fails validation. Archived outputs remain private. No financial default or recommendation changes.
