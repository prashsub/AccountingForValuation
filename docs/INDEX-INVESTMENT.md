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

## Quarterly full-roster review

Run locally on a frozen roster with one or more **exclusive** filing cutoffs in ascending order. Choose dates on which a close is available when comparing prices. Financial-only dates can be any calendar day. This command makes no network calls and does not schedule a job.

```text
python -m valuation.index_quarterly --config PRIVATE/periods.json --out PRIVATE/quarterly
```

A minimal private periods.json for two cutoffs looks like this. Replace the paths and dates with your own. All inputs resolve relative to the configuration file.

```json
{
  "roster": "index/runs/ROSTER_ID",
  "profiles": ["registry"],
  "periods": [
    {"cutoff": "2026-09-30", "facts": "first/companyfacts.zip"},
    {"cutoff": "2026-12-30", "facts": "second/companyfacts.zip"}
  ]
}
```

1. Keep each downloaded Companyfacts archive immutable. An existing bulk archive can reconstruct earlier filing dates, subject to the limits of its vintage and roster. For a new period append the cutoff and a fresh archive. Keep the same roster for paired analysis. Start a new series for different membership.
2. Preserve each period's registry with a period-level profiles list when rules change. Use the source and profiles digests in manifest.json as facts_sha256 and profile_digest on prior entries to reject unintended changes. Profiles are not selected by today's configuration if a period specifies its own.
3. For market comparisons add files and permission for an approved exact-session settlement batch. Alternatively, after the first cutoff set review to a dated export grant with the roster run ID under study. Apply the raw close, next-session, filing and event checks above. For replay of a prior shortlist study only, include original and original_permission with its review grant. The frozen inputs and cohort must match. Direct comparisons exclude historical whole-claim exceptions. Never reuse one date's quotes on another date.
4. Optionally add adjustments and adjustments_sha256 for a reviewed, CIK-keyed income file using the single-session schema above. An original shortlist replay supplies its own authorized items. Do not combine the two. Apply one documented test per issuer per cutoff. Review the item again on each filing. A prior test with no current item sets review_due, with no deduction carried forward.
5. Rerun the command. The latest pointer identifies one immutable output directory. On failure, the last successful run can still exist. Check the dates and grants in the manifest. A disabled price grant allows financial work to continue without those quotes. Private historical outputs must remain private.

### Reading a quarterly run

- latest.csv and history.csv cover all roster members, including policy holds. Distinguish a positive earnings benchmark from a value supported by common book. At the 10% hurdle, flat_limit and fade_limit are the prices that would leave the configured margin under each case. These can be informative without a price.
- The dated signals files list exact USD disclosures for the selected fiscal year and applicable current and comparative year-to-date periods. Only complete triples yield a trailing amount. A conflict or missing value never becomes a zero. Ordinary recurring income and overlapping concepts can appear. Do not add the flags together or assume absence means clean earnings. Review transaction notes, taxes and claims before using an adjustment.
- The dated cases files retain the 8%, 10% and 12% scenarios and any alternatives. shortlist.csv uses reported earnings. tested.csv substitutes reviewed alternatives where supplied and otherwise keeps the reported case. Both use the existing research tiers and default assumptions. The adverse gross and hypothetical cases are sensitivities, not forecasts.
- changes.csv compares neighbors and first-to-last.csv spans the window. Match by issuer and symbol. Compare filing IDs, period ends, earnings basis and holds before attributing movement. A newer filing can force a fallback to older annual earnings. A change in the flat gap equals the change in capitalized earnings minus the price change, after aligning known split units. These are price-only differences. They exclude distributions.
- A shortlist entry or exit requires two eligible fade comparisons. Coverage changes, unit review and changes of treatment are separate. Price comparisons can remain available when the fade test is withheld. Do not infer a market move from a changed standalone threshold or treat a later roster as a historical index backtest.

## Local statement and valuation tables

With DuckDB installed, run the following command from the repository root using a private quarterly plan. Use a separate output directory. Include the supplement argument when the study has a reviewed supplemental export.

```powershell
python -m valuation.index_platform --config $plan --out $warehouse --supplement $supplement
```

Both methods run by default. Select one with `--methods penman` or `--methods capitalization`. This command also runs the strict quarterly analysis under the output root. That analysis retains its exact-session rules. The new screening view applies the [dated research policy](ADR-031.md) separately. A plan with no reviewed supplement can omit that argument. Keep all known review blocks for an existing study.

A supplemental JSON control requires private and enabled both true, roster equal to the frozen run directory name, items and grants paths relative to the control, and items_hash and grants_hash containing the respective SHA-256 file digests. Supply one reviewed SEC export per security using the existing market receipt format. Review availability and the actual trading date both matter. This command does not acquire prices or grant reuse rights.

Read the release ID in `latest`. Open `runs/<id>/platform.duckdb` read-only or use the matching `parquet` folder and `manifest.json`. For example, this query counts each issuer once per cutoff at the reported 10% hurdle.

```sql
SELECT cutoff, count(*) AS issuers, count(flat) AS anchors,
       count(flat_margin) AS comparisons, count(growth) AS growth_estimates,
       count(CASE WHEN age_days <= 30 THEN flat_margin END) AS within_30_days
FROM screening
WHERE method_name = 'penman' AND treatment = 'reported' AND hurdle = 10
GROUP BY cutoff ORDER BY cutoff;
```

### How to join the tables

| Relation | Grain and joins |
|---|---|
| dim_issuer, dim_security, dim_date | CIK, roster listing, and distinct observed date. Use the calendar for cutoff, filing, session or period dates separately. |
| fact_snapshot | One selected security and filing cutoff. Join dim_source by source_id and dim_security by security_id. |
| fact_statement | One line for a snapshot, period slot and metric. Join dim_metric, dim_period and dim_filing. The same filing can inform several cutoffs. |
| bridge_evidence, fact_observation | From line_id to each observation_id and its original tag and value. Use the snapshot source to locate the archive member. |
| fact_signal, fact_adjustment | Disclosure checks by snapshot and tag, and any explicit earnings treatment by snapshot. Never sum overlapping disclosure flags. |
| fact_valuation | One result or refusal per financial_id, dim_method version and dim_scenario. The scenario distinguishes earnings treatment and hurdle. |
| fact_price, fact_comparison | One raw authorized observation per quote_id and one comparison status per valuation_id. Use the comparison for the aligned per-unit value and permitted price. |
| fact_change | Neighboring valuation IDs from_id and to_id for the reported series. Inspect movement and basis changes before comparing gaps. |

Filter by method, hurdle and treatment before counting companies. To substitute a reviewed treatment where available, prefer that row over reported within each security, cutoff, method and hurdle. Keep its refusal if withheld. Use price_hold, reason and growth_hold to distinguish limitations. The comparison margin is one minus price divided by value. Price effects exclude dividends. Read the session, age_band and later_filing flags alongside any apparent opportunity.

## Optional earnings-only book review

Use the same private quarterly plan and all of the same authorizations as the original study. Keep the reviewed supplement if one exists. Both registered methods must run.

```powershell
python -m valuation.index_platform --config $plan --out $warehouse --supplement $supplement --book-review
```

The release adds two tables and a local DuckDB view. Use `screening` for the unchanged baseline and `book_screening` to inspect the reported cases with the optional review. The latter has one row per issuer, cutoff and hurdle. A null approach means the row was outside the earnings-only review. A held row preserves the existing benchmark in the capitalization method. Review the [assumptions](ADR-032.md) before interpreting any result.

```sql
SELECT cutoff, approach, count(*) AS issuers,
       count(anchor) AS positive_anchors, count(growth) AS growth_points,
       count(CASE WHEN growth IS NULL THEN low_growth END) AS ranges_only,
       count(deficit_low) AS separate_deficit_diagnostics
FROM book_screening
WHERE hurdle = 10
GROUP BY cutoff, approach ORDER BY cutoff, approach;
```

For a particular case, join fact_book_review on financial_id and fact_book_case on valuation_id. Review original_hold, share_basis, senior_tags and the filing reference. The conditional upper_book and signed book are in statement units. The sensitivity uses traded units and only the permitted comparable_close. Retain the actual session and later_filing flag. A price paired with a ceiling or deficit is for sensitivity analysis only. A missing growth point does not mean zero growth.

### Verify the shared wheel against a local analytical release

Install the inspected project wheel into an isolated Python environment. From the repository root run the following, with `$release` pointing to the immutable release directory containing `manifest.json` and `parquet`.

```powershell
python -I tools/replay_platform.py $release
```

For a historical prefix add `--through YYYY-MM-DD` with an exact cutoff from the manifest. Run the full check after every quarterly rebuild. A successful check prints the cutoff dates, number of issuers, valuation row count and a fingerprint of the ordered results. Keep the fingerprint with the release. When a release changes, compare matching cutoffs and retain both releases. The latest roster and retrospective filing archive do not establish historical investability.

The checker opens the four local Parquet inputs for securities, filings, snapshots and adjustments. It validates their hashes, column layout, counts, filing dates and roster, reconstructs each adjustment from the reviewed evidence, then runs the installed engines. Only after calculation does it open the valuation reference. It requires unique IDs and exact equality of all 14 fields, including missing amounts and hold reasons. A missing or changed column requires a compatible release or a reviewed migration. Do not fill an absent field to force a match.

This is a price-independent check. It excludes optional book sensitivities, price comparisons, implied growth and shortlist tiers. It neither uploads data nor updates the active release.
