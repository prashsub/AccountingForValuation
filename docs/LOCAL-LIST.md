# Local ticker research

After [installation](../README.md), start in an empty private folder **outside** the checkout. Run `valuation demo` to exercise the bundled example with no account, network, key or paid service. Demo results never count as market evidence.

Save `DEMO` on one line of `tickers.txt`. Run the following command in the same folder.

```sh
valuation local --offline --tickers tickers.txt --as-of 2025-12-19 --out study
```

Open `study/identities.json`. Even the demo spelling needs real evidence to resolve here. Replace it with any list of tickers, one per line, or pass a JSON object with a `batches` array of nonempty arrays of strings. Repeat `--as-of` in increasing date order. Use UTF-8, no header, spaces or blank entries. Never supply account data. The reader preserves spelling and batch order. It checks duplicates without regard to case. Slash, dot and dash are distinct. It will reject aliases that would count the same security twice.

Add `--config setup.json` for a reviewed private directory. Each object in `listings` needs `aliases` (an array), stable `issuer`, `venue`, `instrument`, `claim` including class, inclusive `since` and `through` dates, `source` and Boolean `reviewed`. Verify the dated cover and corporate actions first. A directory entry is a lookup aid. It cannot establish a conversion ratio or authorize a price. Multiple active matches are ambiguous. Keep missing or uncertain evidence visible.

The command reads local files only. Keep all inputs, receipts, outputs and logs in private storage. No network access occurs during lookup.

## Check a closing observation

Use a public closing-price table that identifies the **actual session**, raw closing basis and underlying security. One free option is a dated historical price in a public EDGAR filing. The [SEC reuse policy](https://www.sec.gov/about/webmaster-frequently-asked-questions) covers public filings. Use a permitted local copy or filter a permitted bulk export offline. A document retrieval can disclose its address and your network address. Never submit the list. A named source in a filing may be a mirror of the same upstream observation. Confirm the underlying provider. Skip adjusted series, payoff levels, intraday values and unverified calendars. Filings are sporadic and delayed. For ongoing reviews repeat with each new session using any independently authorized non-broker export. There is no guaranteed daily feed.

Follow the [JSON or CSV contract](INVESTOR-REVIEW.md#local-closing-observations). Create a separate `rights.json` with a `grants` object keyed by origin. Record the actual terms URL, `local` and `derived` permissions, provenance and reason for trusting each source privately. Pin identical rights in the receipt. The default requires independent corroboration. For [tiers-1](ADR-012.md) add `policy` at top level and explicit `automation` and `reputable` flags to each grant. Never infer permission from a prior example.

```sh
python -m valuation.bulk_close closes.csv store --review rights.json --report checks.json
```

Review the private checks by security and date. A and B are candidate market evidence. C is manual only. D refuses. No tier alone establishes a comparable accounting basis. Retain the printed index, store root and reviewed settings under `bulk_close` in the private research setup. Rerun after removing a revoked origin from current grants. The immutable receipts remain available for authorized audit. The refreshed result must lose the comparison and retain independent accounting. Never use a historical report as proof of current permission.

## Connect reviewed research

In setup, use `profiles` to map issuer IDs to absolute local paths of existing [growth research settings](INVESTOR-REVIEW.md). Keep separate research stores and permissions for separate studies. A compatible reviewed company file, symbol, common claim, venue, calendar and dated scope must all match. Put any background review in a separate private `intake` file with a `rows` array keyed by `input`. A lead on a filing is never itself a filing. Do not treat administrative notes added later as period facts.

Read `study.json` for security-level results. Each date counts requests separately from distinct identified issuers. Only a complete hurdle grid with a permitted A/B observation counts as a full comparison. Growth needs an actual central inversion. Keep the denominator intact for unresolved, conditional and missing cases.

## Review company evidence

Use the existing versioned company files and signed intervention records. A trace carries the selected filing scope, vintage, decision IDs, evidence, reasons, exclusions, expiry and effects. Revert by selecting the predecessor in a separate output directory. Compare the snapshot and any rejected actions before reuse.

A review row can include `sources`, `blocker`, `exposures` (shared review identifiers), and `classification` with `route`, `basis` and known `ordinary_per_receipt`. Supported triage routes include `operating review`, `bank` and `holding / look-through`. Only the established common operating model can progress. Enter any known `reporting_currency`, `trading_currency` and `standard` on the dated listing. An incompatible instrument, conversion basis or currency withholds the workflow. A prior receipt ratio is a lead for research. It cannot certify dated rights or a price. No aggregation across exposures.

## Weekly review on demand

1. Review new filings, filing acceptance times, amendments and corporate actions locally. Stage verified receipts in the existing [filing and session stores](INVESTOR-REVIEW.md). Update dated listing evidence and affected profiles only. A newer document may invalidate a judgment even when the ticker is unchanged.
2. Prepare the permitted price export separately. Check current rights. Leave missing sessions missing. Choose explicit cutoff dates for a historical comparison or a new weekly decision. A new cutoff needs compatible evidence. There is no automatic rollover to an earlier price.
3. From the private directory, run the same command after each update.

```sh
valuation local --offline --tickers tickers.txt --config setup.json --as-of 2025-12-19 --as-of 2026-12-18 --out study
```

4. Read `study/watchlist.html` and `study/watchlist.json`. These replace the early intake preview `study.json`. Filter by decision date and evidence status. Sort by growth, then open the row and compare the hurdle grid, funding and duration tests with the history. Expand the evidence trace for filing facts, judgments and reasons. A price premium can require capital the business has never generated.
5. To correct a fact, verify the replacement filing or restore an intact export. Preserve the previous files and store the reviewed revision separately. Recheck dependent judgments. Rerun and compare the snapshot, source references and affected values with the saved run. Revert by restoring the original reviewed inputs. A damaged source must never inherit a prior comparison.

The command has no scheduler or remote client. It reads manually staged evidence, reuses checked accounting snapshots and evaluates current grants. Keep one writer per study. After an interruption use `current` to identify the committed `runs/<id>.json` and `pages/<id>.html` pair, then rerun to recover the convenience copies. Treat all versions as private. Do not circulate the HTML. It includes the full data even when filtered.

## Find missing filings without disclosing a ticker

Optional discovery uses [Ian D. Gow, SEC Submissions Data, 2026-09-30](https://github.com/iangow/sec_submissions_data/releases/tag/2026-09-30), [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The curated metadata is filtered, grouped and annotated locally. The original SEC materials retain their own rights. No dataset ships in the package. Obtaining the public files from GitHub discloses the requested release assets and network address to the host, with no ticker query. Stay offline by using existing verified copies or omitting the catalog.

Stage the dated release's `filings.parquet` and `tickers.parquet` with its [manifest](https://github.com/iangow/sec_submissions_data/blob/main/releases/2026-09-30/manifest.json) in one private directory. In the private intake, supply `issuer_id` as a reviewed ten-digit CIK for each applicable row. Optional `aliases.directory` and `venue` support a snapshot conflict check. A simple ticker list without a reviewed identifier still works without catalog discovery.

```sh
python -m valuation.filing_leads archive intake.json filing-store --since 2022-01-01
```

The importer verifies both pinned file hashes and writes a local pointer. Set `catalog` in the private setup to the path of `filing-store/catalog.json`, then rerun the weekly command. Rebuild the index when intake coverage changes. Its dated filing leads include amendments for review, never statement amounts, rights or approval to use a claim. The filing day and UTC acceptance day must both have ended for supported timestamps. [Inferred or unresolved clocks](https://iangow.github.io/sec_submissions/data/) remain unconfirmed, even for records labeled `live_file_inferred`. The snapshot day is incomplete and excluded. Directory information is diagnostic only at or after the snapshot date. Never use the latest listed report as assurance that no newer filing exists.

## Screen issuer amounts before requesting full statements

An optional offline import checks candidate amounts from a local whole-market CSV. The trial used the [December 16, 2026 US stock universe](https://github.com/JANalytics/us-stock-universe/tree/ccb11f193e495b8d103eb83259109034c856f3b0) by JANalytics. It is a free browsing aid compiled from SEC frames. No data or third-party code is bundled. Review terms yourself before use. This project grants no redistribution rights. Retrieving an entire release exposes a file request to its host. The offline importer never contacts it or sends symbols.

Use the unmodified `us_listed_companies.csv` column layout. The importer reads only the CIK, selected unscaled USD and share columns, and corresponding `As Of` and `Period End` dates. Create a local review JSON with `source` (public HTTPS reference), `attribution`, `sha256` (verified file digest), `available` (first permissible research date, YYYY-MM-DD) and `private_screening` (true only after rights review). Preserve the prior input. For example, a file published on December 16 is usable no earlier than December 17 under the end-of-day rule. Never backdate its use to an underlying fiscal period.

```sh
python -m valuation.statement_leads us_listed_companies.csv intake.json review.json screen-store
```

Add `screen` pointing to `screen-store/screen.json` in the private setup. Run the local command again. To withdraw the screen, remove that key and refresh. Historical artifacts remain private and subject to original rights.

Only reviewed issuer IDs are joined. Repeated listings must agree on the extracted observations. This never maps a receipt to an ordinary share. Exact assets less liabilities less equity is a **balance check only**. Equity can include outside interests and operating cash can refer to continuing operations. Net income may include other claims. Unequal dates, missing amounts and differences remain visible. Same-end annual diagnostics do not establish matching start dates. The export lacks sufficient accession, dimension, amendment and ownership evidence to establish trailing common profit or a clean-surplus bridge. Neither an exact check nor an attractive ratio increases the reconciliation, anchor, price or growth count.

## Review bank capital separately

This optional check compares dated disclosures at the bank group level. Obtain the original Federal Reserve whole-exercise results CSV for [2025](https://www.federalreserve.gov/supervisionreg/dfa-stress-tests-2025.htm) or [2026](https://www.federalreserve.gov/supervisionreg/dfa-stress-tests-2026.htm) and the corresponding [capital requirements PDF](https://www.federalreserve.gov/supervisionreg/large-bank-capital-requirements.htm). A manual download exposes only the public file request to the host. The offline command does no downloading. Place the original files beside a private review JSON. The byte hashes, original filenames and conservative use windows are in `valuation/capital_review.py`. Use October through December 2025 or July through December 2026 only. Check subsequent decisions for the specific date. The 2026 stress path did not determine the maintained stress buffer.

Set `capital` in the private setup to the path of that JSON. Index by the intake's ten-digit `issuer_id` and then exact decision day. Enter `table_name` from Table 1, `rssd` as a string, `table_percent` as the four one-decimal strings in order (minimum, buffer, surcharge, total), `review` as `assisted` and `active` as true. Verify the legal entity, exercise, rights and applicability manually. Leave missing components unresolved. Seal the record with `id = valuation.history.digest(dict(record, issuer_id=cik, cutoff=day))` before adding the ID. The digest detects edits. It cannot prove a correct transcription. Retain the prior review separately. Remove the pointer or deactivate the decision to withdraw.

The dashboard separates prior year-end actual capital and risk-weighted assets from projected low and ending ratios and cumulative stressed net interest income. See the [data dictionary](https://www.federalreserve.gov/supervisionreg/files/DFAST_data_dictionary_2026.pdf). Neither the projected path nor the difference between unlike dates establishes distributable capital. Bank funding is integral to earnings. The industrial model remains withheld pending the parent and common-claim bridge and independent review.

## Check listing and exposure leads

The optional intake fields `classification.claim`, `classification.ordinary_per_receipt`, `classification.basis` and `quote_currency` supply research leads. Keep their original units and labels. Missing identity no longer hides the remaining class, program, reporting policy and FX questions. Conflicting claims must be reconciled before applying a common-share profile. No price conversion or substitution between markets is available. A candidate domestic currency cannot establish the session currency.

An intake row can carry an `exposures` list of shared private review labels. Apply the same label only when there is evidence of a possible link. This flags other entries on the same decision date for investigation. A lead can be undated. It establishes neither contemporary ownership nor the percentage held. Remove the label and refresh to reverse the warning. No look-through amount or portfolio total is calculated.

## Recheck the dashboard after a change

1. Open the saved HTML file offline at phone and desktop widths. Check that the embedded `study` JSON matches the separate watchlist JSON. Confirm the browser requests no external assets.
2. Pick the later date and sort by growth. Type a matching symbol. Without tabbing out, tap or click the collapsed result once. It must open on the first press. Repeat after selecting a status filter and typing a different match. This exercises the blur event that used to move the clicked row.
3. Use Enter on a focused summary and Space on the nested evidence summary. Verify the corresponding trace and no horizontal page overflow. Clear filters and restore saved order. Confirm the full request count at each date.
