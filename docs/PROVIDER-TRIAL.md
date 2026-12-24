# Reading International · offline extraction trial

Scope is the two filings in the [review plan](reviews/a2b4d59/provider-trial.md). This checks extraction, correction timing and abstention. It supplies no valuation, share-class selection or investment opinion.

## Private inputs

Use only permitted material. Follow [SEC fair access guidance](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data) and the [contact configuration instructions](FILINGS.md). Do not commit raw files, identities, private receipts, installation paths, caches or reports. The harness makes no requests. The recorded trial used a process-only contact and sequential requests one second apart to the two SEC archive directories.

Use an input root outside the checkout. For each accession make a separate directory named with its dashed accession. Keep the exact eight files below in each directory, preserving bytes. Identically named taxonomy files can differ.

| Index and accession | Primary | Extracted instance |
|---|---|---|
| [0000716634-24-000025](https://www.sec.gov/Archives/edgar/data/716634/000071663424000025/0000716634-24-000025-index.htm) | `rdi-20240630x10q.htm` | `rdi-20240630x10q_htm.xml` |
| [0000716634-25-000004](https://www.sec.gov/Archives/edgar/data/716634/000071663425000004/0000716634-25-000004-index.htm) | `rdi-20240630x10qa.htm` | `rdi-20240630x10qa_htm.xml` |

Save the index as `<accession>-index.htm`, the schema as `rdi-20240630.xsd` and all four linkbases using the same stem plus `_cal.xml`, `_def.xml`, `_lab.xml` and `_pre.xml`. Use the raw primary document linked by the index. Record one line in a private UTF-8 `receipts.txt` upon each retrieval. Separate filename, lowercase SHA-256 hex and actual ISO 8601 observation timestamp with spaces. Do not reconstruct historical receipt times from filing dates. Protect the receipts independently. They detect post-capture changes but cannot establish origin by themselves.

## Verify locally

Run from an installed environment with `PAIR_ROOT` pointing to the private input root. Public tests need no files or environment variables.

```powershell
python -m pytest -q tests/test_filing_pair.py
python -I -c "import os,pathlib; from valuation.filing_pair import read_pair,audit_pair; print(audit_pair(read_pair(pathlib.Path(os.environ['PAIR_ROOT']))))"
```

The loader checks filenames against the accession index, filing form, date, entity, period, local digests, schema namespace and linkbase types. It interprets the index acceptance clock in America/New_York and applies the project's next-day rule. Observed time is the last receipt for each bundle. Stage the original before the amendment so a distinct local vintage is demonstrable.

Only June 30 instant Liabilities and ProfitLoss for the April and January starts qualify, using 2024 US GAAP and simple USD units. Sign and thousands scale come from the inline numbers. Require identical normalized values and context IDs in extracted XML. Conflicting duplicates fail. Ignore extensions, other periods, attribution and segment members. The only nonempty dimensions retained are the two specified restatement columns. A consolidated observation carries no common-class proof. The private reader is a narrow XML comparison for this pair, without generic taxonomy validation or automatic XBRL classification.

The public tests invent different amounts and contexts to check positive, damaged, conflicting and incomplete cases. The real report lists liabilities, Q2 and YTD in that order. It independently selects the original from the earlier accession. Compare the later previously reported column with that result before validating adjustments. Two cumulative windows overlap. Subtract the quarter from YTD to isolate the earlier quarter. Never add the two corrections.

## M3-02 · Reproduce the optional comparison

Use Python 3.12.16 and an isolated environment containing EdgarTools 6.7.0 (MIT) for extraction. Set `EDGAR_PYTHON` to that interpreter, `EDGAR_LOCAL_DATA_DIR` and `EDGAR_CACHE_DIR` to private temporary directories and `PAIR_RESULT` to a new private JSON path outside Git. Verify the pair first as above. Run from the repository root, with the project wheel installed in the separate comparison environment.

```powershell
& $env:EDGAR_PYTHON -I examples/edgar_pair.py extract $env:PAIR_ROOT $env:PAIR_RESULT
if ($LASTEXITCODE) { throw "extraction failed" }
python -I examples/edgar_pair.py compare $env:PAIR_ROOT $env:PAIR_RESULT
if ($LASTEXITCODE) { throw "comparison failed" }
```

Use trusted local files with networking disabled. The script additionally blocks Python network and process calls during the trial. It never imports the optional reader into the application. The private intermediate contains candidate facts for just two concepts. Repeat extraction to a fresh path if inputs change.

### Results on the two indexed filings

The [independent statement checks](reviews/a2b4d59/provider-trial.md) matched. Each EdgarTools path returned 74 candidates across both accessions before restricting contexts. The direct reader specified 12 accession, concept and context combinations. Both optional views matched all 12 including entity 0000716634, period, dimensions, unit and signed USD value. Other contexts were outside the comparison. Identical repeats were allowed. No conflicting amounts occurred for the selected keys.

| 2024 US GAAP consolidated measure | Context ID | Original USD | Previously reported USD in amendment | Adjustment USD | Restated USD |
|---|---|---:|---:|---:|---:|
| Liabilities at June 30 | `As_Of_6_30_2024` | 485,324,000 | 485,324,000 | +3,465,000 | 488,789,000 |
| ProfitLoss April 1 to June 30 | `Duration_4_1_2024_To_6_30_2024` | -9,536,000 | -9,536,000 | -3,465,000 | -13,001,000 |
| ProfitLoss January 1 to June 30 | `Duration_1_1_2024_To_6_30_2024` | -22,939,000 | -22,939,000 | -3,465,000 | -26,404,000 |

Base IDs have no dimensions. Append `_srt_RestatementAxis_srt_ScenarioPreviouslyReportedMember` or `_srt_RestatementAxis_srt_RestatementAdjustmentMember` to each base ID for the two separate amendment columns. Both dollar readers already apply the inline sign and scale 3 or consume whole USD from the extracted instance. The implied first quarter remains -13,403,000. No parent attribution, common-class coverage or comparable share count follows. Withhold a per-share assessment on both vintages. Company Facts alone cannot verify the dimension or share basis, so no new Company Facts comparison was used.

The original index records acceptance on 2024-08-14 at 20:56:53 UTC and the amendment on 2025-03-31 at 18:19:30 UTC. The project's common selector found no eligible original on August 14, chose the original on August 15 and March 31, then chose the restatement on April 1. Freezing original IDs or restricting knowledge to the original receipt still chose the original after April 1. Including the amendment receipt selected the restatement. These are project timing checks using the same SEC indexes and private receipts for all paths. EdgarTools did not supply an independent availability policy.

### Reader limitations

`XBRL.from_files` on the extracted instance with schema and four linkbases exposed the needed US GAAP concepts. Feeding the inline HTML as its instance instead exposed inline tag names such as `ix:nonFraction` in this trial. Use `parse_inline_xbrl_set` for the primary document. It preserved the two restatement members and scaled amounts here. Namespace and context validation relies on the direct reader as well. No extension mapping, general filing coverage or adoption is inferred. See [reuse evidence](REUSE.md) for the independent decision still required.

## M9B numeric inventory

`examples/inline_inventory.py` is an optional, offline inventory of numeric nonFraction facts. Run with the isolated EdgarTools 6.7.0 interpreter above and its lxml dependency (tested with 6.2.1). Supply the private capture root, the manifest printed by [acquisition](BENCHMARK.md#m9b-acquisition-and-independent-checks) including the JSON extension and a separate private output directory.

```powershell
& $env:EDGAR_PYTHON -I examples/inline_inventory.py STORE MANIFEST OUTPUT
```

The script also accepts an individual captured report. It verifies member hashes, uses EdgarTools for inline numeric transformations and compares against the extracted SEC XML. Preserve the full context IDs, periods, explicit axes, expanded namespace URIs, measure types, decimals, scale, sign, nil flags, source hash, ordinal and inline ID. An unprefixed QName such as the share measure in the SEC instance must be resolved against its default namespace. Treat a missing binding as an error. An undimensioned context alone cannot establish consolidated scope. Unknown dimensions, inconsistent values or ambiguous units require review. Numeric matches do not resolve class rights, custom concept meaning, signs of economic flows or splits. Non-numeric disclosures, typed dimensions and multi-document inline sets require further review. No production dependency or automatic feed promotion.

The two real 10-Q captures above yielded 379 and 391 contexts, 1141 and 1255 numeric occurrences, 178 and 190 issuer extension occurrences and five nil occurrences each. 1134 and 1248 numeric occurrences passed the cross-check. Seven in each were quarantined across cash, held-for-sale assets and a debt instrument. Different displayed precisions can explain unequal point values. The reader does not assume equivalence or sum them. All 28 and 46 previously retained inline candidates for the two control concepts matched by concept, context and amount and agreed with the separate instance path. These include repeated disclosures. The cover share disclosures distinguish two common classes on different observation dates and do not prove a single claim at the balance sheet date.

These are out-of-panel quarterly controls. The two different **annual panel** presentations and their human-readable statement ties remain outstanding. Preserve the earlier receipt records, reviewer controls and unsuccessful extractions. Resume with the captured 10-K packages, starting with the two development issuers in the benchmark.

## Annual presentation checks

2026-12-23 · Offline EdgarTools 6.7.0 plus the extracted SEC instance on each separately selected 10-K. In each primary, compare the first current-year column of the consolidated income and balance sheet tables as displayed, independently of the tagged values. Scale USD millions to base USD. Compare Assets, Liabilities, StockholdersEquity at year end and NetIncomeLoss and OperatingIncomeLoss for the full year. Require the exact issuer, USD measure and matching period without axes. Verify against the actual statement caption and column before concluding consolidated scope.

Report · fiscal end | US GAAP | Contexts | Numeric matches / occurrences | Quarantined
---|---|---:|---:|---
[MSFT June 2025](https://www.sec.gov/Archives/edgar/data/789019/000095017025100235/msft-20250630.htm) | 2024 | 441 | 1540 / 1551 | 10 conflicts, 1 context
[MSFT June 2026](https://www.sec.gov/Archives/edgar/data/789019/000119312526323660/msft-20260630.htm) | 2025 | 446 | 1573 / 1583 | 8 conflicts, 2 contexts
[TXN December 2024](https://www.sec.gov/Archives/edgar/data/97476/000009747625000007/txn-20241231.htm) | 2024 | 400 | 1577 / 1581 | 4 conflicts
[TXN December 2025](https://www.sec.gov/Archives/edgar/data/97476/000009747626000059/txn-20251231.htm) | 2025 | 398 | 1581 / 1587 | 6 conflicts

All 20 comparisons matched exactly. Assets less liabilities less reported stockholders’ equity equaled zero in each current column. That arithmetic does not establish the absence of other claims. Deferred performance percentages and tax balances need investigation at MSFT, as do long-term debt and assistance disclosures at TXN. Preserve the quarantines. The operating line is captioned income in one presentation and profit in the other.

The covers identify Nasdaq common stock. MSFT also reports listed debt. Keep each security context separate. The equity notes report changes in common shares outstanding at MSFT and movements in treasury at TXN. In the latter, releases reduce treasury shares. FY2025 uses a component axis on the movements that was absent in FY2024. Never discard that axis or add a dimensional row to a total. Neither a later cover count nor weighted shares is the balance sheet count.

Checked the [MSFT common rights](https://www.sec.gov/Archives/edgar/data/789019/000156459019027952/msft-ex416_464.htm) and [TXN voting basis](https://www.sec.gov/Archives/edgar/data/97476/000119312518080243/d511269ddef14a.htm) for one vote per common share. The [MSFT](https://www.microsoft.com/en-us/investor/dividends-and-stock-history) and [TXN](https://investor.ti.com/stock-information/dividends-stock-splits) split histories and comparative share columns support unchanged split units over the tested periods. These are retrospective checks of the reported basis, not a generic split default, proof of claim priority or a dated corporate-action feed. Keep the original and amendment control above separate. PG was excluded from this comparison.
