# Ten-industry evidence check

**Blocked · [issue #3](https://github.com/prashsub/AccountingForValuation/issues/3)**. The [panel fixed at 52f8882](https://github.com/prashsub/AccountingForValuation/blob/52f8882/ACCEPTANCE.md#validation-panel) was unchanged. Tested the installed 0.1.1.dev1 wheel from 4390ce1 and repeated with 7c41de8 on 2026-12-23. Paired coverage **0/10**, dated coverage **0/20**. Unaided 0, assisted 0, forward only 0, withheld 20, provider failures 0. No economic change or numerical remainder can be inferred for these issuers.

## Evidence and timing

Use the third Friday of December for each year, 2025-12-19 and 2026-12-18, through end of day New York. Both sessions follow all corresponding base filings. Require an unadjusted USD session close on each date for the same verified claim and share basis. No matching permitted raw quotes with receipt records were available. Do not carry prices across sessions. Public index links below identify consecutive annual reports by filing date. They are lookup aids. Only MSFT had paired local SEC exports in the panel.

| Symbol | First 10-K | Second 10-K | Reason at both cutoffs | Reconciled / view replay | Evidence to check on resumption |
|---|---|---|---|---|---|
| MSFT | [2025-07-30](https://www.sec.gov/Archives/edgar/data/789019/000095017025100235/0000950170-25-100235-index.htm) | [2026-07-29](https://www.sec.gov/Archives/edgar/data/789019/000119312526323660/0001193125-26-323660-index.htm) | claim × 2 | — / both | Single common claim, deferrals and investment scope |
| TXN | [2025-02-14](https://www.sec.gov/Archives/edgar/data/97476/000009747625000007/0000097476-25-000007-index.htm) | [2026-02-06](https://www.sec.gov/Archives/edgar/data/97476/000009747626000059/0000097476-26-000059-index.htm) | unavailable × 2 | — / both | Capital expenditure and depreciation |
| PG | [2025-08-04](https://www.sec.gov/Archives/edgar/data/80424/000008042425000076/0000080424-25-000076-index.htm) | [2026-08-04](https://www.sec.gov/Archives/edgar/data/80424/000008042426000103/0000080424-26-000103-index.htm) | unavailable × 2 | — / both | OCI and equity distributions |
| UNP | [2025-02-07](https://www.sec.gov/Archives/edgar/data/100885/000010088525000042/0000100885-25-000042-index.htm) | [2026-02-06](https://www.sec.gov/Archives/edgar/data/100885/000010088526000037/0000100885-26-000037-index.htm) | unavailable × 2 | — / both | Equipment lease financing |
| CVX | [2025-02-21](https://www.sec.gov/Archives/edgar/data/93410/000009341025000009/0000093410-25-000009-index.htm) | [2026-02-24](https://www.sec.gov/Archives/edgar/data/93410/000009341026000078/0000093410-26-000078-index.htm) | unavailable × 2 | — / both | Impairments and equity income |
| CAT | [2025-02-14](https://www.sec.gov/Archives/edgar/data/18230/000001823025000008/0000018230-25-000008-index.htm) | [2026-02-13](https://www.sec.gov/Archives/edgar/data/18230/000001823026000008/0000018230-26-000008-index.htm) | unavailable × 2 | — / both | Finance subsidiary separation |
| CMG | [2025-02-05](https://www.sec.gov/Archives/edgar/data/1058090/000105809025000014/0001058090-25-000014-index.htm) | [2026-02-04](https://www.sec.gov/Archives/edgar/data/1058090/000105809026000009/0001058090-26-000009-index.htm) | unavailable × 2 | — / both | Lease split and share basis |
| JNJ | [2025-02-13](https://www.sec.gov/Archives/edgar/data/200406/000020040625000038/0000200406-25-000038-index.htm) | [2026-02-11](https://www.sec.gov/Archives/edgar/data/200406/000020040626000016/0000200406-26-000016-index.htm) | unavailable × 2 | — / both | Litigation tax effects |
| DHI | [2025-11-19](https://www.sec.gov/Archives/edgar/data/882184/000088218425000081/0000882184-25-000081-index.htm) | [2026-11-18](https://www.sec.gov/Archives/edgar/data/882184/000088218426000157/0000882184-26-000157-index.htm) | unavailable × 2 | — / both | Inventory and financing |
| WM | [2025-02-19](https://www.sec.gov/Archives/edgar/data/823768/000155837025001132/0001558370-25-001132-index.htm) | [2026-02-09](https://www.sec.gov/Archives/edgar/data/823768/000110465926012049/0001104659-26-012049-index.htm) | unavailable × 2 | — / both | Closure obligations |

MSFT local submissions selected the linked accessions for periods ending June 2025 and June 2026. Eligibility began 2025-07-31 and 2026-07-30. No intervening eligible amendment to either selected annual period appeared in that input. Local file times give only a retrospective receipt proxy (2026-12-23 19:13:59 UTC). Company Facts cannot establish dimension or single-class proof, so both views report `claim`. The other nine have no staged vintages, receipt times or verified amendment histories. `unavailable` describes the local source gap. No filing text, quote or provider export is distributed.

## Repeat the check

Use the [annual input contract](WATCH.md#annual-evidence-input) with a separate private output directory. Replace PATH with the staged source directory. Archive each summary locally before replacing it. Keep the store for replay.

```powershell
$symbols = 'MSFT,TXN,PG,UNP,CVX,CAT,CMG,JNJ,DHI,WM'
valuation watch --tickers $symbols --inputs PATH --as-of 2025-12-19 --out private/panel
valuation watch --tickers $symbols --inputs PATH --as-of 2026-12-18 --out private/panel
valuation show ID --out private/panel
```

Repeat the second command and check all ten IDs. Each first view reopened after the second run and all second-date IDs repeated. Withheld cases retry selection and validation. No forecast cache hit or priced replay is claimed for them. Policy `annual-flat-1`, methods `residual-1` and `fcff-1`, final display `assessment-2`. Windows source and installed suites each passed 290 cases at 7c41de8 plus 12 planner and 11 separate review cases.

## Controls outside coverage

- [Costco](CASE.md#lease-allocation-and-replay) passed the separate two-date conditional lease control, both endpoint bridges, reversal, restoration, original replay and all 16 preservation checks. Exact allocation still lacks support.
- [Reading International](PROVIDER-TRIAL.md) preserved its original, amendment and late-receipt distinction. Consolidated income alone still withholds common attribution.
- Private installed CLI exercise with ten invented symbols and two consecutive periods. Starting with `watch_demo.panel`, use calendar 2024 and 2025 and the cutoffs above. For zero-based row i, annual operating profit is 30+i then 32+i million, capital 110 then 120, ending shares 9 then 10 million, net debt 20 million and raw close 21+i then 25+i. Reduce prior-year assets and equity by ten and all prior share balances and weighted averages by one. At each of 8%, 10% and 12%, let N = 0.75 × profit and C = opening forecast capital. Independently discount X for two years with tail X/r at year two. Use X = N for cash flow or N − rC plus opening capital outside the discount sum for residual income. Carry enterprise value by (1+r)^(days/365), subtract net debt and divide by ending shares. Both paths matched both reported methods within $0.0000000001 per share at all 60 points. All 20 implied-income checks, ten first-date CLI replays and ten selection-only latest hits passed.

## Resume condition

Use [M9B](../ACCEPTANCE.md#m9b-real-filing-coverage) to acquire both vintages, actual receipt records, amendments and claim evidence. Collect the twenty matching raw closes and display permissions independently. Run each supported case as soon as its evidence arrives. Retain this first attempt and append new stage counts with their revisions. Use the same cutoffs, preserve the existing directory and run in a new location. Verify the latest eligible vintage, reconcile each pair of methods to one cent per ending share with independent arithmetic, explain each movement and residual, and check first-date replay and unchanged reuse. Keep any exceptions visible. The chapter audit is independent of this benchmark.

## M9B acquisition and independent checks

Use a private working folder. The [panel file](../examples/panel.csv) holds public lookup identities, with no financial values or issuer routing. Start with MSFT and TXN. Reserve PG before designing any mappings. Panel dates remain 2025-12-19 and 2026-12-18.

```powershell
python -m valuation.bundles examples/panel.csv STORE 2025-12-19 2026-12-18 --imports IMPORTS
```

Replace STORE with a new private snapshot folder and IMPORTS with the existing private directory of CIK-prefixed submissions files. Omit the latter argument when there are no imports. By default this reads local sources only. For a bounded fresh acquisition follow [SEC access guidance](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data), supply a real process-only `SEC_USER_AGENT` and explicitly append `--online`. One writer, direct SEC URLs, no redirects, one second between requests, 250 attempts maximum with limited backoff and a stop on access denial. Omit the flag to verify offline. Retain the files with their receipts. An independent copy of the manifest is needed to detect wholesale replacement. A saved submission with unknown original retrieval time stays marked unknown. Start in a new store for a new discovery vintage. Keep original submissions with their own hashes. Reusing an old submissions list cannot discover later filings.

The collector selects the latest eligible annual period from recent submissions. It checks the index form, period and New York acceptance time, captures the primary and discovered schema, standard linkbase files and extracted instance. Review older submission pages, other exhibits and unusual filenames separately. It keeps eligible amendments in order beside the base. An amendment requires scope review and cannot replace unaffected facts automatically. No network result is claimed until actual retrieval and offline repetition have succeeded.

**Initial local acquisition** · Both archived Microsoft submissions selections match the 10-K references above. Both lack private indexes and inline packages. For the nine other panel names both dates lack staged submissions and packages. No matching SEC identification was configured. Two attempted investor-relations sources declined access. No alternate identity or workaround was used. The offline manifest was identical on repeat. Verified all eight receipted files for each of the two [Reading filings](PROVIDER-TRIAL.md) with the new reader on private copies, including original and amendment index metadata. This control is outside the annual panel. Resume with permitted packages or an identified capture, confirm two annual vintages on at least two panel issuers and inspect amendments before counting acquisition as complete.

## Independent close acquisition

**M9B-03 · 2 of 20 dated close observations, 1 of 10 quote pairs, 0 priced assessments.** The earlier zero-input run is preserved above. Searched public EDGAR stock-linked disclosures for each symbol and exact New York session, including both dates for every panel issuer. Looked for explicit closing price or closing level statements in SEC filings after each session through December 30 of that year. Price checks are retrospective. A later pricing supplement cannot be claimed as evidence in hand at the close.

The [SEC reuse guidance](https://www.sec.gov/about/webmaster-frequently-asked-questions) permits reuse of EDGAR public filing content. Only dated closing facts from those filings enter this private research check. The [issuer split history](https://www.microsoft.com/en-us/investor/dividends-and-stock-history) and the annual references establish the security check for these two observations. Both concern Nasdaq-listed common shares in USD, after the last disclosed February 2003 split. This verifies the quote identity only. Accounting claim eligibility remains separate. No chart series, adjusted price, substitution of a nearby session, fee, subscription or public distribution of quotes.

| Session | Independent sources agreeing on the common close | Other nine symbols |
|---|---|---|
| 2025-12-19 | MSFT · [Morgan Stanley](https://www.sec.gov/Archives/edgar/data/895421/000183988225072381/ms12566_424b2-42610.htm) and [BofA](https://www.sec.gov/Archives/edgar/data/70858/000191870425022280/form424b2.htm) including dated strike definition | No verified pair for this session |
| 2026-12-18 | MSFT · [BofA](https://www.sec.gov/Archives/edgar/data/70858/000191870426039779/form424b2.htm) and [Citi](https://www.sec.gov/Archives/edgar/data/200245/000095010326019661/dp258970_424b2-us26t7615.htm) | No verified pair for this session |

```powershell
python -m valuation.market_observations examples/panel.csv RECORDS STORE 2025-12-19 2026-12-18
```

RECORDS is the private JSON array from a permitted bulk search export. Retain each query, symbol, ten-digit cik, ISO date, observed timestamp and `res` list (empty when missing). Each item holds the filing URL, exact short closing statement in `fragment`, actual UTC capture timestamp in `observed` and optional `dateproof` for an explicit strike date. No typed price cells. For a candidate, supply verified `instrument` metadata with symbol, cik, issuer_name, exchange, claim, currency, basis, identity_source, split_source, last_split, reviewed_through and reviewed. Use only US listed raw common closes after a reviewed split history. This is a reviewed source contract. The importer validates linkage and format, without certifying the reviewer's assertions or discovering every corporate action. Keep the export private. Search snippets alone without source checks cannot establish eligibility.

`market_observations.resolve` extracts the number from explicit dated statements. Two separate filer IDs and accessions must agree. A co-filer mirror of one accession is insufficient. STORE holds the source evidence and content-addressed outcomes. Repeated import on the private capture produced identical IDs. Both successful exact joins passed. Changing basis, date, claim, receipt timing, removing corroboration or introducing disagreement using the opposite session's observed amount failed closed. No issuer-specific parsing. The search is limited by filing language and index coverage. For the 18 remaining sessions seek a permitted raw exchange or broker bulk export including corporate actions, or additional corroborating public filings. Keep missing sessions visible. An imported quote is never authority to price a withheld claim.

## Coverage by stage

M9B-05 compares the actual watch outputs with the two independent sources. Run from a fresh private folder after the annual manifest and the market import. PANEL contains the fixed symbol list from `examples/panel.csv`. Use the same local SEC exports under IMPORTS. Select the JSON files named by the two acquisition commands above, including the market file under `STORE/market`. Preserve the surrounding evidence directories.

```powershell
$symbols = ((Import-Csv PANEL).symbol -join ',')
valuation watch --inputs IMPORTS --tickers $symbols --as-of 2025-12-19 --out first
valuation watch --inputs IMPORTS --tickers $symbols --as-of 2026-12-18 --out second
python -m valuation.coverage MANIFEST MARKET first/annual.json second/annual.json --out REVIEW
```

Open the printed private HTML page. Expand any issuer and date for stage outcomes, selected accession where available, blocking field and next step. The same ID names the JSON. Preserve both watch directories for immutable request checks. Two unchanged runs produced the same coverage ID. All stages use 20 sessions and 10 possible pairs.

| Stage | Passed dates | Passed pairs | What happened elsewhere |
|---|---:|---:|---|
| Package capture | 0 | 0 | 2 missing indexes, 18 missing submissions |
| Inline contexts | 0 | 0 | 20 unattempted without packages |
| Annual accession selection | 2 | 1 | 18 withheld without submissions |
| Common claim | 0 | 0 | 2 withheld, 18 unattempted |
| Reconciliation | 0 | 0 | 20 unattempted |
| Forward value | 0 | 0 | 20 unattempted |
| Independent close | 2 | 1 | 18 withheld |
| Priced assessment | 0 | 0 | 20 withheld |

Relative to the original run, MSFT gained two corroborated closes. Both dates for TXN, PG, UNP, CVX, CAT, CMG, JNJ, DHI and WM still lack reports and supported quotes. No price is applied to an unverified claim. A metadata match counts only as accession selection. Context extraction is unattempted until separate inline evidence is linked. The reporter does not infer that extraction from a successful provider view. It checks pinned view IDs, market evidence and symbol, issuer and date keys, and preserves multiple blockers. Failed attempts and unavailable evidence have distinct statuses. This independent quote check supplies no permission to publish prices.

## Bounded panel capture

2026-12-23 · On the unchanged installed 0.1.1.dev1 runtime, the identified acquisition retrieved **20/20 annual packages, 10/10 pairs** in one new private store. All 20 match the accession index links in the original evidence table. The 161 attempts included nine submission histories, twenty indexes, twenty inline primaries, twenty schemas, twenty extracted instances and 72 separately filed linkbases. Both Microsoft schemas embed the linkbases. Texas Instruments supplies them separately. The earlier MSFT submission file retained its original digest and unknown receipt time. This is retrospective availability only.

The independent check selected the latest annual end for each CIK before each cutoff from the submission columns, requiring both filing date and UTC acceptance date strictly before cutoff, then compared **all** base and amendment accessions for that end. Each had one base and zero eligible amendments in these histories. Index metadata tied on each capture. Verified all 161 receipts and member hashes. Repeating the offline command twice produced the identical manifest including original timestamps. No additional request budget was started. PG was captured without inspecting its financial facts for rule design. This replaces the acquisition counts above only. A captured package proves neither consolidated context nor common ownership.

## Verified inventory coverage

Use an isolated offline environment containing the installed project, EdgarTools 6.7.0 and lxml 6.2.1 for extraction and replay. The ordinary reporter still works without either optional package or the new argument. MANIFEST must remain in STORE beside objects. Use an empty INVENTORY directory per capture vintage. To restrict development to selected filings, pass an exact subset of the manifest rows to the extraction command, retaining all fields and their complete chains. Always report against the full manifest.

```powershell
python -I examples/inline_inventory.py STORE SELECTED_MANIFEST INVENTORY
python -I -m valuation.coverage MANIFEST MARKET first/annual.json second/annual.json --inventory INVENTORY --out REVIEW
```

Each link identifies one symbol and cutoff. Its content binds the full manifest row, accession order, receipt hashes, version and inventory IDs. A missing link is unattempted. An existing link with a changed binding, damaged object or nonreproducible extraction fails. Replay verifies the SEC index and every member offline, runs the pinned reader again and checks the entire numeric inventory. A valid extraction with a missing, conflicting, nil or unresolved control is withheld. JSON records the matched contexts, ordinals and units. HTML displays the source and inventory IDs. Keep original reports and inputs together and protect their hashes independently.

The stage checks undimensioned USD Assets and Liabilities at the reported end and NetIncomeLoss over the annual period. The quarterly control uses ProfitLoss over the quarter. All chain members must pass this scope. Partial amendment semantics still require separate review. A pass describes extraction of these controls only. It cannot establish economic equivalence, consolidation, class rights or completeness of every field.

**Development replay** · Using both earlier pinned annual views with the new manifest, acquisition passed 20/20 and contexts 4/20 (MSFT and TXN at both cutoffs). Sixteen were unattempted. Selection and quotes stayed at two each. The earlier claim, reconciliation, forward and priced counts stayed at zero. No new watch input was inferred. Two runs gave identical coverage IDs and identical HTML and JSON. Omitting inventory on the original sources reproduced the original coverage ID.

**Out-of-panel control** · Used the two [Reading filings](PROVIDER-TRIAL.md) at their first eligible dates, first the base, then the base plus amendment. Both context checks passed and common attribution was withheld twice. Compared report counts, inventory IDs, reasons and replay. Tested absent links, the wrong accession, a replacement member digest, damaged inventory and absent Assets controls on temporary copies. No Reading evidence entered a panel row.

## Normalization comparison

**Scope and reproduction.** Used the [four accession-specific inventories and statement columns](PROVIDER-TRIAL.md#annual-presentation-checks) only. M25/M26 denote Microsoft FY2025/FY2026, T24/T25 Texas Instruments FY2024/FY2025. The first of each pair is from the 2025 cutoff, the second from 2026. No overrides, cross-vintage substitution or PG observations. The local comparison retains each original entry, inventory digest, concept URI, context and axes, sign, scale, units, precision, ordinal, accession, eligibility and mapping output. A current rule set applied retrospectively does not establish historical availability of that software.

1. Keep current-year and closing US GAAP facts after cutoff selection. Compare [annual_feed.MAP](../valuation/annual_feed.py) with the [pinned generic reverse index](https://github.com/dgunning/edgartools/blob/ed06deb98588aaa418d5ce8d5ce6aff87901dd0e/edgar/xbrl/standardization/reverse_index.py) using `lookup("us-gaap:"+local_name, industry=None)`. Never invoke the merged company fallback. EdgarTools 6.7.0 returned candidate labels on 364/644, 373/676, 380/661 and 375/670 occurrences respectively, including repeats and dimensional facts. These are lookup counts, not usable totals.
2. Run [xbrl-normalize 0.1.0](https://github.com/asp53826/xbrl-normalize/tree/98dfa577da986c9e1c90556534ce194830e25110) offline on an accession-filtered Company Facts shaped projection of the **same** inventory. Restrict each concept to one unambiguous non-nil, matched, undimensioned USD value and period. Preserve actual filed, form, start, end and accession before calling `normalize`. Respectively 219, 231, 187 and 190 concepts qualified. Its newest-observation rule cannot cross accessions here. No inference from an optional missing mezzanine amount.
3. All three paths identified all five control concepts per filing. Each alternative total agreed with the original USD value and the displayed statement. The lightweight resolver returned all 20 directly and four zero balance errors, but drops context lineage and exposes none of the ten missing measures as a dedicated output. Its parent-equity fallback cannot certify total equity. The installed application likewise has no direct destination for any of the ten. The generic reader supplied useful candidates for OCI, issuance money and equity repurchases on all four. **Zero additional fields independently cleared solely by a label.**

**Field adjudication.** D = directly traceable, S = generic label available, R = relationship or component check needed, C = competing representation investigated, M = evidence missing, U = unresolved conditional applicability. S never authorizes selection. No missing quantity was verified as an inapplicable zero. Use the equity changes statement unless another locator is specified.

Field | M25 | M26 | T24 | T25 | Decision and evidence
---|---|---|---|---|---
minority | M | M | M | M | No matched separate competing claim. Positive parent balance and a zero balance residual alone cannot prove ownership. Require disclosure.
split | R | R | R | R | Corporate actions and comparative columns support consistent units on review. No automatic unit factor from silence.
issued_shares | D | D | R | R | Share note, shares. StockIssuedDuringPeriodSharesNewIssues versus StockIssuedDuringPeriodSharesShareBasedCompensation. T24 positive releases, T25 negative treasury change on TreasuryStockCommonMember. Neither has a usable generic label.
repurchased_shares | D | D | D | R | Same note. StockRepurchasedDuringPeriodShares versus TreasuryStockSharesAcquired. T25 component axis. Check against opening and closing positions. No weighted count substitution.
oci | D/S | D/S | D/S | D/S | Comprehensive income. OtherComprehensiveIncomeLossNetOfTaxPortionAttributableToParent versus OtherComprehensiveIncomeLossNetOfTax. Both tie to comprehensive less net in each presentation. Never add AOCI detail to its total.
issues | D/S | D/S | R/S | R/S | USD. StockIssuedDuringPeriodValueNewIssues on combined capital versus StockIssuedDuringPeriodValueStockOptionsExercised on disjoint paid-in and treasury components. Verify both, not just cash proceeds.
buybacks | R/S/C | R/S/C | D/S/C | D/S/C | USD. Retired value in capital plus retained earnings versus TreasuryStockValueAcquiredCostMethod. Cash paid differs from equity reduction on all four. The generic cash label also combines inflows and outflows. Reject it as the equity change.
direct | R | R | R | R | Include the compensation credit, subtract debit-oriented StockholdersEquityOther and separately track any DividendsShareBasedCompensationCash deduction. Confirm signs against displayed rows. No generic Other label. Never solve by balancing.
lease_inside | M | M | U | U | Lease note and discussion of interest expense. MSFT reports total interest and discusses financing expense but no numeric inside/outside reconciliation. TXN lacks the required annual tag. No automatic zero.
lease_outside | M | M | U | U | FinanceLeaseInterestExpense receives a broader interest label. Payment, expense and allocation differ. Require split proof before using either component.

Independently read the signed current columns. At reported million-unit precision four count rolls and four equity rolls tied exactly. MSFT declarations in retained earnings differ from the note total by USD 1 million on both dates. Keep each distinct. Note 15 also places the June dividend in other current liabilities at both closes. TXN basic income allocated to common differs from consolidated net after RSU allocation in both EPS notes. Do not use equity reconciliation to waive either gate.

**Reuse and costs.** Retain the MIT EdgarTools reader for the isolated evidence path, generic labels as diagnostics and the MIT lightweight resolver as an offline total check. No library code, rule set or data redistributed. [XUSSS](https://xbrl.us/why-normalize-data/) remains unmeasured. Inspected the [pinned notebook](https://github.com/xbrlus/xule/blob/c02f9c67be2a19271980ba866ec95fe120a80c03/2024-ugt-norm-xule.ipynb) and repository tree. The compiled 2024 rules match the first taxonomy year only. The notebook calls for Arelle 2.36.4, XULE 30044 and EDGAR 25.0.1. The isolated reader lacks this stack and its full offline taxonomy cache. No matching 2025 rules or separately confirmed rights for compiled rules and hosted normalized data were established here. The engine license alone is insufficient. No API account, hosted notebook, uploads, new application dependency or expenditure. See [reuse boundaries](REUSE.md#m9b-normalization-decision).

## Annual evidence adapter

**M9B-04 • partial, blocked on economic evidence.** The [adapter](../valuation/annual_adapter.py) applies the [comparison above](#normalization-comparison) to the original inventory. It stages private candidates under the annual feed contract. A valid candidate ledger alone cannot authorize a valuation. Legacy feeds and no-inventory reports retain their original path. Keep all outputs in new private folders.

Install the project wheel alongside the optional pinned reader (EdgarTools 6.7.0 and lxml 6.2.1) in an isolated environment. Use the offline [inventory procedure](#verified-inventory-coverage) for the selected annual rows. Leave the reserved holdout out of the extraction manifest. Supply the full original MANIFEST to the following commands. Use separate directories for the capture store and INPUTS.

```powershell
python -I -m valuation.annual_adapter MANIFEST INVENTORY --reviews REVIEWS --private-market MARKET --out INPUTS
$symbols = (Import-Csv examples/panel.csv).symbol -join ','
valuation watch --inputs INPUTS --tickers $symbols --as-of 2025-12-19 --out first
valuation watch --inputs INPUTS --tickers $symbols --as-of 2026-12-18 --out second
python -I -m valuation.coverage MANIFEST MARKET first/annual.json second/annual.json --inventory INVENTORY --out REVIEW
```

Review `controls.html` and `controls.json` before using `feed.json`. Existing different files require a fresh output location. Omitting `--private-market` allows forward checks without pricing. Coverage separately checks raw quote evidence. A permitted close can pass that check but never enter a valuation when the annual input fails. Amendment chains stay at review for scoped interpretation.

Optional REVIEWS is a private JSON object keyed by [key(entry)](../valuation/inline_inventory.py), the complete manifest row digest. Each value has string fields `source` (same digest), `observed` (timestamp at or after capture), `cover`, `operating_scope`, `common_rights`, `statements`, `split_history`, `last_split`, `through` and `security_id`. Use independently reviewed source references and the dates of the last split and end of verified history. This narrow path only accepts an unchanged basis, with the last split before the period and evidence through cutoff. The software checks binding and dates. A human must establish the meaning and completeness of the references. Keep those runs classified as assisted. No amounts or issuer mapping switches are accepted here. Without review, scope and split remain unresolved.

**Reconciliation rules.** Retain source ordinals, original sign, scale, precision and context in the private trace, together with the inventory digest, version, transformation and residuals. Compare exact reported units without filling missing positions. The joint axis and member must match the reporting taxonomy. Reject mixed segments, unsupported units, nil or quarantined candidates, differing alternatives and reused components. Distinguish the parent balance diagnostic from the full ownership identity. Even a zero residual at displayed precision leaves economic scope open.

- For MSFT, use the directly reported count roll and the two components of retirement cost. For TXN, compare issued less treasury at each end, require unchanged issued capital for this route and reverse the sign of the negative treasury release. Tie the signed equity changes independently to the face and notes. Cash repurchases differed from equity reductions in all four. Keep that difference outside the equity bridge. No derivation from the ending balance.
- The first pass withheld CAT twice for absent undimensioned `NetIncomeLoss`. Checked FY2024 and FY2025 statements of earnings and changes in equity (accessions 0000018230-25-000008 and 0000018230-26-000008). Only when that direct annual control is absent, test `ProfitLoss` less signed `NetIncomeLossAttributableToNoncontrollingInterest` against `NetIncomeLossAvailableToCommonStockholdersBasic`. Require matched USD periods, issuer and taxonomy. A nil or conflicting direct fact blocks the alternative. For the ledger, separately tie both derived parent and reported outside profit to `RetainedEarningsMember` and `NoncontrollingInterestMember` on the equity axis. Both dates tied. Removing each input in turn or reversing the loss sign withheld the extraction control. Conflicting share observations and outstanding dividends still block normalization.

**First two dates • field-level stopping points.** Against the [four statements](PROVIDER-TRIAL.md#annual-presentation-checks), opening-to-closing equity and gross counts, parent balance, income after tax and comprehensive income all had zero residual at disclosed precision. These are five partial checks per filing. No full claim passed.

Issuer | Remaining source or decision needed at both cutoffs
---|---
MSFT | No matched separate `income`, `minority`, `preferred` or `total_equity`. Verify the EPS numerator and competing claims independently. `payable` unresolved by tag and **positive** per Note 15. The note and retained earnings declarations differ by USD 1 million in each year. Resolve the difference and review distribution timing. The annual method requires zero outstanding. A total interest charge cannot populate `lease_inside` and `lease_outside`.
TXN | The EPS note allocates earnings to participating RSUs. Net less common income is USD 24 million then USD 28 million. The current single-claim path requires equality. Require an independently reviewed allocation method. `lease`, `minority`, `total_equity` and `payable` remain unresolved. Absence of a tag supplies no amount.
CAT | Signed attribution ties, but gross treasury counts conflict and dividends remain payable.
CMG | Changed issued capital in the first filing. No consistent gross count, debt or distribution evidence for both dates.
CVX | Parent balance residual and declaration difference. Review ownership, cash and debt scope.
DHI | Parent balance and tax residuals. Verify attributable earnings and operating profit.
JNJ | Parent opening and closing book, common numerator and operating profit unresolved.
UNP | Missing finance lease allocation and gross share changes.
WM | Conflicting outstanding counts and nonzero parent balance and tax residuals.
PG | Captured only. No inspection for rule design. Keep sealed until a development pair passes.

Only the first two issuers have dated rights, scope and split review here. Other rows are diagnostic, with examples of the remaining gaps. Exact input flags and residuals stay with the private controls. There is no ticker-dependent routing. No financial policy changed. A reviewed method for distributions or participating claims is a prerequisite for the respective cases. Do not substitute paid cash, replace earnings with an EPS approximation, force absent items to zero or move the benchmark date.

### Installed watch results for M9B-04

Run on the same two cutoffs, 2025-12-19 and 2026-12-18. Compared with the development replay above, contexts rose from four to 18, and selected annual records from two to 18. The first adapter pass staged 16. Adding the independently checked signed attribution brought both CAT dates into scope and left all 16 earlier ledgers identical.

Stage | Passed dates / 20 | Complete pairs / 10 | Other results
---|---:|---:|---
Acquisition | 20 | 10 | All captured
Verified context | 18 | 9 | Two reserved
Annual selection | 18 | 9 | Two withheld
Claim | 0 | 0 | 16 withheld, four unattempted (two conflicts and two reserved)
Full reconciliation | 0 | 0 | 20 unattempted
Both forward methods | 0 | 0 | 20 unattempted
Independent close | 2 | 1 | MSFT only, 18 withheld
Priced assessment | 0 | 0 | 20 withheld

Zero failed providers. Two runs in separate output directories produced identical JSON, HTML and view IDs. Read all 20 stored views and recomputed the coverage totals, pairs, inventory links and HTML against the JSON. Preparing all 18 staged records with quotes disabled returned the same evidence IDs and refusal reasons. No attempt to explain price or value movements is supported.

Separately reran the preserved [Costco case](CASE.md) with its original evidence. Both forward methods matched without price inputs across two dates, two lease treatments and three rates (12 checks). Also verified both reversals, attribution bridges, original endpoint, HTML and JSON and legacy replay. This outside-panel control cannot qualify a benchmark date. Keep M9B-04 blocked and preserve the holdout until the first pair passes.

## Reopening staged evidence

M9B-09. At 7280434, the [independent cases](reviews/7280434/acceptance_cases.py) had one pass and three failures. Rerun separately with `python -m pytest -q docs/reviews/7280434/acceptance_cases.py`. Use the [installed commands above](#annual-evidence-adapter) with retained private inputs and new output paths. This is a read-only check of the original filings.

The annual adapter now binds new staged records to the last receipt timestamp and a canonical digest independent of fact ordering. `admission` invokes the same review and split checks as staging. It compares class, security, basis, interval, review date, validity, accession, issuer, original controls and their inventory references. A digest detects accidental edits. It does not authenticate a reviewer. Validate references against the actual filings at staging and protect the originals separately. Older records lack the new receipt and digest, so checks on them are limited to the existing evidence. Older stored views replay directly. Unrelated feed formats retain their checks.

The actual producer inventory for `annual-inventory-1` follows. A producer may exist without a usable observation in a particular filing.

Fields | Evidence path and limits
---|---
assets, liabilities, book, total_equity, preferred, cash, investments, current, debt, payable | Closing USD instants in `DIRECT`. Parent and consolidated equity are distinct. Positive payable is excluded by policy.
opening, minority | Opening StockholdersEquity and closing MinorityInterest. No zero default.
net, income, operating, pretax, tax, lease, comprehensive | Annual USD durations in `DIRECT`. The signed attribution route for absent net requires independent checks. Common earnings differing from net block single-claim use.
basic, diluted | Separate weighted average share tags.
opening_shares, shares, issued_shares, repurchased_shares | `Ledger.stocks` uses direct or independently tied treasury movements.
oci, issues, buybacks, dividends, direct | `Ledger.equity` uses annual income and disjoint equity components. Separate cash controls.
split, scope_review | Dated review of unchanged units plus original statement and rights references. No automatic split inference.
lease_inside, lease_outside | Required for nonzero total interest. No verified production component mapping. Both gaps have individual recovery messages.

Private reproduction used each of the four reviewed filings in original and freshly staged form. In separate copies change issuer, accession, claim, security, start, expiry, basis, observed time, review completeness, through date, proof source, split context, rights and statement locator one at a time. All 112 variants failed admission. Intact variants retained their original accounting refusals. All 18 selected historical views replayed. `test_all_required_fields_have_individual_recovery` and `test_all_annual_recovery_steps_render_without_private_details` check specific and combined failures. Only allowlisted guidance enters watch HTML and JSON.

## Basic earnings and ownership

M9B-10. The [annual adapter](../valuation/annual_adapter.py) now verifies an EPS presentation against the same primary bytes and numeric inventory at staging. The [note reader](../valuation/annual_notes.py) does not take amounts from the reviewer table. Follow the [installed commands](#annual-evidence-adapter) and inspect `normalization.basic_role` in each private annual record. This assisted trace binds the version, source digest, exact tag, context, unit, locator, annual interval, class and row digest. The note and face can point to the same fact. They never contribute twice to earnings.

[Four filing controls](reviews/7280434/README.md#public-filing-checks) in USD millions.

Filing | Parent net | Signed adjustment | Basic numerator | Evidence
---|---:|---:|---:|---
MSFT 2025 | 101,832 | Direct equality | 101,832 | Note 2 numerator A, basic A/B, diluted A/C
MSFT 2026 | 133,749 | Direct equality | 133,749 | Same role in a separate accession
TXN 2024 | 4,799 | −24 | 4,775 | Basic allocation to RSUs, separate diluted section
TXN 2025 | 5,001 | −28 | 4,973 | Basic allocation to RSUs, separate diluted section

Both shared-tag numerator locators belong to the source IDs for gross net income. For the two-class disclosures subtract the positively tagged allocation once, using the signed presentation and independently tagged basic subtotal as controls. A zero participation residual explains history. It does not clear the common-income difference. Retain full parent net in the equity roll. All four reported count and equity rolls still tie. Weighted denominators are distinct from the closing count. Removing the numerator locator, changing its period, replacing its role, changing its unit or substituting a diluted locator independently prevented each of the four role confirmations (20 checks on copies).

**Scope correction.** This supersedes the parent and tax diagnostic labels in the earlier trial. Compare assets less liabilities to independently reported total equity, then subtract reported NCI to compare with parent book. Check senior equity separately. Compare pretax less tax to consolidated profit where supported and reconcile profit less signed outside earnings to parent earnings. Missing scope yields an unavailable control. Do not infer a zero NCI, a zero senior claim or total equity from cross-scope arithmetic.

Over 18 dates, ten consolidated balance checks, six separate parent equity checks, eight profit attribution checks and four consolidated tax checks tied. CVX, DHI and WM tie parent ownership on both dates with nonzero NCI. CAT ties attributable profit on both. None of these facts supplies class rights. In both MSFT and TXN years the explicit total and NCI evidence is missing under the supported path. TXN reports a zero preferred balance. MSFT requires issuer-side senior claim evidence. Preferred investments cannot supply it.

**For review.** Seek a dated statement or equity note establishing the whole group and each competing claim. Retain single-class abstention in the interim. For participation, compare a separately reviewed rights-based forecast with continued exclusion. A historical EPS haircut or an extra liability would misstate the allocation. Recommend modeling vesting, dividend rights, settlement and dilution together before allocating forward common value. No such policy is enabled.

## Obligations and lease review

M9B-11. Use the same installed wheel, optional reader and fresh staged [annual inputs](#annual-evidence-adapter). Supply only authorized local exports. No acquisition, analyst-entered amounts or opening of the holdout.

```powershell
python -I -m valuation.annual_checks INPUTS MANIFEST INVENTORY --quarterly FACTS SUBMISSIONS --out PRIVATE
```

The command checks the manifest key, primary and inventory hashes and reproduces the staged record. It stores separate content-addressed diagnostics under `PRIVATE/annual_checks`. Omitting the optional pair leaves the quarterly control unavailable. `annual_checks.vintage` checks each observation digest and applies filing availability before choosing a comparison. The private diagnostic store does not feed the engines. Replay original watch views with their original evidence and runtime. No migration of earlier reports is required.

**[Microsoft filings and quarterly references](reviews/7280434/README.md#microsoft)** • USD millions. Note 15, retained earnings and the cash flow statement are distinct evidence paths. Each displayed note total ties to its four nonoverlapping quarters. The following-quarter amounts were verified in the local accession-specific USD Company Facts and submission records. They are aggregate controls without a transaction ledger.

Observation | Equity | Note | Note less equity | June declaration | Annual cash | Following quarter cash
---|---:|---:|---:|---:|---:|---:
2025 as filed | 24,677 | 24,678 | +1 | 6,170 | 24,082 | 6,169
2025 as compared in 2026 | 24,677 | 24,676 | −1 | 6,168 | 24,082 | Same historical quarter
2026 as filed | 27,034 | 27,035 | +1 | 6,759 | 26,445 | 6,757

Both ingestion orders returned the original 2025 observation at the first cutoff and on the later filing date. At the second cutoff the comparison was available separately. Removing that accession restored the first observation, which replayed byte-for-byte. Changing the amount under its original ID failed. The changed declaration has no verified explanation.

June declarations were included in other current liabilities. The annual notes give August record dates and scheduled September payment dates, without proof of event-level cash settlement or security entitlement at valuation. Using the prior and current final declarations as **proxies only**, prior plus equity declarations less annual payments less current leaves −1 and −2. Using note totals gives 0 and −1. Actual opening and closing payable, documented adjustments and settlement remain unknown. The first zero cannot validate the proxy.

**Decision requested.** Retain exclusion pending a same-scope payable roll, revisions, dated settlement and entitlement evidence. A candidate alternative is to isolate an established distribution from operating liabilities, recognize it once in financial claims and extinguish it against cash on payment. The [case financing bridge](../valuation/case.py) ties capital and net debt before and after conditional immediate settlement for both disclosed June amounts. An attempted second deduction failed. This conditional identity does not approve the amount or override the zero-payable policy.

**Finance leases.** Annual expense was 1,417 and 2,547. Cash interest was 1,372 and 2,547. Nonoperating interest totals were 2,385 and 3,051. Management connects higher lease interest with interest expense and separately discusses capitalization. Neither the narrative nor identical expense and cash in the second year ties location. UNP also separates interest expense (5 in each year) from cash (6 and 4). No disjoint recognized expense locations were found. The annual adapter still has no supported positive split. Missing components, overlapping evidence, mixed periods and cash substitutions were rejected.

If all reported lease interest is expensed and the only uncertainty is operating location, the existing full-outside and none-outside endpoints give conditional MSFT operating profit of 127,111 to 128,528 and 152,690 to 155,237. These are classification sensitivities only. Require reconciled recognized expense, capitalized amounts, liability scope and separate inside and outside locations before subtracting the outside component. Prefer continued abstention over classifying the whole total below operating profit on narrative evidence. No endpoint is a valuation or price verdict.

## Bounded retry after annual review

Ran once against [290e8a5](https://github.com/prashsub/AccountingForValuation/commit/290e8a5b79338d1f5660098ac55946dcfaeeb573) with the original cutoffs (2025-12-19 and 2026-12-18). Used the clean installed application, stored evidence and the [adapter, watch and coverage commands](#annual-evidence-adapter) followed by the [private diagnostic command](#obligations-and-lease-review). No network data, new prices or changed policies. All 48 package source modules matched the installed build. The [independent review archive](reviews/7280434/README.md) is unchanged.

Stage | Dates passing / 20 | Complete pairs / 10 | Remaining dates
---|---:|---:|---
Acquisition | 20 | 10 | Existing manifest
Verified context | 18 | 9 | Two unattempted
Selection | 18 | 9 | Two withheld
Claim | 0 | 0 | 16 withheld, four unattempted
Full accounting reconciliation | 0 | 0 | 20 unattempted
Residual and FCFF forward checks | 0 | 0 | 20 unattempted
Independent close | 2 | 1 | 18 withheld
Priced | 0 | 0 | 20 withheld

No provider failures. At each cutoff there were eight claim refusals, one dividend conflict and one reserved issuer without staged inputs. All 18 selected accessions and inventory proofs match the original run. All 20 new views and the previous 18 selected views replayed. Repreparing the 18 selected documents without prices preserved evidence IDs and accounting refusals. No basis for a valuation change attribution. The two outside-panel Costco dates still pass all 12 price-independent endpoint and rate checks. They do not enter this matrix.

**Field changes and residual blockers.** Current-period common income candidates increased from four to six of 18. Both weighted denominators are present on 18, gross issuance on four, total equity on ten, NCI on eight and preferred balance on nine. Only four dates have assisted EPS roles, reviewed split basis and tied gross count and reported equity rolls. These are partial controls. Missing counts below refer to the adapter's required fields and review flags, separate from conflicting or unsupported evidence.

Issuer | Missing at first / second cutoff | Change or reason to abstain on both dates
---|---:|---
MSFT | 6 / 6 | Common numerator recovered on each date. Still need total equity, NCI, preferred, payable and both lease locations. Note conflict persists. Verified closes remain unused.
TXN | 4 / 4 | Both basic allocation bridges explain the gap. Missing lease total, payable, NCI and total equity. Single-class policy still excludes participation.
CAT | 14 / 14 | Gross share conflicts and outstanding payable. NCI nonzero in first year.
CMG | 15 / 19 | Gross movements and financing components unresolved.
CVX | 13 / 13 | Parent tie now explains NCI, which remains nonzero. Distribution difference persists.
DHI | 16 / 16 | Tax and attribution reconcile separately. Nonzero NCI, operating and share evidence gaps.
JNJ | 14 / 14 | Group equity ties. Parent book and operating scope unresolved.
UNP | 17 / 17 | Expense differs from payment. No verified location split or gross movements.
WM | 15 / 16 | NCI explains the parent gap. Competing claim and conflicting shares.
PG | Reserved | No inventory extraction or use in rule design.

**Smallest next review.** No selected date has both an admissible payable and supported lease treatment. Sixteen lack a directly matched payable and two report a positive one. Four have a nonzero lease total without a split, while 14 lack a verified annual total. No quote purchase can fix this. Prioritize evidence for a single class and the financing bridge before another run. For the closest priced case, review the signed disclosure revision, liability roll, record and settlement dates and ex-distribution price basis alongside an explicit lease classification. For the closest unpriced case, decide whether a participating-claim allocation is in scope and obtain its ownership and financing evidence. See the [earnings](#basic-earnings-and-ownership) and [obligations](#obligations-and-lease-review) alternatives. Maintain abstention until supported evidence or independent policy review changes a blocker. Do not open the holdout or repeat on unchanged evidence.

## Conditional common earnings

M9B-12 uses [ADR 007](ADR-007.md), the original M9B-04 attempt 2 inputs and the pinned optional reader in the installed environment. Use the matching build for each replay. No live refresh. For example, with the private paths from the [adapter run](#annual-evidence-adapter) and an empty local output folder, run

```powershell
python -I -m valuation.earnings INPUTS MANIFEST INVENTORY REVIEWS --rates 0.08 0.10 0.12 --out OUT
```

Append `--replay ID` with the printed filename stem and the original arguments. The same inputs, implementation, rights and report digest must still match. No access to old values through a failed replay. Keep private exports protected separately. A withdrawn right cannot retract an already exported offline file. Roll back by omitting the opt-in command and retaining the original wheel, inputs and directories.

The installed `annual-repeat-1` run produced four assisted historical EPS results across two issuers and two conditional references across one. Original operating eligibility remained zero. Common earnings candidates alone do not qualify. Both reported equity ties in the [independent controls](reviews/f619c10/README.md) reproduced from the combined capital, retained earnings and signed AOCI instants with zero residual. This is a cross-check on the parent total only. No preferred or minority zero was inferred.

Fiscal anchor | Public from | December cutoff | Basic EPS on weighted shares | Reference per ending share at 8% / 10% / 12%
---|---|---|---:|---
MSFT 2025-06-30 | 2025-07-31 | 2025-12-19 | 13.70 | 171.23 / 136.98 / 114.15
MSFT 2026-06-30 | 2026-07-30 | 2026-12-18 | 18.00 | 225.11 / 180.08 / 150.07
TXN 2024-12-31 | See pinned accession | 2025-12-19 | 5.24 | Withheld for participation
TXN 2025-12-31 | See pinned accession | 2026-12-18 | 5.47 | Withheld for participation

These USD references mechanically repeat the reported common numerator with a full net payout, fixed closing count and no other future book movement. No second interest or dividend deduction. They neither update through December nor predict sustainable earnings. The original disclosure differences and financing exclusions persist. Changing weighted for closing shares, role, source vintage, period, security rights, split attestation, duplicated facts, stale evidence or basis failed the respective controls. Removing all prices left the reference and ID identical. Removing metrics permission withheld the research.

## Reverse earnings evidence

M9B-13 • Append `--market MARKET` to the [conditional run](#conditional-common-earnings) using the original local-only manifest. `required-eps-1` asks what annual EPS would capitalize to that session's verified close at each explicit equity hurdle. Multiply the raw close by the rate and divide back exactly before display. The prior annual EPS uses weighted shares, with the fiscal date and age in days alongside the later price question. No extrapolation, growth inference, investment signal or operating rate.

Output | Eligible dates | Pairs
---|---:|---:
Assisted EPS presentation | 4/20 | 2/10
Fixed-share annual reference | 2/20 | 1/10
Price-implied EPS | 2/20 | 1/10
Original complete annual assessment | 0/20 | 0/10

Both MSFT sessions matched. Private controls verified six exact repricings and rejected 20 altered inputs, including mismatched date, class, currency, price basis, source and local terms. Revoking price permission made the report identical to a run without prices and prevented replay of the prior derived result. The original operating gate is unchanged. No raw price or implied EPS is distributed. Omit the market argument to disable this extension.

## Five mapping candidates

M11-01. Read only the pinned [EdgarTools JSON](https://github.com/dgunning/edgartools/blob/ed06deb98588aaa418d5ce8d5ce6aff87901dd0e/edgar/xbrl/standardization/gaap_mappings.json) (MIT, Dwight Gunning) and [company-fundamentals dictionary](https://github.com/john-friedman/company-fundamentals/blob/4356811d54a891f5ec8a681c9c6d92a3ecaa6cbd/company_fundamentals/mappings/mappings.py) (MIT, John Friedman). SHA-256 prefixes 837c45bbaae2 and 78830773640e respectively. No upstream execution, company fallback, copied rules or dependency. Read top-level JSON keys and use `ast.literal_eval(ast.parse(source).body[0].value)` for the tuple lookup. Use the five [Appendix A](reviews/2f939df/AFV-Penman-Normalization-Review.md#appendix-a--reproducible-mapping-check) differences only. Filter the original four inventories by namespace, current annual duration or closing instant, receipt, units and axes. Compare selected ordinals after `Ledger.reconcile` and `annual_checks.interest` to the original XML row identified by each locator.

Filing | Distinct AFV observations / 5 | Generic EdgarTools keys on observations | Additional dictionary matches | No current observation | Incremental verified
---|---:|---:|---:|---:|---:
MSFT 2025 | 3 | 0 | 3 | 2 | 0
MSFT 2026 | 3 | 0 | 3 | 2 | 0
TXN 2024 | 2 | 0 | 2 | 3 | 0
TXN 2025 | 2 | 0 | 2 | 3 | 0

Fourteen occurrences, ten distinct signals. Manually compared all four disclosures. No conflicting selected values, no incorrect AFV selections, no automatic adoption. Reject summing overlapping repurchase totals or repeated treasury balances. Retain new issues and repurchases as separate gross count movements, acquired treasury shares as a movement with the actual component axis when present, common treasury shares as a closing position and finance lease interest paid solely as a cash control. The later issuance comparative differs from the current amount. Reject the broader generic cash category as a direction selector and the nonoperating category for a participation allocation. The second dictionary separates cash directions but lacks that participation key. Candidate upstream test · preserve cash direction and separate basic participation from income classification. No contact.

Retain the optional filing reader and the accession-filtered xbrl-normalize control described above. No verified local SECFSDS dataset or compatible licensed XUSSS stack was identified. Neither was scored. External licenses do not authorize distribution of financial data or change this project's license.

## Output-specific uncertainty

M11-02 • `impact-1`. Append `--operating 0.10 0.25` to the [research command](#conditional-common-earnings) for this labeled operating-rate and tax stress only. Omit the argument to reverse the stress. No change to the reported numerator, annual equity reference, reverse hurdle or existing full-model checks.

Use the original role and weighted count for reported EPS. Require reviewed rights, no participation, a closing denominator and signed rolls for capitalization. Require the permitted matched session independently for the hurdle. An input that fails identity, date, role, units, sign, permission or source checks is unusable for its dependent result. The mandatory checks precede exposure analysis. No dollar threshold can override them.

The quarterly note amounts add exactly. For comparable additive facts only, the rounding diagnostic sums half the reported last place of each operand and total. It retains the signed residual. Overlapping intervals cannot reconcile equal-precision contradictory duplicates. Different disclosure roles remain separate regardless of size. Original note less equity was +1 million USD in each current column and −1 million in the later FY2025 comparison.

The one-time scale is about USD 0.000135 per ending share on both dates. It is not a bound on entitlement or the whole distribution. At the explicit stress inputs, persistent location risk relative to no outside deduction spans −1.43 to 0 and −2.57 to 0 USD per ending share respectively. Endpoints assume full expensing and unchanged liability treatment. These are estimated exposures, not adjustments. `envelope` combines disjoint groups by adding endpoint pairs, requires a joint range for shared inputs, rejects duplication and withholds for unbounded effects. The unresolved entitlement prevents an overall bound. No historical claim is filled from the result.

## Interim and annual earnings quality

M11-03 • `interim-net-1`. Append `--quarterly FACTS SUBMISSIONS` (local JSON paths, repeat by issuer) to the [offline command](#conditional-common-earnings). Repeat in a fresh output directory after extending the evidence. Compare one available, unamended Q1 to its exact prior start and equal-length comparative from the same filing. Tie that comparative to the original quarter. Use the next available day and the annual cutoff. Replays pin both export hashes. These are later captures filtered for availability, not contemporaneous archives.

MSFT, USD millions. Annual + September − prior September. At December 19, 2025 the parent bridge was 101,832 + 27,747 − 24,667 = 104,912 (0001193125-25-256321). At December 18, 2026 it was 133,749 + 36,629 − 27,747 = 142,631 (0001193125-26-436133). September closing vs quarterly weighted shares in millions were 7,434 vs 7,433 and 7,427 vs 7,426. No quarterly EPS addition, substitution of a stock for an average or automatic roll to December.

The later annual MD&A reconciliation (0001193125-26-323660, current column) supports 133,749 − 4,963 = 128,786. The analyst stress challenges recurrence of the investment gain after tax and reverses to reported annual income per closing share. No second tax deduction. Carrying the asset separately in a valuation would require removing its income consistently and accounting for any obligations and tax on realization. No assumption that the investment disappears. No use of this later explanation at the earlier cutoff.

Blocked on local primary quarterly basic numerator and allocation roles and the signed after-tax September reconciliations. The review's 8,256 and 134,375 remain checks only. Need source columns covering both periods and a verified reader before using them. No inference of sustainable earnings from Company Facts or a single adjustment.

## Common claim evidence

M11-04 • `parent-roll-1`. Run the [same command](#conditional-common-earnings) with separately reviewed locators. The four historical roles have opening and closing component checks and independent movement checks. See JSON `ownership` for ordinals against the pinned inventory, signs, reviewed references and split coverage. The original annual contract remains unchanged.

| Annual control, USD millions and million shares | Opening → closing parent | Gross share changes | Gross income → common basic |
|---|---:|---:|---:|
| MSFT 2025 | 268,477 → 343,479 | 7,434 + 31 − 31 | 101,832 → 101,832 |
| MSFT 2026 | 343,479 → 442,387 | 7,434 + 29 − 36 | 133,749 → 133,749 |
| TXN 2024 | 16,897 → 16,903 | 909 + 7 − 5 | 4,799 − 24 = 4,775 |
| TXN 2025 | 16,903 → 16,273 | 911 + 4 − 8 | 5,001 − 28 = 4,973 |

MSFT Part II Item 8 stockholders' equity, balance sheets, stock and EPS disclosures, cover and [common security rights](https://www.sec.gov/Archives/edgar/data/789019/000156459019027952/msft-ex416_464.htm) support the class, combined capital, retained earnings and AOCI presentation. TXN presents separate common capital, APIC, reported preferred value, retained earnings and AOCI less treasury. On both paths roll gross parent net income, OCI, issued value, equity retirements or treasury movements, declarations and direct credits net of debits including compensation. EPS allocations never reduce that roll a second time.

Removing the class reference fails all four restagings. Voting rights do not establish priority to capital. MSFT references to preferred stock in the fair value discussion concern investments. No verified current senior or temporary rights schedule, conversion or participation reconciliation and minority attribution accompanied these captures. TXN's reported preferred zero cannot clear separate participating rights. Other development pairs lack both supported movement rolls and assisted class reviews. PG remains sealed.

Blocked. Obtain a date-specific affirmative attribution or reviewed claim reconciliation covering those rights, tied to these component schedules and class locators. Require vesting, dividend equivalents, settlement and dilution for a participating forecast. Rerun this diagnostic and challenge a separate common allocation before allowing M11-05. Do not set preferred or minority to zero by subtraction.

## Entry policy controls

M11-06 • `entry-1`. [ADR 008](ADR-008.md) arithmetic lives in `valuation.purchase.evaluate`. It accepts **trusted prevalidated** internal results only. A caller's dictionary cannot authenticate a model or confer data rights. No external forecast loader or live screen is enabled. The [installed report](#conditional-common-earnings) passes no forecast and records INSUFFICIENT EVIDENCE on 20/20 rows. An optional `--margin` takes a decimal fraction, unset by default. No personal threshold is assumed.

`python -m pytest -q tests/test_purchase.py` checks a labeled 20% test policy, explicit zero, policy and price independence, signed comparisons, restricted/missing inputs, exact equality and perturbations at 40 decimal places using existing public demonstration arithmetic. GO includes equality. NO-GO can still have a positive discount. No rounded comparison and no upward tick adjustment. The switch value and other display ratios use 50 significant decimal digits. The threshold and distance use exact decimal arithmetic within the supported operand bounds. Changes group evidence, judgments, forecasts, price and policy separately.

Blocked on paired M11-05 scenarios and a verified model-to-close join. Require a contemporaneous bridge, stable forecast and judgment identities, reviewed scenario support, resolved comparable conflicts, matching security, split, units, session and replay permissions. Only then connect the evaluator to those results and the permitted price resolver, rerun the command on both dates, remove price access and test replay. The two permitted hurdle rows and policy unit tests count as zero completed investor decisions.

## Operating review

M11-07 • `operating-review-1`. Reproduce with the [earnings command](#conditional-common-earnings) and the matching quarterly exports. This diagnostic does not change eligibility. Amounts below are USD millions from the MSFT balance sheets, accounting policies, other income and investment notes, lease and equity disclosures for [2025](https://www.sec.gov/Archives/edgar/data/789019/000095017025100235/msft-20250630.htm) and [2026](https://www.sec.gov/Archives/edgar/data/789019/000119312526323660/msft-20260630.htm).

| Control | 2025-12-19 | 2026-12-18 |
|---|---:|---:|
| Short-term investments | 64,323 | 55,908 |
| Equity and other investments | 15,405 | 36,348 |
| Restricted within those lines | Unknown | 3,800 + 7,500 = 11,300 |
| Interest and dividends | 2,647 | 3,301 |
| Recognized investment gains or losses | −349 | 4,385 |
| Total nonoperating income | −4,901 | 10,697 |
| Operating + nonoperating → pretax | 128,528 − 4,901 = 123,627 | 155,237 + 10,697 = 165,934 |
| Conditional operating profit bounds | 127,111 to 128,528 | 152,690 to 155,237 |
| Following aggregate cash less last declaration | −1 | −2 |

The supplier restriction is a subset. Verify both balance sheet location dimensions, amount units, same primary paragraph, inclusion language, matching statement row labels and total. The noncurrent member is an extension. Its spelling alone cannot establish a classification. The residual balances 52,108 and 28,848 are neither proven surplus nor a separate item to add. The operating connection suggests reserving liquidity pending verification of ownership, recourse, release terms and related purchase commitments. Do not write off the investments or net unrelated supplier receivables against them. No backfill of the later restriction.

The income tie includes interest expense, derivatives, currency and other items. It does not assign investment returns or deferred and realization taxes to holdings. Require a consistent asset-level bridge before removing associated income and adding a separate after-tax value. Reconcile related obligations once. Do not combine the annual adjusted earnings stress with an unadjusted asset addition.

The [distribution discrepancy](#output-specific-uncertainty) remains signed by vintage. With reported cash alone and no investment offset, subtracting an equal obligation from cash and liabilities leaves net financing and operating capital invariant. This conditional conservation test cannot establish a payable, who was entitled or what settled. Require an opening and closing obligation ledger with entitlement and settlement evidence.

Lease endpoints assume all interest expensed with no overlapping deduction. No point follows from aggregate interest or payment. Require disjoint expense locations or independently reviewed bounds, including any capitalization. Until then, no matched MSFT residual operating income or FCFF conclusion. Keep the original eligibility gate. A new M9B-04 attempt requires materially new evidence or reviewed treatment addressing its ownership, classification and obligation blockers.

The separate Costco case replayed both original assessments and verified all 16 preserved files. The 10 and 11 statement checks, two lease endpoints per assessment, three rates each, 12 quote-independent matched operating, cash-flow and direct controls, attribution, undo and restoration passed. These are conditional outside-panel controls with no allocation point estimate. They do not count toward the MSFT pair.

## Coverage after M11 diagnostics

Same ten issuers, two historical cuts, original frozen receipts. A pair requires both dates for the same issuer. Research diagnostics and assessments are separate.

| Stage | Dates / 20 | Pairs / 10 |
|---|---:|---:|
| Existing annual package captures | 20 | 10 |
| Selected annual development evidence | 18 | 9 |
| Reviewed historical EPS and parent component and movement controls | 4 | 2 |
| Conditional annual reference | 2 | 1 |
| Permitted close and reverse hurdle | 2 | 1 |
| Interim parent arithmetic | 2 | 1 |
| Annual signed investment stress with reversal | 1 | 0 |
| Verified trailing common bridge with signed adjustments | 0 | 0 |
| Verified annual common book for M11 | 0 | 0 |
| Forecast-backed intrinsic range | 0 | 0 |
| Eligible purchase decisions | 0 | 0 |
| Original full operating and priced assessments | 0 | 0 |

MSFT and TXN are the four assisted observations. Only MSFT reaches the conditional reference, reverse hurdle and trailing parent controls. The annual stress uses FY2026. CAT, CMG, CVX, DHI, JNJ, UNP and WM have staged annual data without reviewed complete movement and claim evidence. PG is untouched after acquisition. No new acquisition or original retry. No actual quote values or derived price metrics are distributed.

## Rate identity and precision

M11-09. Reproduced two independent regressions at 9d45e4d before changing code. At precision one, normalizing 0.12 could replace the 0.1 scenario. At precision nine the repeated annual earnings calculation changed. The parser now accepts positive decimal strings, integers and Decimals up to the observation limit of 256 coefficient digits with exponent between −256 and 256 and adjusted exponent at most 256. It rejects unsupported values and equivalent rates. Use decimal strings for exact input.

Canonicalization, the forward denominator and reverse products use exact arithmetic. Only the reference division uses the historical 28 significant digits and half-even rounding. Rates remain distinct keys even if display values coincide. The research call and HTML formatter isolate their decimal settings. Replayed the private stored report under precision one, upward rounding and an inexact trap. Forward and reverse amounts and historical rows matched the previous wheel at the ordinary rates. The implementation fingerprint changes with the code. Preserve the matching wheel for exact historical runs.

## Source-bound common attribution

M11-04, second attempt • `reported-common-1` implements the opt-in [evidence method](ADR-009.md). Append `--claims FOLDER` to the [research command](#conditional-common-earnings) for a diagnostic. Use `--claims PATH/ID.json` to supply a private digest-named review manifest beside an existing `objects` store. Omit the option to disable. No changes to parent-roll-1 or the original valuation gate.

The cover registers the selected common security and exchange. Both MSFT statement sets reconcile the opening and closing capital, retained earnings and AOCI component balances to their individual movement statements. Compensation and signed other direct entries change capital, while retirements reduce capital and retained earnings separately. The historical diluted count includes 32m and 24m incremental awards respectively. Historical awards are no forecast. The two TXN allocations prevent a single-class conclusion before a class review can be applied.

The evidence key binds accession, primary digest, reviewed source, parent result, EPS role, cutoff, security, split, class, movements and current exhibit-index links. A separate analyst judgment must allocate each endpoint at filing precision. A trusted digest-named manifest maps those keys to records checked in `valuation.common_book.rights`. Each record has its own digest, dated scope, class, terms history, evidence of amendments and per-category conclusions with unique passage citations to both original instruments across each date. Receipt hashes and exact incorporation targets must match. Citation checks cannot authenticate an analyst's interpretation. Independent review remains mandatory. A reported allocation would still require separate economic analysis of awards, tax, payouts, conversions and claim priority.

Both annual exhibit indexes reference the [2016 articles](https://www.sec.gov/Archives/edgar/data/789019/000119312516782569/d305147dex31.htm) and the [2024 securities description](https://www.sec.gov/Archives/edgar/data/789019/000095017024087843/msft-ex4_26.htm), through items 4.26 and 4.24 respectively for the description. The earlier generic voting reference cannot establish current priority. The July 2025 8-K item 5.03 is associated with the bylaws in both indexes. Review its effect separately if relevant to the selected claim. Neither a capital sum nor the investment portfolio proves the outstanding preferred rights.

## Quarterly common evidence

M11-03, second attempt • `common-quarter-1`. The [bounded intake](../ACCEPTANCE.md#m11-quarterly-acquisition) found no matching holdings. Two requests in total retrieved the two primary documents. Originals, counters, digests, receipts and generated outputs stay private. All subsequent work was offline. No quote downloads, holdout inspection or use of review tables as runtime inputs.

Reproduce with the [installed command](#conditional-common-earnings) using local permissioned exports and the pinned optional reader. Append `--quarterly FACTS SUBMISSIONS --primary FOLDER/ID.json`. Omit `--market` for price independence. Use `--claims FOLDER` for ownership diagnostics only. Replay with the same arguments and `--replay REPORT_ID`. ID is the digest of the quarterly manifest, an array of objects with `accession`, `receipt` (Capture format) and `submissions` (SHA-256). Store by URL under the corresponding private objects directory. The annual source, reviewed roles, security and first-quarter alignment must already pass.

The two September 10-Qs supply Note 2, the balance sheet, stockholders' equity, cash flows and the management reconciliations. Use the [2025 original](https://www.sec.gov/Archives/edgar/data/789019/000119312525256321/msft-20250930.htm) for the earlier window and the [2026 original](https://www.sec.gov/Archives/edgar/data/789019/000119312526436133/msft-20260930.htm) for the later window. Conservative availability dates are October 30, 2025 and October 29, 2026. The reader matches local submission metadata, URL, issuer, period, accessions and hashes. It checks the current and prior physical columns, reported signs and units against inline facts transformed by EdgarTools and retains row locators. This route reads only the observed presentation. It does not claim the separate SEC instance checks of the annual inventory. A new format requires review.

| Control in USD millions except shares in millions | September 2025 | September 2026 |
|---|---:|---:|
| Annual common + quarter − prior quarter | 101,832 + 27,747 − 24,667 | 133,749 + 36,629 − 27,747 |
| Trailing common | 104,912 | 142,631 |
| Ending / weighted basic / diluted shares | 7,434 / 7,433 / 7,466 | 7,427 / 7,426 / 7,446 |
| Common capital / retained / AOCI | 110,964 / 254,873 / −2,761 | 119,571 / 354,795 / −3,857 |
| Closing parent book | 363,076 | 470,509 |
| Declared / cash paid | 6,764 / 6,169 | 7,277 / 6,757 |
| Issuer-adjusted quarter / comparative | 30,833 / 25,190 | 36,422 / 30,833 |
| Trailing investment sensitivity | Withheld | 134,375 |

The later after-tax change is −4,963 − 207 − 3,086 = −8,256. Removing the prior loss addback reverses its sign. Independent subtotal route · 128,786 + 36,422 − 30,833 = 134,375. Both quarterly presentations of the prior September agree. A retrospective analyst event applies the change once and the superseding event restores 142,631. The earlier annual report does not support the same adjustment. Do not backfill a later disclosure.

A persistence case would need recurring gains or replacement earnings. Excluding the effect still leaves investment capital and associated tax, income and obligations to assess. The reported and adjusted levels are controls only. A forecast requires economic ownership, explicit recurrence assumptions and distributions through the decision date. September books are parent balances, not December common books.

### Updated coverage

Relative to the [first diagnostic run](#coverage-after-m11-diagnostics), primary quarterly common flows and September parent movements now cover 2/20 observations, 1/10 pairs. A verified signed trailing adjustment covers 1/20, zero pairs. Earlier operating, forecast and price-screen counts remain zero. The two annual capitalization and reverse controls remain distinct from intrinsic value.

## Annual common allocation

The owner extended the bounded intake to the two incorporated instruments for this experiment. Two additional requests, four cumulative out of 30. No other issuer, PG or amendment fetch. Originals and receipts remain private. Reproduce with the [quarterly inputs](#updated-coverage) and `--claims PATH/ID.json`. Supply the digest-named mapping of snapshot ID to dated review beside the evidence objects. Use a directory instead to test missing rights. Recompute from source on replay.

Both annual exhibit indexes incorporate the 2016 articles (3.1, Article IV) and the 2024 securities description (annual index 4.26 then 4.24). The latter describes common and debt, voting and residual participation subject to preferences. Authorization of 100 million preferred is not issuance. Series terms must be filed before issuance. The original annual statements present the registered common class with contributed capital, retained income and parent AOCI. Each component independently rolls through issues, buybacks, compensation, other capital changes, declarations, comprehensive income and gross share movements. Award increments explain the diluted denominator. No separate reported allocation emerges from those statements, the reviewed rights or the EPS notes. July 2025 item 5.03 ties to the bylaw exhibit. Recheck the submissions vintage and event list for each period.

Reported MSFT common at filing precision, USD millions · June 2024 268,477 → June 2025 343,479 → June 2026 442,387. Parent scope excludes outside interests. This conclusion neither certifies legal absence of preferred or redeemable rights nor prices future awards. Withhold economic conclusions pending a separate bridge. TXN allocations of 24 and 28 still refuse the single-class path. Sixteen private refusal checks across the two dates included missing charter, stale URL, wrong class, missing category, changed event list, mistaken outside scope, altered hash and failed citation. Reported annual allocation coverage 2/20, one pair. Operating admission unchanged.

## Dated forecast trial

Run the installed private research command in the offline reader environment. Use a fresh output folder and the [verified holdings](#annual-common-allocation).

```text
python -I -m valuation.earnings INPUTS MANIFEST INVENTORY REVIEWS --rates 0.08 0.10 0.12 --quarterly FACTS SUBMISSIONS --primary PRIVATE/Q_ID.json --claims PRIVATE/C_ID.json --thesis PRIVATE/T_ID.json --out OUT
```

Use a directory for `--thesis` to identify eligible evidence keys before writing a separate, digest-named private review. Review the original annual and interim statements and the submissions index within the decision cutoff. The key binds the claim ID, interim roles, award table, cover stock, declared and paid flows, entitlement note and event list. Map each key to an object containing `evidence` equal to that key, `resolution` of `same-common` only after verifying continuity, and individual reasoned judgments in `class_scope`, `awards`, `events`, `financing`, `persistence`, `distributions`, `reinvestment` and `uncertainty`. This requires a trusted analyst. Hashes enforce identity, not judgment quality.

The policy object uses [common-reinvestment-1](METHODOLOGY.md#conditional-common-reinvestment) as `method`. For this trial `years` is 5, `rates` are the three decimal strings in the command, `awards` is `offset-at-annual-cost`, `oci` is `no-directional-drift` and `terminal` is `expire-low-flat-others`. Select `investment` of `retain` or `strip` and `stub` of `actual-365-cum` or `reporting-anchor` separately at each date. No terminal growth, investment recurrence or price is inferred. Add `--market MARKET` only with existing price permission. Replay with identical arguments and `--replay REPORT_ID`. Omit the thesis to disable. Preserve old wheels and outputs.

| Assisted stage | Dates / 20 | Pairs / 10 |
| --- | ---: | ---: |
| Annual common EPS roles including TXN | 4 | 2 |
| Reported common allocation | 2 | 1 |
| Interim common earnings and parent balances | 2 | 1 |
| Signed investment removal | 1 | 0 |
| Decision-date common forecast | 1 | 0 |
| Retrospective reporting anchor only | 1 | 0 |
| Installed two-date purchase workflow | 0 | 0 |
| Legacy operating admission | 0 | 0 |

**2025-12-19** · The recorded September declaration precedes November 20 entitlement and scheduled December 11 payment. The October 23 cover updates the share estimate. The 80-day bridge assumes even accrual and models the change in count. September Note 17 reports the October recapitalization. Keep the equity-method investment, ongoing funding and risk in consolidated economics. Do not add a separate gain or capitalize a purchase commitment. Retain the original trailing losses. Review the sensitivity to award costs, governance disclosures, investment returns and new distribution timing. This is an assisted conditional forecast pending review.

**2026-12-18** · The September claim is retrospective, with a distinct investment removal election, no October count substitution and no quote comparison. The 79-day bridge is blocked. The submissions index identifies 8-K accessions 0001193125-26-436149 and 0001193125-26-447173, prospectus 0001193125-26-437008, FWP 0001193125-26-439794 and filing fees 0001193125-26-442618. Index entries cannot identify settlement, seniority, conversion rights, proceeds or carry. Obtain permitted verified terms, reconcile any claim and financing impacts, rebind the assessment and rerun the command. Do not assume debt, equity or immateriality. The later annual comparative cannot change an earlier original distribution. No PG, operating retry, new quote, issue closure or policy adoption.

**Checks** · Original installation and fresh wheel, separate unpriced and priced runs, changed and missing judgments, suppression of rights, access loss, signed investment reversal, exact replay, Chrome at 1344 and 375 pixels. The existing entry evaluator was separately exercised on the one eligible date under the 20% test policy. This private check cannot complete M11-06. Twelve outside-panel Costco checks and both original assessments still replay. See [progress](PROGRESS.md#m11-05-attempt-1).

## Material event validation

**Correction to the dated forecast trial.** The earlier experimental December 2025 arithmetic and September 2026 reporting anchor are preserved. Neither qualifies as a new purchase input. The previous bridge trusted unresolved compensation text and item codes. Reproduced the failure on efd3c54. Both independent direct dividend controls passed before and after the repair.

Four prior request debits, seven missing primary documents, one linked indenture and two subsequently authorized governance primaries brought the cumulative count to 14 of 30. Both intake windows are closed. Separate owner approval covered only 0001193125-26-448357 and 0001193125-26-492053 for the additional check. Private receipts, observation times and content remain outside Git. No quote or PG acquisition.

The December 5, 2025 vote in accession 0001193125-25-311196 points to Proposal 4 of the October 21 proxy 0001193125-25-245150. Its attached plan (Annex A) takes effect March 1, 2026. The 226 million new shares of capacity supplement eligible carryover and returned awards. Tax withholding cannot replenish this pool. Vesting matters for dividend equivalents. Neither approval nor capacity itself issues shares. A director declining reelection and the subsequent advisory pay vote are separate 2026 events.

Use the existing private thesis command. Bind `event_review` to the snapshot, security, cutoff, observation time, original submissions hash and named source receipts. Reconcile the proposed terms to the original texts and document the economic effect. The application rejects missing terms and distinguishes a retrospective anchor, an experimental path and withholding. Replayed the old report with its original wheel. The new wheel replicated both arithmetic paths without authorizing a screen. Twelve private negative checks included a missing proxy, altered receipt, mismatched class, future filing, stale accession, unsupported treatment and unresolved status. No automatic policy adoption.

## Conditional December pair

The [material event correction](#material-event-validation) remains in force. The [new economic path](METHODOLOGY.md#reviewed-common-forecast) adds one assisted common forecast pair, 2/20 dates and 1/10 pairs. The original operating panel is unchanged. Keep TXN’s competing allocation, the separate Costco case and the sealed PG control outside these results. The September 2026 retrospective experiment is preserved separately.

| Decision | Dated bridge | Independent checks |
| --- | --- | --- |
| 2025-12-19 | 80 days from reported September book. Use October 23 count, original September declaration and November entitlement. Preserve trailing investment effects and assess the October affiliate agreement without adding a separate mark. | Re-read December approval and October terms. Earlier plan still active through transition. No new units on approval. |
| 2026-12-18 | 79 days from reported September book. Use October 22 count and original November entitlement. Elect after-tax investment removal. Use the correct 44-day financing stub. | Recheck active plan, segment recast, officer and shareholder dispositions. Tie issuance, calendar, proceeds and taxes. |

The October recast leaves the audited consolidated vintage intact. Check the [independent filing references](reviews/4c63284/README.md#the-2026-events). Preliminary and final supplements share a filename in different accessions. The final fee exhibit is not the supplement. Only one debt issuance enters the economics. Ten series tie to the November 4 indenture. USD millions · 25,000 face, 24,911.915 before estimated other costs, 24,877.215 estimated net. Debt at statement precision moves from 35,481 to 60,358 pro forma, leaving common capital unchanged. The eight fixed series carry 1,284.25 annual coupons. The two reset quarterly at compounded SOFR plus 35 and 53 basis points, subject to the floor. The first observation starts November 2. Use a conditional reset and reserve deployment proxy, not a later observed fixing. See the private schedule for the annual carry and maturity runoff.

Annual program cost plus separately disclosed withholding challenges the blended equity debit. The differences are +24 and −33 million respectively at the two annual disclosures. Keep them visible. Never equate tax shares with the gap between vested and issued counts. Compare base returns at both bounds, idle reserve and higher floating resets where applicable, and expiry, finite fade and persistence on every business path.

Reproduce with the [private command](#dated-forecast-trial) in a fresh folder. Use the original annual, quarterly, claim and inventory inputs. Add a newly pinned thesis with the [event review](#material-event-validation), including `terms_id` over the verified dispositions. Require `policy.method` and `economics.version` of `reviewed-common-2`, `actual-365-cum` stub, `program-plus-withholding` awards and `expiry-fade-flat` continuation. Retain the previously disclosed investment elections and rates. Record the settlement evidence ID, five fade years and the explicit economic elections checked in `valuation/common_forecast.py`. Verify both dates without a quote before using a market manifest. To undo the sensitivity, retain the original judgment, write a new digest-named thesis with the other supported investment election and replay each with its own inputs.

Source and installed unpriced reports matched exactly. The 12 private event tests, suppression of each of ten required documents and four definitive-supplement substitutions prevented unsupported comparisons. No holding, quote, report or derived purchase result is included here.

## Paired purchase demonstration

The [conditional December pair](#conditional-december-pair) now feeds the opt-in [ADR 008](ADR-008.md) screen. This is assisted local evidence for one issuer. All dates use the original ten-issuer denominator. Each pair requires both cutoffs from the same issuer. Stages overlap.

| Stage | Dates / 20 | Pairs / 10 |
|---|---:|---:|
| Annual basic EPS history | 4 | 2 |
| Conditional capitalization reference | 2 | 1 |
| Required EPS from a permitted price | 2 | 1 |
| Forecast-backed common equity | 2 | 1 |
| Compatible price comparison | 2 | 1 |
| Completed demonstration screen | 2 | 1 |
| Original operating benchmark | 0 | 0 |

Keep the same private inputs, rates and thesis as the unpriced run. Add `--market` with the original permitted manifest and `--demo-margin` to `python -m valuation.earnings`. Run `--replay` with the saved report ID and the identical arguments. The 20% margin is a demonstration only. Omit both margin switches to leave the personal screen unset. To test an explicit investor election, use `--margin` with a decimal fraction instead of `--demo-margin`. Keep the original wheel and report directory for earlier experiments. The source and installed CLI used the same observations. Price and policy updates preserved both forward identities. Replay matched exactly.

On each date, compare at the exact ceiling, at ±10⁻⁵⁵ around it, at the whole-cent floor and one cent higher. These perturbations test the arithmetic only. Remove price permission and recompute. Two common values remain with no price comparison, reverse requirement or verdict. Removing research permission also suppresses the common values. Restore the authorized inputs and confirm the same assessment. Reversing the later investment election reproduced the retained path, then restoring it reproduced the original. Suppressing the final supplement withheld eligibility. Browser checks compared all 20 rows, displayed schedules and price fields with local JSON, including keyboard expansion at widths 1344 and 375. Private materials and price-derived results remain outside this repository.

TXN still requires a participating claim forecast. The separate Costco control retained both original assessments and all twelve quote-free scenarios. PG remains sealed. This pair does not reopen the operating benchmark or authorize new financial defaults.

## Frozen forecast challenge

At f1a63bd the installed unpriced rerun reproduced the two earlier forward objects. Freeze the digest-named research result, input receipts, version, policies, class and assumptions before adding `--attribute` to the [private workflow](#paired-purchase-demonstration). Compare the intrinsic objects across builds, including snapshot, claimed rights, effective terms, forecasts and judgments. The report code digest changes when the analysis module is added. Preserve the original wheel.

The [attribution procedure](METHODOLOGY.md#frozen-common-attribution) reconciled all six values to direct distributions within a cent and reconstructed the original endpoints before rounding. Replaying the earlier path after the later one restored its full identity. All three bridges reconcile through investment and interaction terms with no unexplained difference. New disclosures raised the base. The reduced incremental return and investment removal partly offset the change. The financing estimate is conditional on the offering schedule and assumed deployment. A price-only perturbation changed each base gap by the perturbation and preserved every forward input and attribution. Price suppression removed gaps, hurdles and comparisons. No inference of forecast accuracy or price causation.

For the next challenge lock the unpriced endpoints before resolving either close. Use the three elected hurdle rates without changing explicit business flows, the existing expiry, finite fade and constant premium tails, and marginal returns from the original hurdle through the measured cap. Compare the latest interim declared payout ratio with the annual ratio, keeping reinvestment tied to distributions. Test the combination as well as individual changes. Recheck blended versus separate award costs, investment treatment, and absence of the incremental issue as a sensitivity only. Avoid R&D capitalization absent a verified surviving cohort and tax schedule. Bound any implied flat residual fraction by expiry and full persistence. Do not extrapolate the fraction or change the frozen forecasts to match the market.

## Conditional competition grid

Predeclared at fb00072. Use `--challenge` with the [private thesis command](#dated-forecast-trial) without a market manifest first. Preserve both `challenge.id` values and original intrinsic objects. Add the matching permitted manifest and explicit demonstration switch in a fresh output directory, then use `--replay`. Compare the forward and challenge objects exactly. Dropping the market removes the inverse and gap. The original screen and new sensitivities use separate identities.

Verified 54 combinations per date with both residual earnings and a separate payment calculation. All 108 reconciled before cent display. Nine later combinations exceed recent growth. Their stress label is important. Tested unique bounded inversions from each date's frozen expiry, finite and persistent values. Private comparisons record the actual inverse disposition and reversal threshold. These diagnostics made no change to prices, assumptions, holdings or the evaluation panel.

The dominant question is whether competition erodes excess returns after five explicit years. A longer-lived advantage could make the finite base conservative. The measured upper return applied to every retained dollar also assumes the business can scale unusually attractive investments. Neither a recent quarter nor the accounting bridge establishes that ability. The observed payout substitution had a smaller effect than duration at both dates. The withholding proxy and incremental debt sensitivities did not resolve this uncertainty.

No independent operating value is asserted. Supplier restriction and corresponding investment income, tax allocation and disjoint lease expense remain unresolved. An R&D asset requires contemporaneous surviving expenditure cohorts, supported useful lives, amortization and tax effects. No such schedule was verified, so GAAP remains intact. Earlier investment adjustment detail remains unavailable. The [method](METHODOLOGY.md#competition-and-reinvestment-challenge) defines the bounds and access controls.

## Development field baseline

See the [input dictionary](INPUTS.md). Original nine development companies, 18 dates, both December cutoffs. Derived separate digest manifests by the staged population keys before reading evidence. No reserved financial evidence. The original offline stage at cb5b2bd reproduced all 18 staged documents exactly. In the measured build use the same input directory, separate development manifest and market subset, quarterly and thesis evidence, `--demo-margin --measure` and a new output folder. Compare `measurement.population`, issuer, date and binding before comparing deltas.

| Use | Checked / required | First unresolved check by field |
|---|---:|---|
| Annual statement | 140 / 558 | 207 accounting, 197 mapping, 14 claim |
| Cash activity totals | 0 / 54 | 54 accounting |
| Basic EPS | 18 / 88 | 70 claim |
| Common attribution | 6 / 54 | 48 claim |
| Earnings reference | 32 / 90 | 58 claim |
| Quarter bridge | 12 / 108 | 84 claim, 12 vintage |
| Common forecast | 48 / 448 | 256 claim, 96 method, 32 vintage, 16 source |
| Price requirement | 28 / 108 | 80 matching |
| Entry comparison | 26 / 90 | 48 method, 16 matching |
| Original annual operating input set | 0 / 594 | 462 claim, 112 accounting, 20 mapping |

Of 558 statement slots, 304 were direct candidates, 29 derived, 10 zero, four reviewed split factors, 188 absent, eight conflicting and 15 unsupported. The 140 checks include 136 amounts or counts participating in tied identities plus the four reviewed factors. All 54 cash activity labels were present but lacked a cash roll here. No assumed zeroes. Earlier analyst scope judgments assisted four dates. Two dates had a complete forecast thesis. Active minutes and the number of individual historical interventions were not recorded. Do not infer savings from tag counts.

The conditional participation field left the denominator twice and two forecast-specific requirements were inapplicable at the earlier supported date. All other unresolved conditional fields remain. The original operating adapter separately refused 16 dates at claim admission and two at conflict. The separate common screen retained its one pair. The holdout and independent review gates are unchanged.

## Standardized statement trial

Ran the [offline exporter and local comparison](INPUTS.md#standardized-statement-comparison) twice with the same private development population. Source and installed exports agreed on all 18 accessions and 5,546 standardized statement lines, including abstracts and dimensional presentations. This is a local transformation of the original packages. No independent vendor export with usable vintage, provenance and redistribution terms was available. A local portable file round trip used actual reader output and matched its snapshot.

| Route | Fields with values / 846 | Exact equation ties | Financial diagnostics |
|---|---:|---:|---:|
| A · original filing | 541 | 89 | 40 |
| B · standardized only | 367 | 73 | 36 |
| C · standardized and targeted exceptions | 541 | 89 | 40 |

Each date requests the same 47 slots. Of 479 B gaps, 174 were available on A. These required original filing evidence, including 29 derived amounts or counts. The remaining 305 slots lack accepted observations on either route, including presentation alternatives. All 367 B selections agreed with A. There were zero known wrong acceptances or conflicting values among those selected. B alone supplied 36 matching diagnostics, comprising 18 consolidated net asset amounts, 12 cash-after-investing subtotals and six gross profit ties. C recovered four parent change measurements. The absence of a tie when inputs are missing is not a passed equation. The comparison looked up all 541 counterparts for validation. Actual saved manual time is unknown. No promotion to common equity or operating eligibility follows.

The first cash comparison used a broader disposal group concept. Two roll failures exposed that this item can share a provider label with the cash series without representing the same scope. Tie the native opening and closing restricted-inclusive cash series to its change instead. This yielded 17 cash rolls. A separate component test including exchange effects tied 12. No absent exchange effect was assigned zero. Never add the two revenue definitions, cost categories, exchange concepts or overlapping equity totals. Preserve the remaining cash gap.

Checked prior-period substitution, nonannual flows, additional amendment, wrong identity and accession, future availability, revocation, missing context, altered contents, units, scope, split basis and conflicting duplicates. Independent panel outcomes stayed frozen. See `measurement.records[].trial` in local JSON for field-level rejection and source attribution. Independent vendor testing still needs a lawful, segregated, historically versioned export.

## Portable earnings trial

The [additional annual path](INPUTS.md#additional-annual-common-presentations) reconciled two new issuers across both annual vintages. In each case consolidated profit less signed outside income, parent earnings and the affirmative basic common role agree. Weighted counts reproduce reported basic EPS to its original precision.

| Presentation | Earlier annual accession | Later annual accession | Scope |
|---|---|---|---|
| Formula with a dedicated basic common concept | 0000018230-25-000008 | 0000018230-26-000008 | Negative outside income increases parent profit. Explicit formula links numerator and denominators. |
| Common amount labeled within the basic section | 0000093410-25-000009 | 0000093410-26-000078 | Positive outside income reduces parent profit. Weighted counts required the note rather than the standardized face. |

Both later basic amounts declined. The history method requires no positive spread or investment election. A changed parent and a diluted denominator fail the controls. A verified participation allocation continues to require its own forecast, including when the treasury-share roll shows net issuance in one window and a decrease in the next. The two no-dividend disclosures in 0001058090-25-000014 and 0001058090-26-000009 establish payment history only. No positive payout was imposed and no zero declaration or common allocation inferred. None of the other annual filings establishes by absence that a special investment is economically inapplicable to a forecast.

The two new pairs do not establish closing common book, current award burden, subsequent events or a supported valuation. Next verify closing class rights, the reconciled equity and share movement schedules and dated interim evidence. For the other five development issuers lacking a basic result, first locate an unambiguous primary EPS numerator with weighted share and signed attribution evidence. Disabling the adapter restores the earlier path. In both reviewed forecasts a forced legacy arithmetic refusal preserved all three current paths. Restoring the historical control restored the original result identity.

## Development transfer results

Run the [installed comparison](INPUTS.md#measure-the-development-panel) with the same source bindings and original denominators as M13-01. The dates are 2025-12-19 and 2026-12-18. Attempted 18 of 20 dates and nine of ten pairs. Both dates within each pair reached the same stage. Two PG dates remain unattempted at every stage. No execution failures on attempted dates. Count an entire date as assisted when a review or manual claim determination entered the workflow, even at an earlier stage.

| Result | Unassisted dates | Assisted dates | Withheld dates | Unassisted non-MSFT companies on both dates |
|---|---:|---:|---:|---:|
| Standardized statement intake | 14 | 4 | 0 | 7 |
| At least one reconciled statement field | 14 | 4 | 0 | 7 |
| Annual basic common earnings | 4 | 4 | 10 | 2 |
| Conditional earnings reference | 0 | 2 | 16 | 0 |
| Common residual earnings forecast before price | 0 | 2 | 16 | 0 |
| Matched price | 0 | 2 | 16 | 0 |
| Demonstration decision | 0 | 2 | 16 | 0 |
| M9 operating eligibility | 0 | 0 | 18 | 0 |

- CAT and CVX advanced from statement checks to [annual common results](#portable-earnings-trial). Neither establishes a current common book and award schedule. TXN retains both assisted histories with a participation forecast gap. MSFT retains both assisted screens.
- CMG, DHI, JNJ, UNP and WM reached statement checks. Ten dates lack the accepted basic earnings role and denominator combination. The highest shared barrier after annual earnings is evidence of ownership, changes since the filing and an applicable forward thesis. Sixteen dates lacked matched price evidence. No inference about market availability or redistribution rights follows. No external vendor rights assumed.
- Of 88 basic EPS slots, checks rose from 18 to 34. All four additional dates tied numerator, both weights and basic EPS. No inferred allocation. Cash-flow checks rose from 0 to 36 of 54 because twelve complete change and exchange bridges validated all three components. Other original use totals stayed fixed. Eight original count conflicts remain, split evenly between opening and closing shares. Do not resolve those using weighted averages.
- No issuer-specific code or configuration changes for either additional company. Four of 18 dates consumed prior assistance. Active minutes, median minutes, manual source preparation effort and total interventions are unknown. No known false acceptances in the checked comparisons. This is a shared-source experiment. It cannot measure undetected filing errors.
- Removing the additional annual results restores the four prior histories. The [statement trial](#standardized-statement-trial) tested amendment isolation. An unavailable provider arm affected its own coverage without altering independent results. Substituting the reserved identity failed the manifest check. The complete offline rerun reproduced the same report.

### Field reuse

Each field below has 18 required checks. Read the first number as the observed reuse numerator over 18. The remaining columns separate targeted filing work from unresolved or absent evidence. Different definitions may be alternatives. A recovered slot alone does not certify an equation.

| Field keys | Standardized and corroborated | Filing exception | Missing |
|---|---:|---:|---:|
| `assets`, `cash_change`, `cf_financing`, `cf_investing`, `cf_operating`, `liabilities`, `resources`, `tax` | 18 | 0 | 0 |
| `all_cash`, `opening_cash` | 17 | 0 | 1 |
| `net` | 16 | 2 | 0 |
| `basic`, `diluted` | 14 | 4 | 0 |
| `comprehensive`, `pretax` | 14 | 0 | 4 |
| `operating`, `sales` | 12 | 0 | 6 |
| `cost_goods` | 10 | 2 | 6 |
| `total_equity` | 10 | 0 | 8 |
| `preferred` | 9 | 0 | 9 |
| `exchange_continuing`, `gross`, `outside`, `revenue` | 8 | 0 | 10 |
| `debt` | 6 | 2 | 10 |
| `gross_profit` | 6 | 0 | 12 |
| `current` | 4 | 4 | 10 |
| `cost`, `exchange`, `investments` | 4 | 0 | 14 |
| `income` | 2 | 4 | 12 |
| `payable` | 2 | 0 | 16 |
| `cash`, `oci` | 0 | 16 | 2 |
| `book`, `buybacks`, `dividends`, `opening` | 0 | 14 | 4 |
| `opening_shares`, `shares` | 0 | 13 | 5 |
| `minority`, `repurchased_shares` | 0 | 8 | 10 |
| `direct` | 0 | 6 | 12 |
| `issued_shares`, `issues`, `lease`, `split` | 0 | 4 | 14 |

## Frozen development run

Reproduced [the development matrix](#development-transfer-results) after both adapter changes. The private JSON and HTML were byte-identical across two isolated builds and matched on replay. Independent rational arithmetic reconstructed both annual pairs from profit less signed outside income, verified parent attribution, checked the basic and diluted weights and reproduced all four EPS amounts at filing precision. The two [standalone cases](INPUTS.md#onboard-one-development-company) reproduced results and refusals. All 12 outside-panel Costco forward comparisons passed. No new operating pair.

Freeze [88d59d4](https://github.com/prashsub/AccountingForValuation/commit/88d59d49c062009a3929e99bcb0d8cb548631d90) before any holdout use. Git tree `32e695af7825837ee99c76c4292d2d4d9fa8d482` captures `valuation` and `2f7e1f9f6fe0824ffca88804673640e4a71ea08b` captures `examples`, including the panel. Reproduce with `git rev-parse 88d59d4:valuation 88d59d4:examples`. The installed `valuation.history.revision()` is `6d5c6ca5893670f2633ced511e9c0eb1ce41c7378859bbb642fa0d81dd37cb72`.

- `annual-inventory-1` and `edgartools-generic-6.7.0` supply observations. Use the [per-field decisions](#field-reuse) and the same `historical-basic-1` presentation tests. Preserve the four original assisted rows and all missing inputs.
- `common-screen-2` uses `reviewed-common-2` and `entry-1`. Retain the [dated elections](#conditional-december-pair), 8/10/12% hurdle tests, five explicit years, five-year fade, expiry and flat alternatives. Preserve the demonstration-only downside policy. The [economic challenge](#conditional-competition-grid) stays separate. No policy was promoted.
- Private digest-named freeze receipt covers the wheel, interpreter, package versions and content hashes, original population, staged and standardized data, rule bindings, each dated policy, judgment, event and forecast input hash, reports and replay IDs. The Windows Python 3.12.16 environment fingerprint across 44 distributions including tools is `155a7fa5850f935f4a8e7de4e35dd7eb022d98f5a32f5071ae714f37dbf19dd0`. It identifies this installation only. Hash installed files by relative distribution path with SHA-256, excluding bytecode, out-of-tree scripts, RECORD, direct_url.json and INSTALLER. Use `history.digest` over each path-to-hash map and then over lowercase distribution name to [version, map digest], first installed occurrence in import order. Key versions were EdgarTools 6.7.0, lxml 6.2.1, DuckDB 2.0.1, tzdata 2026.6 and pytest 9.2.0. Compare hashes before future use. Preserve prior wheels and evidence if anything changes.

### Operating eligibility after the freeze

Relative to [M9B-04 attempt 2](PROGRESS.md#m9b-04-attempt-2), new evidence changes specific outputs as follows.

| Dependency | New support | Minimum remaining evidence or reviewed treatment |
|---|---|---|
| Ownership and changes | [Common attribution](#source-bound-common-attribution), two dated MSFT claim reviews, interim counts, stock plan and financing review support conditional common forecasts. Four further basic results improve income coverage. | Establish all competing claims and their asset, income and tax allocation for the operating bridge. Annual EPS cannot settle ending ownership. TXN requires an explicit participating-claim policy. Preserve conflicting share counts. |
| Distributions | [Distribution review](#operating-review) reconciles the signed revisions and quantifies following cash differences. The December forecast models holder entitlement. | Verify opening and closing payable, entitlements, revision, forfeiture, settlement and remaining obligation by class, with the corresponding price basis. Neither aggregate cash nor a small difference settles the obligation. |
| Leases | [Recognized versus cash evidence](#obligations-and-lease-review) permits location bounds. Expense and cash differ in multiple filings. | Obtain a disjoint bridge from recognized interest to operating and nonoperating locations, capitalization and liability scope. No standardized field establishes that split. |
| Operations and financing | [Operating review](#operating-review) identifies a supplier restriction within reported investments and ties aggregate income. The new issue is counted once in the dated equity bridge. | Verify recourse, release conditions, required liquidity, matched investment returns and taxes before removing earnings or adding surplus. Reconcile operating capital, net financing and distributions, then independently match operating and equity methods. |

Keep M9B-04 blocked with its original prerequisites. There is no date with both a verified distribution roll and supported lease split. Do not repeat unchanged inputs. Resume only on evidence or independently reviewed treatment resolving the relevant dependencies. M9B-06 still requires that proof. Keep the first PG result before any tuning, even a refusal, and require a fresh unseen test after rule changes. Neither ten-company acceptance nor priced benchmark has passed.

## Blocking inputs

Append `--blockers` to the [development command](INPUTS.md#measure-the-development-panel) in a fresh folder. The versioned diagnostic reads the same verified inventory and original comparison. In local JSON, `blockers.dates[].needs` contains inclusion-minimal sets of missing evidence for each route. An empty set means no missing bundle at this stage. `ranking` counts dates once for each proposed bundle and checks both dates for each newly completed pair. Do not sum overlapping alternatives. This is a conditional upper bound assuming every new source, classification and identity passes. It grants no admission.

| Generic scope across 18 dates | Slots | Corroborated | Filing | Gap |
|---|---:|---:|---:|---:|
| 32 candidates | 576 | 367 | 22 | 187 |
| 15 exclusions | 270 | 0 | 152 | 118 |
| 47 fields | 846 | 367 | 174 | 305 |

Intersect `FIELDS` with both native `TAGS` and normalized `LABELS` and subtract `BROAD`. The 32 candidates cover recognized statement roles only. The denominator matters. Corroboration reached 367/389 observed candidates, 367/576 candidate slots and 367/846 total slots. Of 174 filing resolutions, 44 cover broad cash or opening/closing parent book labels. Another 108 cover the 12 excluded keys without a direct pair of mappings (lease, minority, OCI, distributions, buybacks, issues, direct changes, opening/closing shares, issuance and retirement counts, split). Together these explain 152/174. The 22 within scope cover basic and diluted weights, common and parent income, current and long debt and goods cost. No issuer overrides.

Two views of the same 305 gaps:

- Mapping scope. Among 187 candidate gaps, 183 lack the direct tag in the retained inventory and four cost concepts appear outside the requested context. Among 118 excluded gaps, ten require disambiguating broad labels and 108 have no direct mapping. Missing tags do not prove absence from the narrative.
- Economic use. Forty gaps have another layout present in a revenue, cost or exchange group. Test each equation separately. Eight opening or ending share conflicts remain, 15 transformations are unsupported, 188 annual slots have no accepted observation and 54 additional diagnostic slots lack accepted disclosures. None implies zero. Four proven inapplicable uses are counted separately in the dependency ledger (two allocation checks, one adjusted anchor and one financing schedule).

| Independent opportunity | Additional dates / 18 | New pairs / 9 |
|---|---:|---:|
| Gross profit with matching cost and revenue already present | 8 | 4 |
| One supported exchange definition with the rest of the bridge present | 5 | 2 |
| Affirmative basic note with signed parent tie available | 4 | 2 |
| Any single key for common book, price-free forecast, entry or M9 operating | 0 | 0 |

Larger bundles can cover more rows but require different evidence. Gross profit plus one matching cost definition reaches at most 12/18 dates and 6/9 pairs. The missing exchange and both restricted-inclusive cash balances together target 6/18 and 3/9. Four missing equity movement roles together target 8/18 and 4/9. The alternative reviewed allocation and income route targets 10/18 and 5/9 basic histories. No historical role establishes a claim roll. The quarterly, rights and matched price bundles are separate. TXN's participation remains outside the single-class method. Unverified restrictions, settlement and lease location still prevent the [original operating proof](#operating-eligibility-after-the-freeze). No M9B-04 retry.

Across all 40 accepted statement diagnostics, removing one required observation per result disabled that result and restoration recovered identical amounts and ties. Prefer testing the normalized path on complete net asset and cash bridges before changing mappings. This audit changes no economic estimate.

A second pass withdrew and restored every observed C slot separately (367 standardized and 174 filing). The resulting losses of an already reconciled diagnostic were 84 cash, 54 net asset, 18 gross profit and four parent-change dependencies from standardized observations, plus 28 parent-change dependencies from filings. These are repeated losses against the same 40 outputs. Every lost diagnostic identified the withdrawn key as a repair. The full operating shortfall was checked against all 18 original staging ledgers. Removing each of five required observations on each of the four additional annual basic results caused 20 refusals and exact restores.

To repeat the slot test in the installed interpreter with a currently authorized local report, set `report` to the pinned research JSON object and run:

```python
from valuation.blockers import statement_gaps
from valuation.statement_comparison import calculate

for record in report["measurement"]["records"]:
    arm = record["trial"]["arms"]["C"]
    for field, cell in arm["cells"].items():
        if "value" not in cell:
            continue
        changed = arm["cells"].copy()
        saved = changed.pop(field)
        remaining = calculate(changed)["metrics"]
        for output in arm["metrics"].keys() - remaining.keys():
            assert [field] in statement_gaps(changed)[output]
        changed[field] = saved
        assert calculate(changed) == arm
```

## Normalized statement execution

`statement-first-1` uses the [opt-in command](INPUTS.md#normalized-statements-first). All 18 development dates reproduced the same consolidated net assets. Twelve reproduced cash after investing and eight tied attributed parent income. The latter eight are comparisons with the original income equation, not eight more basic earnings histories. Both CAT and CVX dates passed all three checks. CAT required a signed allocation bridge on both dates. CVX had a direct parent role. No new manual selections, no measured wrong acceptances among 38 matched results. The same filing underlies both readers. No independent vendor accuracy claim.

| Observed execution over 18 dates | Frozen field comparison | Narrow normalized run |
|---|---:|---:|
| Export files including seal | 19 | 19 |
| Development manifest | 1 | 1 |
| Inventory links and objects | 18 + 18 | 2 + 2 |
| Primary documents opened | 18 | 0 |
| Annual inventory indexes | 36 | 2 |
| Full ledger reconciliations | 36 | 0 |
| Original comparison snapshots | 18 | 0 |
| Logical evidence bytes read | 103,498,883 | 9,754,123 |

Instrumented Python file opens by source directory and counted call sites in the isolated reader environment. Both measurements start after loading the shared 733,603-byte staged feed, with existing receipts and upstream export. The original measure also checks more fields and annual roles. The narrow path avoided 93,744,760 logical bytes in this comparison. Both targeted exceptions still read and index their whole inventory. No claim about operating system cache hits or wall time. Repeating the narrow run read the same files. There is no additional warm in-process saving.

Recreating the generic export offline consumed 18 package parses and 100 member reads (129,282,742 bytes including its manifest), yielding the identical seal. Both comparison workflows require this work on a cold export. Prior staging, native capture, source review and generation of the original inventories have not been eliminated. No measured saving on acquisition, upstream preparation, analyst time or complete valuation.

Disabled original snapshot construction, primary extraction and full ledger reconciliation during the new run. Checked 203 adverse conditions including revisions, withheld permissions, altered values and units, lost scope, duplicate conflicts, missing totals and unavailable targeted evidence. Separately rejected ambiguous presentation signs. The eight prior share conflicts remain outside these three outputs. Source, installed wheel, offline replay and restoration of the full original comparison agreed. Zero extra eligible forecasts.

## Annual anchor attempts

M14-03 remains blocked. The [additional annual basic results](#portable-earnings-trial) justified a second look. Before valuation, CVX ranked ahead on the explicit parent column, preferred disclosure and gross treasury schedule. CAT required a component reconstruction and a precision check. No close, market target, bespoke mapping or assumed award treatment was used. Two issuer-level manual evidence reviews, four annual documents, no new numeric judgments or new forecast policies.

| Evidence at year end | First knowable | Reconciled result | Remaining forward issue |
|---|---|---|---|
| CVX 2024-12-31 | 2025-02-22 | Parent and outside roll, gross purchases and reissues | Original class instruments, trust share rights and economic settlement |
| CVX 2025-12-31 | 2026-02-25 | Same controls including acquisition issuance | Revised charter, acquisition versus recurring issuance and award treatment |
| CAT 2024-12-31 | 2025-02-15 | Signed parent components, acceleration settlement and reported counts | Charter, preferred allocation and dividend equivalents |
| CAT 2025-12-31 | 2026-02-14 | Signed components and reported counts | Same class checks, vesting, forfeiture and net delivery |

The cutoff labels identify the development pair. The economic anchors are the fiscal ends. Information from the later filing did not enter the first annual calculation. Receipt timing and the existing availability rule still apply.

- Compare CAT Statements 3 and 4. Issued less treasury agrees with the rounded outstanding figure at its reported precision. The exact purchases of 23,417,282 and 14,078,415 reproduce 23.4 and 14.1 million. Exact deliveries and purchases reconcile both end counts. Filed precision controls use less than half a reported unit and reject ambiguous ties. The legacy conflict record stays intact. The equity roll retains compensation and the earlier accelerated settlement separately. The later forfeiture language does not resolve historical economics retroactively.
- Compare CVX balance sheets, equity columns and common share schedules. The group cash declaration exceeds the parent column by the outside allocation in each year. Stock dividends remain separate. Both reported share rolls tie including a later acquisition. Treating acquisition shares as recurring employee issuance would distort replacement costs. The benefit trust is included in issued shares. Historical EPS treatment alone does not prove economic participation. Cash declaration, payment and liability settlement remain separate.
- Both cases require the original in-force instruments and amendments for each opening and closing date under [ADR 009](ADR-009.md). The retained 10-Ks link to other accessions. CAT points to 0000018230-21-000039 and 0000018230-20-000056. CVX points to 0000950134-08-014499 and 0000093410-20-000010 and replaces the charter reference with 0000093410-25-000024 in the later filing. The authorized annual packages and retained class receipts lack those targets. Links and the explicit CVX unissued preferred disclosure do not establish all rights.
- Resume first with verified historical instruments and amendment coverage, then split history and class-specific award, withholding, settlement, distribution and dilution evidence. Require affirmative applicability checks on financing and adjustments. Preserve reported earnings without a new optional tax adjustment. Do not extrapolate issuance costs or assume zero competing claims. Only after common allocation and the economic bridge pass should an independent annual thesis supply incremental returns, payout, reinvestment, hurdle and continuation. No new capital charge, residual path, sensitivity, dividend parity or purchase result is claimed.

Use `python -I -m valuation.earnings INPUTS DEVELOPMENT_MANIFEST INVENTORY REVIEWS --rates 0.08 0.10 0.12 --annual-anchors --out NEW_PRIVATE_FOLDER` with the [segregated files](INPUTS.md#onboard-one-development-company). Replay with `--replay ID`. Rates are existing command inputs for references only. To check the reviewed December forecasts in the same panel, append the original operating, quarterly, claims, primary, thesis, statements and development arguments from the [panel command](INPUTS.md#measure-the-development-panel). Omit market, priced baseline and demo margin. Annual controls reject market input.

This run adds four component and gross movement checks across two presentations, zero additional annual forecast dates and zero new pairs. Sixteen evidence withdrawals independently suppressed the affected controls. All nine companies stayed in the unpriced run. Keep the two assisted December paths and TXN refusal separate. No M9B-04 change or PG test.

## Growth challenge

Use the installed [dated forecast workflow](#paired-purchase-demonstration) on the segregated 18 dates with `--residual-growth` and a fresh output folder. The flag includes the original challenge. Re-run with the same options and `--replay ID`. The [separate inverse](METHODOLOGY.md#reverse-residual-growth) is conditional on a fresh permitted match. Removing market access drops both inverse questions and comparisons. It preserves all business paths, the finite extension and all 108 grid results.

The two five-year schedules reproduced expiry, fade and flat continuation in the independent review with unchanged financing. `finite-competition-1` then carried the same payout, replacement and incremental return for another five years, through year ten, before expiry. A second calculation checked all ten additional annual book and return bridges and matched the direct distributions within USD 0.000000000001 per share. This is a sensitivity with no proof of funding or durable returns beyond the observed evidence.

For both dates `residual-growth-1` passed exact rational cross-checks and original equation repricing within one cent. Pricing outputs stay private. Tests cover the zero-growth boundary, decay, positive growth, invalid or nonfinite input, nonpositive premium, vanishing denominator, failed repricing, changed assumptions and permission loss. Reassessing a prior priced row cannot carry over its inverse. No valuation, hurdle, purchase policy or recommendation was updated by the diagnostic.

## Restricted replay

An isolated archive of [10310c9](https://github.com/prashsub/AccountingForValuation/commit/10310c96ec60e31b1dff65dc5e6b291a6b50985e) has the same valuation tree as the [M13 freeze](#frozen-development-run). The retained wheel matched its receipt and the copied package sources. The installed CLI rebuilt the original report from the segregated development inputs with network access disabled. The stored result and HTML matched exactly. A separate render from deserialized, key-sorted JSON changes display order, including the stage summary. Its token counts match. Use the complete CLI replay for byte comparisons.

| Offline check | 2025-12-19 | 2026-12-18 |
|---|---|---|
| Annual chain, inventory, class instruments, amendment search and quarterly bridge | Matched | Matched |
| Class documents removed individually | 2 refusals | 2 refusals |
| Interim event entries / supporting documents | 3 / 2 | 9 / 10 |
| Event documents removed individually | 2 refusals | 10 refusals |
| Investment election | Retain reproduced | Strip to retain and back reproduced |
| Participating-security control | Withheld | Withheld |

Counts are per date. The later event records include multiple documents for the same financing. Each injected missing read blocked the affected claim or event step. Restoring access reproduced both full forecasts. Rechecking local permission flags, dated instruments and resolved market sources reproduced the demonstration. Withdrawing price permission removed the price comparison and preserved both forward paths. At each exact unrounded threshold and just below it, the screen passed. Just above it, the screen failed. The whole-cent floor passed and the next cent failed. These are arithmetic probes only.

The restricted reviewer instructions, test driver, installation and receipts stay local. The reviewer needs continuing permission, the original private records and access to the isolated copy. Independently inspect source terms, claim applicability and custody. Plan approvals and historical settlements leave future replacement costs uncertain. Debt terms do not determine future resets or deployment returns. Challenge investment persistence, reinvestment and terminal returns independently. The [review gate](../ACCEPTANCE.md#m11-08-independent-review) remains open. No change to acquisition scope, financial defaults or the holdout.

## Filing history recheck

The [original independent failure](reviews/a85733e/acceptance_cases.py) reproduced in source and wheel at c5d5a8c. The missing page returned a clean event list. The new search rejects unavailable overlapping history even when the recent block contains filings. A disjoint page needs no local copy. Reproduce with `python -m pytest -q --import-mode=importlib tests/test_filing_history.py docs/reviews/a85733e/acceptance_cases.py`.

Use the [segregated development workflow](INPUTS.md#measure-the-development-panel) without comparing changed decision dependencies to a fixed totals baseline. Keep original source objects. The optional `--filing-history` argument accepts a digest-named JSON object keyed by ten-digit issuer. Each value is the original submissions receipt (`url`, `sha256`, offset-aware `observed`) with `pages` keyed by declared filenames. Store each page with its corresponding URL, digest and time receipt under the existing local objects convention. Retain independent evidence of custody. A new observation of an old file cannot establish its original retrieval date.

A search checks original bytes, issuer, declared ranges and counts, required pages, column lengths and matching accession metadata. It includes the start filing day and applies the original day-after filing and UTC acceptance rule through cutoff. Later acceptance metadata can bound the age of an undated import. No later filing enters the economic assessment. The class search starts at the earliest applicable instrument or effective date. It checks the reporting horizon separately from later developments. A new coverage identity requires a newly bound review before using the dated model.

| Microsoft check | December 2025 | December 2026 |
|---|---|---|
| Original private replay | 3 candidates | 9 candidates |
| Current interim search | 4 candidates | 9 seen through Dec 15, completeness through Dec 18 unknown |
| Original charter history | Missing overlapping page | Same missing page |
| Current dated result | Withheld | Withheld |

- The charter dates to December 2016. The declared page from 2008-10-01 through 2020-11-24 is unavailable. The recent block also contains the 2023-07-03 item 5.03 accession 0001193125-23-181341 before both openings. The original amendment memo addresses July 2025 only. Obtain complete coverage and review the actual effects before restoring attribution.
- The 2025 search adds 0001193125-25-225125, filed September 30 and available October 1. Verify the item 5.02 effect against the original terms before updating the thesis. No economic impact is inferred from its code. For 2026 the import lacks a retrieval receipt establishing the remaining interval. There is no evidence here that any additional filing occurred.
- Parent controls, historical earnings and separate required EPS survive. Both previous assisted forecasts, matched comparisons and entry screens are withheld for new use. Keep [original replay](#restricted-replay), sensitivity arithmetic and current admission distinct. No second issuer acquired adequate rights evidence.

## Annual claim routing

At 9bbddfd, the installed CAT observation for fiscal 2024 had a basic numerator but no claim result. The initial pass required an existing security memo. The later measurement pass added EPS after valuation. The new sequence restores the original ledger once, computes requested comparisons and annual roles, then passes both presentations through `AnnualEvidence` and the same allocation review. Measurement summarizes the completed rows. Use `--annual-anchors` with the [unpriced inputs](#annual-anchor-attempts) and retained claim materials. Measurement now records `development-2`. Preserve the original installation for frozen replay.

Eight of 18 dates reached this boundary. Both MSFT component rolls and original class snapshots match the frozen inputs. The [history gap](#filing-history-recheck) prevents a new positive allocation. TXN retains USD 24m and 28m of participation outside its respective basic numerators. Four portable dates retain supported parent totals and gross issuance and purchase checks. No accepted allocation, forecast or additional issuer pair. A successful reported-book replay under the historical rules cannot substitute for current rights coverage.

### Incorporated evidence still needed

The five distinct references below come directly from the two annual exhibit indexes per issuer. Dates are filing dates unless labeled otherwise. Item 5.03 is a review lead. Its presence does not establish a change in economic rights. The linked exhibits are absent from the retained evidence.

| Issuer and role | Original accession and exhibit | Supported interval and minimum check |
|---|---|---|
| CAT charter | 0000018230-21-000039, 3.2 | Filed 2021-02-09, effective 2021-02-03 per both indexes. Verify continuity to December 2023, 2024 and 2025, including June 2022. |
| CAT security description | 0000018230-20-000056, 4.16 | Filed 2020-02-19. Referenced as 4.18 then 4.19. Check April 2020, the restatement and later amendments. |
| CVX charter, earlier | 0000950134-08-014499, 3.1 | Dated 2008-05-30 per index. Exact filing and effective interval need older evidence. Verify December 2023, 2024 and transition in 2025. |
| CVX charter, revised | 0000093410-25-000024, 3.1 | Dated 2025-05-28, filed May 30. Verify the effective transition and December 2025 rights, including Dec 5 filings. |
| CVX security description | 0000093410-20-000010, 4.4 | Filed 2020-02-21. Both indexes reference it as 4.5. Verify continuing accuracy against both charters. |

CVX recent amendment candidates include September 2019, October 2020, December 2022 and December 2024 before the 2025 changes. Require earlier history as well. Later January 2026 CAT and March 2026 CVX records are separate dated-review questions. Never infer fiscal rights from later filings.

- CAT both years disclose dividend equivalents and withholding terms. The later discussion of forfeiture cannot fill the earlier gap. Resolve preferred and other class allocations at each endpoint, vesting, net delivery, actual taxes and cash replacement terms. Keep accelerated settlement separate.
- CVX both years distinguish authorized preferred from none issued. Verify the benefit trust's participation and dividend rights, employee withholding, settlement and gross replacement cost. The later acquisition consideration includes 301.25 million shares. Separate that one-time delivery from recurring compensation before projecting dilution.
- For both verify split history and attachment dates independently, recheck original security documents and resolve the cited amendments before allocation. No class proof follows from the cover listing or a component tie alone. Missing economic terms separately prevent a supported annual thesis. M14-03 remains blocked.

## Fiscal research boundary

Run the [annual controls](#annual-anchor-attempts) with `--annual-anchors --annual-submissions SUBMISSIONS --claims CLAIMS`. The fiscal command takes a local issuer index for the class search without requiring a quarterly facts file. Omit dated theses, interim receipts, market and margin. `--annual-anchors` automatically enables portable observations. The fiscal balance date and first filing availability appear separately. Use a fresh private output directory. The identical command with `--replay ID` verifies the result.

`annual-reinvestment-1` uses the shared common forecast kernel without any stub. A reportable study requires current allocation at both endpoints and a separately pinned economic review. Neither a quote nor a quarterly dividend date is an input. Cross-checks on the annual figures used fiscal book of USD 343,479m and 442,387m and 7,434m and 7,427m shares respectively. The two sets of annual flows were observed directly. Existing dated assumptions were used only to stress the calculation, never as a fiscal thesis. All six arithmetic paths and their hurdle sensitivities reconciled. The public FY2025 test independently discounts distributions and checks capital charges, shares, residuals and book continuity. See [the fiscal method](METHODOLOGY.md#fiscal-end-research).

**Positive admission remains blocked.** The run covered the same 18 dates. Eight had historical earnings. None had an admissible fiscal forecast. Both MSFT settlement schedules could be parsed but the [charter history](#filing-history-recheck) remains incomplete. TXN needs a separate participation model. CAT needs support for accelerated settlement and net proceeds. CVX requires separation of treasury movements, employee withholding and acquisition consideration. See the [exhibit inventory](#incorporated-evidence-still-needed). No annual value was placed in a dated screen.

Resume with complete allocation evidence and a fiscal review of recurring compensation, award capacity, replacement cash, financing and terminal returns supported at the fiscal information date. Require a positive installed replay, withdrawal, exact range and dividend comparison before closing. No second issuer acquired these prerequisites. Do not retry M14-03 on the same evidence.

## Equivalent annual execution

The [paired commands](INPUTS.md#equivalent-annual-comparison) start with the same staged feed, source and inventory roots, human reviews, historical submissions and available generic export. The reference leaves the export unopened. Both request annual evidence and fiscal research without a price or interim assumptions. The earlier [narrow statement run](#normalized-statement-execution) answered fewer questions.

| Measured work on 18 development dates | Native | With generic export |
|---|---:|---:|
| Full ledger reconciliations | 18 | 18 |
| Inventory link and object reads | 36 | 36 |
| Bounded manifest and member reads | 24 | 24 |
| Staged feed, submissions and review reads | 5 | 5 |
| Normalized seal and issuer files | 0 | 9 |
| Total logical evidence reads | 65 | 74 |
| Logical bytes | 99,812,945 | 102,230,942 |
| Supported annual EPS dates | 8 | 8 |
| Current fiscal valuations | 0 | 0 |

Source and installed commands agreed. All 18 rows matched exactly after removing the provider trace alone. **Zero avoided reconciliations and 2,417,997 additional bytes.** This measures file lengths on logical input opens. It excludes interpreter, output and temporary files. It makes no claim about operating system cache hits or elapsed time. No manual overrides or new analyst selections, no additional eligible dates. Existing reviews remain necessary. Prior analyst time is unknown. Replay repeated all 74 input opens. Disabling the option restored the 65-read run and byte-identical original JSON and HTML.

- The original role and signed filing veto remain mandatory. Ten dates lacked a supported annual EPS role and skipped the normalized lookup. On the other eight dates the optional reader supplied 28 of 36 amounts, all corroborated and none accepted on a label alone. Twenty also matched a staged fact. Gross and outside profit for the four portable cases tied to the ledger. No role reached allocation without full original extraction.
- CAT used all five normalized fields per date including signed outside losses. CVX used gross, outside and parent profit but needed both share denominators from the filing. MSFT and TXN used net income and the two weights. Their common numerators stayed with the filing. TXN retained both separate allocations. The eight filing exceptions required no further file opens. The trace links provider observations through the annual input identity.
- On copies, all 196 scope, date, statement, sign, unit, label and duplicate-conflict probes vetoed the affected use. All 28 role withdrawals identified a filing fallback. Sixteen export rights withdrawals and a feed permission withdrawal failed closed. No observed false acceptance. This exercise does not establish accuracy on unseen filings.
- Separate offline preparation reproduced the staged records from 382 input opens and 482,126,306 logical bytes including review and inventory reads. The cold generic export reproduced the same seal after 18 package parses and 100 member reads. It opened the staged feed, manifest and members for 130,016,345 input bytes, plus 5,385,875 bytes of output readback. The existing inventory build, acquisition, earlier reviews and temporary parser work are outside these measurements.

Neither the provider nor a new presentation supplied class instruments or economic support. The M14-03 and M15-03 resumption conditions remain unmet.
