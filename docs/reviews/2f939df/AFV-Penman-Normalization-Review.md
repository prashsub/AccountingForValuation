# Accounting for Valuation
## What to reuse, when to withhold a result and what to build next

**Independent decision memo · 23 December 2026**

Reviewed [feature branch at 2f939df](https://github.com/prashsub/AccountingForValuation/tree/2f939df6a2413568ded422d1af647fa64bd779a7). This is a private recommendation. No repository changes.

**Recommendation.** Keep the project. Stop expanding the general-purpose financial statement normalizer until a focused comparison demonstrates a specific need. Use open-source tools to propose financial facts, preserve the as-filed evidence, and make the requirements for each investor question explicit. The next useful demonstration is one company, two historical decisions, a traceable explanation of the change and a second company where the system correctly limits its conclusion.

The decision that matters most is whether today's earnings can be repeated. Microsoft illustrates the difference. At the second cutoff, using September trailing results instead of June annual earnings changes a simple 10% capitalization reference by $11.96 per share. A separate sensitivity to investment gains moves that trailing reference by $11.12. The disputed $1 million dividend difference has a one-time scale of about $0.000135 per share. These are different experiments and cannot be added together.

## 1  What the current results establish

The [benchmark](https://github.com/prashsub/AccountingForValuation/blob/2f939df6a2413568ded422d1af647fa64bd779a7/docs/BENCHMARK.md) contains three different denominators.

| Observation | What it establishes | What remains unproven |
|---|---|---|
| 20 annual packages, 18 selected | All nine development companies have both dates selected. PG was deliberately left out of rule design. | Performance on the sealed issuer, amendments in general or arbitrary companies. |
| 20 statement controls agreed | Five selected totals on four filings from Microsoft and Texas Instruments. The alternatives used the same underlying inventory. | Independent extraction by three providers or success on 20 different company dates. |
| 4 verified EPS presentations and 4 share and equity rolls | Two issuers have useful historical evidence across two dates. | Their future common payouts, sustainable earnings and complete operating statements. |
| 2 closes, 0 complete claims, 0 priced results | Only Microsoft has two independently corroborated closes. Removing prices left all 18 accounting refusals unchanged. | The ability to value and price the full universe. Even perfect accounting would leave 18 dates without qualifying quotes today. |

The [normalization trial](https://github.com/prashsub/AccountingForValuation/blob/2f939df6a2413568ded422d1af647fa64bd779a7/docs/BENCHMARK.md#normalization-comparison) looked at ten difficult fields. Split basis needs corporate-action evidence. Issued and retired shares require gross movements. OCI, issuance value, buybacks and direct equity movements require signs and statement dimensions. Noncontrolling ownership needs specific evidence. The two lease fields are analytical allocations. Asking a tag dictionary to produce all ten tests several problems it was never meant to solve.

**Scope of this review.** I reviewed the published code, project evidence, selected portions of the supplied book, public filings and open-source code. I checked the formulas against the existing equity kernel. The panel counts are the Windows evidence. I did not rerun private packages, install the candidate providers, independently confirm their reported coverage, or test a paid vendor. Public filing analysis below is independent of the private feed.

## 2  Where to reuse open source

### A targeted source comparison

I selected 24 US GAAP tag names relevant to the observed failures. I checked exact keys in two generic mapping dictionaries and exact quoted tag mentions in two other codebases. This is a source inspection, not a statistical ranking or a measure of correctly recovered fields. The sample deliberately overweights shares, competing claims and distributions. Appendix A makes the check reproducible.

| Candidate | Static result | Recommendation |
|---|---|---|
| [EdgarTools](https://edgartools.readthedocs.io/en/latest/xbrl/concepts/standardization/) | 19/24 keys. The generic JSON at the tested revision and the new revision was identical. | First optional filing reader and standard label provider. Keep the original concept, context, sign and accession. Benchmark the complete filing API separately from dictionary lookup. |
| [company-fundamentals](https://github.com/john-friedman/company-fundamentals) | 23/24 keys. Five useful names absent from the tested EdgarTools dictionary. | Best inexpensive next comparison. Test its mapping file on the existing inventory, particularly treasury movements. Do not adopt its whole calculation pipeline on the strength of tag matches. |
| [SECFSDS tools](https://github.com/HansjoergW/sec-fincancial-statement-data-set) | 11/24 quoted names in the three statement rule files. Explicit sign and fallback rules. | Use as an independent statement cross-check where data already exist. Review sign corrections and inferred balances before admitting a result. |
| [xbrl-normalize](https://github.com/asp53826/xbrl-normalize) | 4/24 quoted names in the small concept catalog. Already useful on basic totals. | Keep as a lightweight comparator. Filter admissible accessions before normalization. Disable scope-changing fallbacks for claim proof. |
| [XBRL US XUSSS and XULE](https://xbrl.us/why-normalize-data/) | The closest independently specified standardization path for industrial companies. The public worked example uses the 2024 taxonomy. | Try only when the matching rules, taxonomy packages, offline execution and terms are confirmed. An open processor alone does not determine rights to normalized output, rules or hosted data. |

**What the new comparison uncovered**

- The two dictionaries together name all 24 concepts. That does not mean all 24 are disclosed, correct, distinct, current or economically sufficient. Much of the incremental vocabulary already exists in the AFV adapter. A second dictionary may save maintenance without improving the count of valuations.
- The generic EdgarTools file gives common issuance proceeds and repurchase cash the same category. It also assigns the participating-security allocation to a broad nonoperating category. Those labels would lose direction or economic purpose if used alone. A filing-aware library may apply additional logic. These observations concern the static mapping only.
- The small resolver can substitute group profit for parent profit and parent equity for total equity. The SECFSDS balance-sheet rules similarly allow different equity scopes into a common output. That can be fine for broad screening. It is unsafe to infer an absent noncontrolling claim from such an output.
- The new dictionary distinguishes accrued dividends from cash paid and lease interest expense from lease interest paid. It cannot locate the expense inside the income statement. It omits the tested participating allocation. Preserve AFV's working EPS note checks.

### What to outsource and what to own

Use the [SEC structured APIs](https://www.sec.gov/search-filings/edgar-application-programming-interfaces) for fast discovery, basic checks and change detection. Company Facts aggregates standard, entity-wide facts. Use [filing-level XBRL](https://edgartools.readthedocs.io/en/latest/xbrl/getting-started/choosing-the-right-api/) for dimensional or issuer-extension evidence. The [SEC financial statement and notes datasets](https://www.sec.gov/data-research/sec-markets-data/financial-statement-notes-data-sets) are a further bulk comparison source. Preserve original filing context and acceptance times for replay.

Keep the existing offline evidence store and a narrow independent reader while the extension path is being validated. Retire redundant parsing only when a replacement preserves source locators, dimensions, amendments and negative controls. Use issuer-specific *evidence* such as a tagged footnote. Keep ticker-specific *rules* out of application logic. If a reusable mapping error survives an isolated test, prepare a minimal upstream contribution with evidence and licensing checks before submission.

The current project [license](https://github.com/prashsub/AccountingForValuation/blob/2f939df6a2413568ded422d1af647fa64bd779a7/LICENSE) is GPLv3. Choosing permissive dependencies alone does not make the application permissively licensed. Keep the existing license unchanged pending the separate provenance review. Preserve attribution and check data redistribution rights separately.

## 3  Where the application is too strict and too permissive

| Current choice | Consequence | Recommended treatment |
|---|---|---|
| The [annual ledger](https://github.com/prashsub/AccountingForValuation/blob/2f939df6a2413568ded422d1af647fa64bd779a7/valuation/annual_adapter.py#L68-L103) accepts a narrow set of US GAAP contexts. | Custom concepts and other dimensions can be present yet unsupported. | Report “observed, unsupported context” separately from “not disclosed.” Use presentation, calculations and note evidence to propose equivalents. |
| [Admission](https://github.com/prashsub/AccountingForValuation/blob/2f939df6a2413568ded422d1af647fa64bd779a7/valuation/annual_feed.py#L138-L247) blocks every unresolved required item before computing the annual economics. | An unpaid distribution can suppress a perfectly valid historical earnings comparison. | Retain the strict original assessment. Compute each additional output only after checking its own dependencies and the common safety checks. |
| [Claim reconciliation](https://github.com/prashsub/AccountingForValuation/blob/2f939df6a2413568ded422d1af647fa64bd779a7/valuation/claims.py#L50-L96) expects group equity, parent equity, explicit NCI and preferred balances plus gross counts. | Multiple forms of proof are required even for narrower questions. | Support a separately reviewed direct common-equity route with affirmative evidence of class rights and statement scope. Keep unresolved balances unknown. A missing tag or balancing residual cannot establish zero. |
| The full model requires a zero distribution payable and a verified split for nonzero finance lease interest. | All 18 selected dates currently fail the payable requirement. All four positive lease totals lack verified splits, while 14 dates lack a verified total. | Keep the complete model withheld. Permit an established payable bridge or conditional endpoints after testing. Never infer the split from cash paid. |
| The annual path treats all cash and short-term investments as financial assets. | Some liquidity can be restricted or required for operations. A strategic holding may contribute no operating income and receive no separate valuation. | Tie each asset to purpose, income, restrictions, related obligations and tax. Include its economic value once. |
| [The standard run](https://github.com/prashsub/AccountingForValuation/blob/2f939df6a2413568ded422d1af647fa64bd779a7/valuation/batch.py#L193) sets 10% and 25%. [The calculation](https://github.com/prashsub/AccountingForValuation/blob/2f939df6a2413568ded422d1af647fa64bd779a7/valuation/case.py#L305-L340) holds profit constant with zero investment and advances enterprise value to the cutoff. | Two methods can agree exactly because the same economic assumptions imply after-tax profit divided by the hurdle. The date adjustment alone cannot capture actual interim results. | Label this a conditional control. Expose the assumptions, update interim economics, bridge cash and obligations through the comparison date and challenge reinvestment needs. |

### A practical materiality policy

1. **Protect identity and time first.** Wrong security, claim, unit, currency, sign, duplicate component, future information, unverifiable source or restricted output blocks the affected result regardless of amount. An unrelated bad price should leave a valid forward calculation intact.
2. **Resolve measurement precision.** Compare equivalent concepts, periods and dimensions first. Use declared rounding or truncation intervals for additive checks. Classify a compatible roll separately from an exact one. Preserve every residual. Same-precision contradictory duplicates remain conflicts. Distinct disclosures do not become duplicates just because amounts look similar.
3. **Quantify economic exposure.** For a supported one-time balance difference, test amount divided by shares. For a recurring earnings difference, test its discounted effect. Aggregate related uncertainties without assuming that unrelated differences cancel. Check qualitative risks, especially reversals of profit, senior claims and bias.
4. **Publish the result that survives.** If defensible endpoints exist, show the range and the assumptions. If the conclusion changes across the range, show what would reverse it. If the impact cannot be bounded, withhold that conclusion. Keep independently supported observations visible. A low-dollar unresolved difference may remain a warning in an unaffected calculation.
5. **Keep reporting standards separate from investor policy.** [SEC SAB 99](https://www.sec.gov/interps/account/sab99.htm) addresses financial reporting materiality and cautions against a percentage-only rule. [XBRL Calculations 1.1](https://www.xbrl.org/Specification/calculation-1.1/REC-2023-02-22%2Bcorrected-errata-2024-02-14/calculation-1.1-REC-2023-02-22%2Bcorrected-errata-2024-02-14.html) and [duplicate guidance](https://www.xbrl.org/WGN/xbrl-duplicates/WGN-2025-01-14/xbrl-duplicates-2025-01-14.html) inform measurement tests. The investor decision rule above is my recommendation. None of those sources prescribes a scanner threshold.

## 4  What a Penman analysis actually needs

I used the supplied Stephen H. Penman, *Accounting for Value*, Columbia University Press, 2011. Page numbers below are printed book pages. The corresponding PDF pages are 21 higher for the referenced passages. These are my implementation recommendations derived from the book. Penman does not prescribe the project's validation rules.

| Book discussion | Consequence for AFV |
|---|---|
| Ch. 2, pp. 52–60, book and forward earnings anchors | Start with accounting evidence. Charge the required equity return against opening common book. With flat residual earnings from year one, forward earnings divided by the equity hurdle is a useful special case. Last year's earnings equal next year's only under an explicit assumption. |
| Ch. 3, pp. 65–73, challenging price | Ask what expectations support the observed price. A no-growth hurdle is the first question. A growth solution additionally needs credible near-term forecasts, consistent timing and a valid continuation model. |
| Chs. 4–5, pp. 94–101 and 107–113, leverage and business growth | Match operating income to operating assets and financing income to financial assets. Separate business growth from leverage, accounting deferrals and reinvestment at the hurdle. |
| Ch. 6, pp. 132–141, risk and return | Show a hurdle range and which growth assumptions would make the price acceptable. Do not present a single assumed rate as an observed fact. |
| Chs. 8–9, pp. 182–184 and 199–204, fair value, contingent claims and sustainability | Review investment gains, recurring costs, contingent claims and notes. Treat share-based compensation, dilution and employee rights consistently. A company's adjusted measure is a starting point for a challenge. |

Penman's [public paper on company valuation](https://business.columbia.edu/sites/default/files-efs/pubfiles/1071/Penman_What_Matters_in_Company_Valuation.pdf) provides a complementary treatment of forward capitalization.

### What each output may say

| Question | Minimum support | Limit |
|---|---|---|
| What did shareholders earn? | Correct vintage, issuer, class, period, basic allocation, weighted count and stated EPS | Historical statement evidence only. An EPS allocation need not equal consolidated income. |
| What earnings would support the price? | Permitted close P, verified instrument and split basis, annual equity hurdle r, stated flat benchmark | Required forward EPS = P × r. No estimate of actual forward earnings is needed. Do not infer consensus or a one-year growth rate. |
| What if current earnings simply repeat? | Supported common earnings E, reviewed stable class and ending shares S, explicit payout and dilution assumptions | Reference = E / (r × S). Use closing shares for this fixed-share scenario. Historical basic EPS uses weighted shares. The two denominators answer different questions. |
| What is the common equity worth under a forecast? | Independently established common book B, common earnings forecasts, net payouts, OCI and other direct movements treated consistently, hurdle and continuation | Residual earnings in year t equal Eₜ − r × Bₜ₋₁. Model share changes explicitly. Compare book plus discounted residuals to the distribution route. |
| What growth does the price require? | All preceding matched inputs, publication dates and a price-date bridge | Solve only if a stable solution exists. Reprice to verify. The parameter concerns residual earnings growth. It need not equal EPS or sales growth. |
| What is the operating business worth? | Operating and financing reformulation, taxes, operating capital, reinvestment, excess assets and senior claims | Reconcile residual operating income and FCFF under the same assumptions. Independent evidence of the inputs remains necessary. |

**The next genuinely informative model** is a two-stage equity analysis. With two forecast years, use the existing [chapter3 kernel](https://github.com/prashsub/AccountingForValuation/blob/2f939df6a2413568ded422d1af647fa64bd779a7/valuation/model.py) only after the common claim is established. Lay out E₁, net payout D₁, E₂ and opening book B₀. Under clean surplus, B₁ = B₀ + E₁ − D₁. Then V₀ = B₀ + [RE₁ + RE₂/(r − g)]/(1 + r), with g below r. If OCI or direct owner movements change the roll, reconcile those explicitly rather than forcing the clean-surplus identity. Include a fade or expiry scenario. Compare the earnings and reinvestment needed with history, management disclosures and later peer evidence. A defensible challenge to price may be possible even when a unique intrinsic value is not.

## 5  Three real cases

### Microsoft · prioritize the earnings base and the financial assets

The [FY2025 annual](https://www.sec.gov/Archives/edgar/data/789019/000095017025100235/msft-20250630.htm) and [FY2026 annual](https://www.sec.gov/Archives/edgar/data/789019/000119312526323660/msft-20260630.htm) give common earnings in Note 2. Both December comparison dates also had a September 10-Q available. The [2025 quarter](https://www.sec.gov/Archives/edgar/data/789019/000119312525256321/msft-20250930.htm) was filed on October 29 and the [2026 quarter](https://www.sec.gov/Archives/edgar/data/789019/000119312526436133/msft-20260930.htm) on October 28. Keep the original annual-only benchmark as a reproducible control. A current investor view should also show the latest available interim evidence.

| USD millions except per-share amounts | Dec 19, 2025 | Dec 18, 2026 |
|---|---:|---:|
| Last fiscal-year common earnings | 101,832 | 133,749 |
| Add current September quarter | 27,747 | 36,629 |
| Remove prior September quarter | (24,667) | (27,747) |
| Trailing 12-month common earnings | 104,912 | 142,631 |
| September ending shares, millions | 7,434 | 7,427 |
| Annual earnings repeated at 10%, per share | $136.98 | $180.08 |
| Trailing earnings repeated at 10%, per share | $141.12 | $192.04 |
| Effect of updating the earnings window | +$4.14 | +$11.96 |

These are retrospective arithmetic checks outside the installed watch workflow. All inputs are from the same issuer and corresponding published periods. No later comparative was used to rewrite FY2025. The September ending count equals the June ending count at displayed precision for both years. In production, separately verify subsequent corporate actions and rights through the cutoff. Do not sum quarterly EPS, substitute an average share count for closing shares, or add overlapping year-to-date flows.

**Challenge the repeatability assumption.** At the 2026 cutoff Microsoft's non-GAAP reconciliation shows after-tax OpenAI investment effects of +4,963 for FY2026, +207 for the September 2026 quarter and −3,086 for September 2025. Trailing effect = 4,963 + 207 − (−3,086) = 8,256. Removing only that effect gives 134,375 in earnings and a conditional $180.93 per share at 10%, versus $192.04 including it. The difference is $11.12 using unrounded figures. This is a sensitivity to an issuer-identified item. It does not prove that all investment gains are transitory, that the investment has no value, or that the adjusted figure represents sustainable profit. Keep the value of the holding and related operating economics consistent. Never capitalize the gain and separately add the same asset without checking for double counting.

**Triage the remaining questions.** Scales below use 7,427 million shares. They are separate, potentially overlapping diagnostics. They must not be summed or read as corrections.

| Observation | Illustrative scale | What to do |
|---|---:|---|
| $1m difference between declaration sources | $0.000135/share as a one-time amount | Keep both vintages, flag the unresolved difference and use the reported equity movement for its own roll. This is no proof of the payment obligation. |
| $6,759m June declaration in FY2026 Note 15 | $0.91/share gross | Track declaration, entitlement, recognized balance, changes and settlement. A payment reducing cash and the same existing liability together has zero incremental net effect, all else equal. Do not deduct twice. |
| $2,547m lease interest in the FY2026 lease note | Up to $2.57/share difference between expense-location scenarios at 25% tax and 10% capitalization | Conditional on all interest being expensed, persistent and the same operating treatment of the liability. This isolates the difference before the date adjustment. |
| $3.8bn restricted within short-term investments | $0.51/share gross balance | The annual calculation counts all short-term investments as cash-like. Check the supplier agreement, availability and paired obligation. Restricted assets still have value. |
| $36.348bn equity and other investments, including $7.5bn restricted | $4.89/share carrying amount | Reconcile asset, income, restriction, taxes and any associated liability. A carrying amount does not establish a market valuation. |

The first-year note total moves from 24,678 in the original report to 24,676 in the later comparative, with equity at 24,677. FY2026 reports 27,035 versus 27,034. A clean historical view retains the original and shows the subsequent change. The supplier restriction spans two asset lines totaling 11.3 billion. Avoid adding that total to the two disclosed components. See the FY2026 balance sheet, Notes 1–3, lease and stockholders' equity notes and management's non-GAAP reconciliation.

### Texas Instruments · preserve the shareholder distinction

The [FY2025 EPS note](https://www.sec.gov/Archives/edgar/data/97476/000009747626000059/txn-20251231.htm) explains both years. Net income of 4,799 less 24 allocated to participating RSUs gives 4,775 for 2024. For 2025, 5,001 less 28 gives 4,973. All amounts are USD millions. Both published common numerators are usable historically. Retain gross net in the reported equity roll. Do not convert an allocation into a liability or deduct it a second time. A forward model needs vesting, dividend equivalents, participation, settlement and dilution rules. A small percentage does not make a different shareholder claim irrelevant. See the [two-class guidance](https://dart.deloitte.com/USDART/home/codification/presentation/asc260-10/roadmap-earnings-per-share/chapter-5-two-class-method/5-3-definition-a-participating-security).

### Costco · preserve the scope of the lease expense

The [FY2026 lease note](https://www.sec.gov/Archives/edgar/data/909832/000090983226000093/cost-20260830.htm) reports $64m of interest in both interest expense and merchandise costs without a quantitative split. Subtracting the full amount from operating income can double-count the merchandise portion. Keep the two conditional treatments. Use a point adjustment only if the split is evidenced. [ASC 842-20-45-4](https://storage.fasb.org/ASU%202016-02_Section%20A.pdf#page=114) allows presentation consistent with other interest and amortization. It does not disclose the issuer's exact allocation. The Costco case remains a separate control.

For banks and insurers, defer the industrial net-debt bridge. Build an equity-based path with industry-specific capital and claims analysis when that universe becomes a priority. See [Damodaran on financial service companies](https://pages.stern.nyu.edu/adamodar/New_Home_Page/littlebook/financialsvccompanies.htm).

## 6  Recommended sequence and acceptance criteria

1. **Keep the existing M9B-12 and M9B-13 scope.** Show historical evidence, a conditional earnings reference, the reverse earnings hurdle and the original operating abstention side by side. Each has its own status and evidence. Test both Microsoft dates, explain TXN's historical allocations and retain the Costco endpoint check. Without price permission, the price result must disappear while the forward reference remains identical. A conditional output never counts toward M9B-04.
2. **Run one small provider comparison before adding tags.** Feed the same accession-locked inventories to the generic EdgarTools path and the five extra dictionary candidates. Compare the existing AFV selection separately. Verify the ledger under each candidate against independent statement or note rows. Count newly resolved fields by company and date, regressions, unresolved answers, wrong automatic acceptances and manual interventions. Reject any rule that chooses the wrong claim, date, direction or scope. Retain an adapter only if it demonstrably recovers a verified missing fact or retires duplicated code with unchanged results. A field already handled by AFV earns no incremental credit. Do not build a platform for this trial.
3. **Add the interim bridge and earnings-quality review.** Use the annual plus current interim less prior comparable interim rule only for matching durations, basis and consolidation scope. Reproduce both trailing controls and the 2026 investment sensitivity. Keep management adjustments separately labeled and reversible. If full quarterly source packages are unavailable locally, record the gap and respect the existing acquisition boundary.
4. **Make common-equity forecasts the next full model.** Require verified ownership, future payouts, earnings persistence and direct movements before producing a per-share conclusion. Anchor to opening common book, test at least a fade and a persistence scenario, and verify all inverses by repricing. Keep arithmetic agreement, evidence quality and forecast confidence separate. Forecast the enterprise later, after solving cash restrictions, investment income, lease treatment and obligations.
5. **Then expand the universe.** Demonstrate another materially different development issuer without issuer-specific code. Obtain a permitted historical price path separately before promising a full watchlist. Preserve the sealed PG test until the existing gate permits it. Keep the zero-cost Python and DuckDB path. Hosting, Databricks and additional engines can wait.

**The user-facing test.** Can an investor see which fact changed, what the price would require, what is assumed to persist, what could reverse the conclusion, and why another method abstained? If so, the product is useful before it can rank every company. A label of undervalued or overvalued should wait for a dated, claim-matched valuation range and explicit decision policy.

## Appendix A  Reproducible mapping check

A “Yes” is an exact static identifier match. The four columns are not equivalent capabilities. Look up exact top-level keys in [EdgarTools](https://github.com/dgunning/edgartools/blob/ed06deb98588aaa418d5ce8d5ce6aff87901dd0e/edgar/xbrl/standardization/gaap_mappings.json) and US GAAP tuple keys in [company-fundamentals](https://github.com/john-friedman/company-fundamentals/blob/4356811d54a891f5ec8a681c9c6d92a3ecaa6cbd/company_fundamentals/mappings/mappings.py). Search literal quoted names in [xbrl-normalize concepts](https://github.com/asp53826/xbrl-normalize/blob/98dfa577da986c9e1c90556534ce194830e25110/src/xbrl_normalize/concepts.py) and the [SECFSDS statement files](https://github.com/HansjoergW/sec-fincancial-statement-data-set/tree/af83c24f999109322d01b4980d207eec67bc749e/src/secfsdstools/f_standardize) named bs_standardize.py, is_standardize.py and cf_standardize.py. The EdgarTools file was also compared to [428d479](https://github.com/dgunning/edgartools/blob/428d4792e283ab0060bc259851e93891f937effe/edgar/xbrl/standardization/gaap_mappings.json). No provider priority, additional runtime lookup, extraction or automatic adjudication is implied by a hit. A dash denotes no match in these files only.

| US GAAP local name | EdgarTools | company-fundamentals | xbrl-normalize | SECFSDS |
|---|---|---|---|---|
| `StockholdersEquity` | Yes | Yes | Yes | Yes |
| `StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest` | Yes | Yes | Yes | Yes |
| `MinorityInterest` | Yes | Yes | — | — |
| `PreferredStockValue` | Yes | Yes | — | — |
| `TreasuryStockSharesAcquired` | — | Yes | — | — |
| `ProfitLoss` | Yes | Yes | Yes | Yes |
| `NetIncomeLoss` | Yes | Yes | Yes | Yes |
| `NetIncomeLossAvailableToCommonStockholdersBasic` | Yes | Yes | — | Yes |
| `UndistributedEarningsLossAllocatedToParticipatingSecuritiesBasic` | Yes | — | — | — |
| `NetIncomeLossAttributableToNoncontrollingInterest` | Yes | Yes | — | Yes |
| `CommonStockSharesOutstanding` | Yes | Yes | — | — |
| `CommonStockSharesIssued` | Yes | Yes | — | — |
| `TreasuryStockCommonShares` | — | Yes | — | — |
| `StockIssuedDuringPeriodSharesNewIssues` | — | Yes | — | — |
| `StockRepurchasedDuringPeriodShares` | — | Yes | — | — |
| `WeightedAverageNumberOfSharesOutstandingBasic` | Yes | Yes | — | Yes |
| `WeightedAverageNumberOfDilutedSharesOutstanding` | Yes | Yes | — | Yes |
| `ProceedsFromIssuanceOfCommonStock` | Yes | Yes | — | Yes |
| `PaymentsForRepurchaseOfCommonStock` | Yes | Yes | — | Yes |
| `DividendsCommonStockCash` | Yes | Yes | — | — |
| `PaymentsOfDividendsCommonStock` | Yes | Yes | — | Yes |
| `DividendsPayableCurrent` | Yes | Yes | — | — |
| `FinanceLeaseInterestExpense` | Yes | Yes | — | — |
| `FinanceLeaseInterestPaymentOnLiability` | — | Yes | — | — |
| Count out of 24 | 19 | 23 | 4 | 11 |
