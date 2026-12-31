# Delivery roadmap

Use the [backlog](BACKLOG.md) for live status and [acceptance criteria](ACCEPTANCE.md) for proof. The [research vision](VISION.md) sets the investment question and the limits of forecasting. Milestones express outcomes. Independent tasks may proceed while a decision is pending. A milestone remains open until all its rows have evidence.

## From screening to an investment review

1. **Unified Penman Investment Assessment.** One dated record per issuer joins reported history to the standalone earnings screen and separately identified, permission-dependent market comparison. Preserve each prior result, explain differences and provide A–E availability counts. [Reproduce the assessment](docs/INDEX-ASSESSMENT.md).
2. **Growth sustainability.** Examine historical profitability, reinvestment, cash conversion and residual earnings. Explain evidence both for and against the growth required by price. Avoid forecasts and verdicts where the evidence is sparse.
3. **Longitudinal valuation.** [Reprice the same frozen claims](docs/INDEX-REPRICING.md) across the approved November window. Next, refresh the accounting basis for intervening reports with the necessary claim evidence. Attribute changes to filings, price, assumptions, membership and method. Preserve the original assessment and any unexplained remainder.
4. **Investor validation.** Use a representative private portfolio sample, including a justified refusal. Measure question coverage, operator effort and repeatability. Preserve sealed evaluation samples.
5. **Remaining coverage.** Prioritize missing answers that affected actual reviews. Keep specialist and class changes behind their existing decisions. REITs stay paused.
6. **Productization.** Revisit the governed application, interface and distribution only after their existing gates and new owner decisions. Preserve local use throughout.

The first two steps now have local screening evidence. The [growth study](docs/INDEX-SUSTAINABILITY.md) compares 90 of the 193 candidates at 10% and preserves 103 holds. The next proposed test is longitudinal valuation with a separately approved later price session. Later steps describe direction. The backlog determines eligibility. Forecasting and UI expansion remain paused.

## S&P 500 coverage roadmap

The unified dataset adds 52 usable price gaps to the 340 growth cases. Of the 160 held inversions, 95 have an earnings benchmark, 35 have financial diagnostics only and 30 are paused or lack evidence. Use the intersection of 228 growth points and usable five-year histories as a starting pool for the sustainability study. Within that pool, 193 have points at all three rates without the median treatment. This uses histories reselected from filings available before November 12. Check common claims, measurement periods and economic comparability before drawing conclusions.

Track 500 issuers and 503 listings using the November 12 historical close. The [private ledger](docs/INDEX-REFRESH.md#november-12-results) includes 419 indicative prices. Of 340 results at 10%, 290 use annual evidence, 37 use trailing periods and 13 use the separate five-year median sensitivity. The first two groups alone cover 327. Keep the detailed reviewed scorecard separate.

| Population at 10% | Issuers | Next action |
|---|---:|---|
| Point | 301 | Reproduce the original price and document changes in period, split basis, claims and capital at refresh. |
| Range only | 39 | Seek carrying values and claim allocations. Count conversions as precision gains only. |
| Class or event | 20 | Resolve changed units separately from changed business scope. Preserve the hold when no comparable statements exist. |
| Annual evidence | 14 | Revisit transitions, amendments, timing and missing class-specific disclosures. |
| Price identity | 9 | Require a compatible approved quote on the same date. |
| Nonpositive or uncertain economics | 38 | Keep 15 earnings and 23 equity limitations visible. Recheck on refresh. |
| Model limitation | 52 | Show 38 nonconvergent results, 13 uncertain residual signs and one price overlapping book. |
| REIT policy paused | 27 | Preserve exclusions until separate owner approval and sector review. |

### Candidates for the later two-date review

Start with the 18 held companies with new periods in the December cut. Six have model limitations, six have nonpositive or uncertain inputs, three have annual evidence issues, two lack usable prices and one needs a class or event review. Use a later approved price session to test them. Keep the November comparison fixed. Also revalidate the 46 existing points and two ranges with new statements. For each hurdle distinguish new information from changing price, changing membership and changes in method.

Of the 43 remaining evidence gaps, 39 lack a matching price on the current basis. Eighteen require share or event evidence, 12 require annual evidence and nine have no settlement match. The other four have prices. Of the 52 model holds, 22 have an 8% result. Keep them separate from the 10% objective. Preserve nonconvergent results as model limitations. Keep forecasting and UI expansion on hold.

## V1 shipping plan

**Advance on demonstrated capability.** The [charter](CHARTER.md) replaces the calendar plan on December 26, 2026. The February 19 freeze, March 5 candidate, March 19 shipment and April 2 contingency in 2027 are historical targets. No replacement date is set. The [R14 review](docs/reviews/890c1fb/README.md) protects the accepted local baseline. It leaves the new development scope open.

| Milestone | Outcome | Proof before completion |
|---|---|---|
| [R15](ACCEPTANCE.md#r15-01-intake-baseline) | Ticker intake and issuer profiles | Start cold with an unseen supported ticker and date. Create a private profile, produce a priced assessment, explain a refusal and replay offline. |
| [R16](ACCEPTANCE.md#r16-accounting-knowledge-and-coverage) | Accounting knowledge and coverage | Reuse a reviewed pattern across issuers, reject a near match and meet the scorecard on separate cohorts. |
| [R17](ACCEPTANCE.md#r17-financial-platform) | Reusable financial platform | Inspect partial and complete financials. Run Penman and earnings capitalization from the same snapshot. Prove the reference works independently. |
| [R18](ACCEPTANCE.md#r18-penman-validation) | Penman validation | Explain the gap between methods on one snapshot. Independently reprice two reviews of the same claim and test whether the business could sustain the implied growth. |
| [R19](ACCEPTANCE.md#r19-databricks-ingestion) | Databricks ingestion | Persist permitted Bronze and Silver records, replay a later filing and verify local parity, rights and recovery. |
| [R20](ACCEPTANCE.md#r20-dimensional-model) | Dimensional financial model | Reconcile Gold facts, conformed dimensions, history and evidence bridges without duplicate amounts. |
| [R21](ACCEPTANCE.md#r21-governed-metrics) | Semantic layer | Query governed Unity Catalog metric views, verify aggregation and demonstrate revocation. |
| [R22](ACCEPTANCE.md#r22-financial-ontology) | Financial ontology | Follow a dated relationship from a common share to the evidence and decisions that change its valuation. |
| [R23](ACCEPTANCE.md#r23-investor-application) | Investor application | Answer all five questions through governed views, verify the end-to-end workflow independently and freeze the tested scope. |
| [R24](ACCEPTANCE.md#r24-01-release-candidate) | Product validation and release | Verify the exact candidate, obtain explicit owner authorization and check the delivered installation. |

Use [issue #8](https://github.com/prashsub/AccountingForValuation/issues/8) for the product outcome, [issue #10](https://github.com/prashsub/AccountingForValuation/issues/10) for coverage recovery and [issue #12](https://github.com/prashsub/AccountingForValuation/issues/12) for Penman validation. [Issue #11](https://github.com/prashsub/AccountingForValuation/issues/11) records the accepted financial platform. Review the [scorecard](CHARTER.md#product-scorecard) at each checkpoint. Preserve the historical R12–R17 evidence and report current performance separately.

## Priorities

**What growth does each price require, and can the business sustain it?** Start with reported facts, show the assumptions behind the no-growth anchor, then compare it with a compatible close. When the evidence runs out, show the exact missing input or judgment and how to correct it.

**First priorities · [Penman dependency audit and reusable accounting knowledge](ACCEPTANCE.md#valuation-dependencies-and-accounting-knowledge).** The [class-level review](docs/PROGRESS.md#r16-13-class-level-checks) verified more movements without establishing a new claim. Determine which missing items actually prevent a stated calculation, then use the best supported cases to test transfer. Under [#10](https://github.com/prashsub/AccountingForValuation/issues/10), start the audit first and make the repository independently actionable. Keep one writer and one active automatic task.

| Task | Deliverable |
|---|---|
| R16-22 · Penman methodology audit | Trace each refusal to the affected output, source, accounting requirement or implementation choice. Quantify which outcomes could change with specific evidence. |
| R16-17 · Knowledge repository | Preserve investigations, generic rules, exceptions, rejected interpretations and their evidence as separate versioned records. |
| R16-18 · Pattern matching | Identify eligible patterns from financial structure, resolve conflicts and abstain safely when scope or evidence differs. |
| R16-19 · Investigation retrieval | Retrieve comparable precedents and counterexamples offline. Prepare source-linked proposals and an evaluation harness without enabling model access. |
| R16-20 · Rule promotion | Require independent approval, transfer evidence, near-miss rejection, revocation and rollback before automatic application. |
| R16-21 · Transfer benchmark | Compare gains from shared rules against both fresh processing and same-issuer replay. Measure correct transfers, false applications and human effort. |
| R16-23 · Portfolio reassessment | Compare the installed workflow on frozen inputs with the rules disabled and enabled. Report gains, remaining dependencies and next decisive tests for each output. |

Start from retained, permitted evidence. Prioritize one pattern that resolves a real accounting problem for a different issuer. A rule library alone cannot establish transfer. The [R16-23 comparison](ACCEPTANCE.md#valuation-dependencies-and-accounting-knowledge) informs the [common-share recovery work](ACCEPTANCE.md#common-share-recovery). It cannot certify the outstanding ownership proof, substitute for R16-16 or release the [isolated study](docs/PROGRESS.md#r16-14-interpretation-study-boundary).

The [intermediate coverage test](ACCEPTANCE.md#portfolio-coverage-recovery) still requires at least 80% completeness for each statement, 50% common claims, 15 defensible Penman dates and 10 valid inversions spanning at least five issuers. Require zero needless downloads and zero repeated intervention on unchanged valid decisions. Keep the [charter scorecard](CHARTER.md#product-scorecard) and independent R16-04 review intact.

### Coverage expansion

1. **Current portfolio first.** Give every requested security and date an attributable result or precise refusal. Show specialist and excluded cases in the complete inventory. Preserve the frozen ordinary-company denominator separately. Continue toward repeatable priced reviews across at least ten distinct issuers and the full charter targets.
2. **100 distinct companies.** After independent coverage acceptance and a separate assignment, define a dated, diverse cohort across industries, fiscal calendars, ownership and accounting presentations. Document the selection rule before sampling. Measure transfer on unseen issuers, analyst time, exception rates and refresh effort. Keep established cases separate.
3. **S&P 500 stretch goal.** After demonstrating transfer, use a permitted point-in-time constituent history. Track companies, listings and share classes separately, including changes in membership. Evaluate bulk ingestion, targeted original retrieval, incremental refresh and exception handling. Report coverage of all constituents alongside model-specific eligibility. No expansion, acquisition or workspace use is authorized by this roadmap.

**R19 and later milestones are on hold.** Keep work local through independent R16-04 acceptance and an explicit owner decision to resume. This includes adapter design. Preserve R10 holds, the [research boundary](docs/ADR-011.md), R6 economics, R9 controls and all financial review and owner gates. Workspace access remains a separate decision.

Follow the [long-term review charter](VISION.md#long-term-investment-reviews). Measure how often the same installed workflow produces traceable accounts, a defensible estimate and a testable explanation of the price. A faster replay alone cannot establish improved coverage.

| Stage | Investor outcome | Evidence of progress |
|---|---|---|
| [R1 · One ticker](ACCEPTANCE.md#r1-01-one-ticker) | Evaluate one real operating company locally with one command. | An installed run produces a sourced indicative range, warnings and reusable HTML/JSON. Exercise an update, an ambiguous case and a refusal. |
| [R2 · Microsoft](ACCEPTANCE.md#r2-01-microsoft-evidence) | Understand the business assumptions behind two dated estimates. | Reconstruct the old path, produce a defensible independent range, show matched price comparisons where supported, challenge expectations and explain changes. Track missing comparisons explicitly. |
| [R2.5 · Interim evidence](ACCEPTANCE.md#r2-04-interim-evidence) | What was already known by each assessment date? | Reconcile the September quarter to annual and trailing figures. Explain the remaining nine months, bridge equity and distributions once, and isolate normalization effects. |
| [R3 · Accounting anchor](ACCEPTANCE.md#r3-01-accounting-anchor) | What does sustainable earnings power support without growth in residual earnings? | Show book, capital charge, residual earnings and anchor per share under explicit assumptions. Repeat without a quote. |
| [R4 · Implied growth](ACCEPTANCE.md#r4-01-implied-growth) | How much of the quote depends on future performance? | Show the signed gap, its share of price and implied residual earnings growth across required returns. Independently reproduce the quote or explain why the inversion fails. |
| [R5 · Funding and duration](ACCEPTANCE.md#r5-01-funding-and-duration) | What must management deliver, and for how long? | Translate each scenario into required returns, reinvestment and distributions. Bound the years of growth needed under an explicit continuation rule. |
| [R6 · Sustainability](ACCEPTANCE.md#r6-01-sustainability) | Has the business demonstrated the economics the price requires? | Deliver two dated reports. Compare historical performance with requirements, cite contrary evidence, explain changes and withhold unsupported conclusions. |
| [R7A · Costco](ACCEPTANCE.md#r7-01-costco-baseline) | Add a second business without embedding its reporting conventions in the engine. | Run Costco first, save and replay its profile, trace measures to source facts and reproduce Microsoft unchanged. Demonstrate the new Costco anchor separately from its legacy controls. |
| [R7B · Five companies](ACCEPTANCE.md#r7-05-five-companies) | See which company knowledge transfers and what still needs review. | Evaluate COST, MSFT, TXN, CVX and CAT at two cutoffs each. Compare first attempts with refreshes. |
| [R7C · Ten-company watchlist](ACCEPTANCE.md#r7-06-ten-companies) | Review changes and unresolved questions in one local report. | Add UNP, CMG, JNJ, DHI and WM. Account for all 20 attempts, distinguish usable anchors from matched quotes and partial results, and prove one-command replay. |

### R8 Improve coverage and automate refresh

Use the same COST, MSFT, TXN, CVX, CAT, UNP, CMG, JNJ, DHI and WM watchlist at 2025-12-19 and 2026-12-18. Measure additional refresh events separately. Preserve the original panel.

| Task | Investor outcome | Demonstration |
|---|---|---|
| [R8-01](ACCEPTANCE.md#r8-01-baseline-and-report) | Inspect a company even when the anchor is withheld. | Fix the earnings-only drill-down and reproduce R7. |
| [R8-02](ACCEPTANCE.md#r8-02-compatible-prices) | Compare supported anchors with compatible quotes across reporting patterns. | Test Costco's special dividend, the shared quote path and evidence-based refusals. |
| [R8-03](ACCEPTANCE.md#r8-03-filing-discovery) | Discover the correct filings for a new date. | Resolve annual, interim and amended filings from stable company knowledge. Preserve dated decisions. |
| [R8-04](ACCEPTANCE.md#r8-04-evidence-coverage) | See what prevents a valuation and recover missing evidence. | Reconcile permitted annual and interim inputs across the eight partial companies. Show precise residual gaps. |
| [R8-05](ACCEPTANCE.md#r8-05-shared-valuation) | Obtain more defensible anchors from the same Penman calculation. | Move eligible annual observations into the shared workflow. Prove a reporting pattern transfers across issuers. |
| [R8-06](ACCEPTANCE.md#r8-06-incremental-refresh) | Refresh the watchlist with one local command. | Process newly available evidence without manual date edits. Distinguish new filings, amendments, quote updates and unchanged replay. |
| [R8-07](ACCEPTANCE.md#r8-07-watchlist-results) | See which results improved, why and how much manual work remains. | Compare the same 20 slots with R7, verify HTML and JSON and publish safe coverage and intervention counts. |

**Coverage targets per cutoff.** Retain reconciled evidence for 10/10, aim for at least 5/10 indicative anchors and 5/10 compatible priced comparisons. Report implied growth separately. Record any shortfall and the evidence needed to resolve it. Never relax an evidence test to hit a target.

**Assisted onboarding is expected.** Budget for manual review across roughly the first 100 companies as the importer matures. R8 stays at ten. Store the reason for each intervention, test recurring patterns on other companies and measure automatic reuse separately from first-time setup and cache hits. See [how rules become reusable](ARCHITECTURE.md#learning-from-assisted-onboarding).

### R9 Usable valuations and refresh

The [R8 results](docs/REFRESH.md#measured-coverage) cover all ten companies at both cutoffs. MSFT, COST and UNP reached indicative anchors. Only MSFT reached a matched close and implied growth. R8 processed a later TXN filing in isolation. R9 must demonstrate new information moving through the full watchlist.

Keep MSFT, COST, UNP, TXN, CMG, WM, CVX, CAT, JNJ and DHI fixed at 2025-12-19 and 2026-12-18 for comparison. Run rolling refresh trials separately.

| Task | Investor outcome | Demonstration |
|---|---|---|
| [R9-01](ACCEPTANCE.md#r9-01-historical-prices) | Can I trust this close? | Import permitted raw closes through a shared interface. Validate rights, security, session, corporate actions and independent corroboration. |
| [R9-02](ACCEPTANCE.md#r9-02-costco-and-union-pacific) | How much depends on a judgment? | Compare COST under alternative interest income assumptions and UNP on a standalone basis. Label conditional results and explain refusals. |
| [R9-03](ACCEPTANCE.md#r9-03-participating-securities) | What belongs to common shareholders? | Reconcile TXN participating claims, equity and earnings together. |
| [R9-04](ACCEPTANCE.md#r9-04-share-movements) | What did dilution and repurchases cost? | Reconcile CMG and WM share movements and compensation. Test transfer against UNP. |
| [R9-05](ACCEPTANCE.md#r9-05-operating-and-financing-activities) | Which earnings can support the anchor? | Separate operating, financing and outside claims for CVX, CAT, JNJ and DHI. |
| [R9-06](ACCEPTANCE.md#r9-06-watchlist-refresh) | What changed since my last review? | Refresh all ten with one local command. Process staggered filings and quote updates without editing company files or dates. |
| [R9-07](ACCEPTANCE.md#r9-07-investor-review) | Is the implied growth plausible? | Show requirements against historical evidence, explain changes and demonstrate how to correct and replay a blocked case. |

| Measure | R8 | R9 target | Stretch |
|---|---:|---:|---:|
| Reconciled companies per cutoff | 10 | 10 | 10 |
| Indicative anchors per cutoff | 3 | 5 | 7 |
| Matched valuations per cutoff | 1 | 5 | 7 |
| Valid implied growth results per cutoff | 1 | 5 | 7 |
| Validated cross-company accounting patterns in total | 1 | 3 | 5 |

Count each company once per measure per cutoff. Show conditional-only comparisons separately. Five matches require four additions beyond Microsoft, including at least two new anchors. Coverage is a goal. Require proof for every result, explain shortfalls and preserve financial checks.

### What carries forward

Every onboarding saves [company knowledge](ARCHITECTURE.md#company-profiles-and-refresh) and preserves [facts, dimensions and relationships](ARCHITECTURE.md#facts-dimensions-and-relationships) for a future semantic model and ontology. Use the existing evidence and calculations. R7 through R9 use a separate development cohort comprising Costco plus the nine available M13 development issuers. Preserve the original [ten-industry test](ACCEPTANCE.md#validation-panel) unchanged.

### R9 continuation

The [final R9 comparison](docs/INVESTOR-REVIEW.md#settlement-comparison) reached four and six anchors and two and one valid growth comparisons at the respective cutoffs. Preserve all twenty original assessments as separate controls. Record any overlap with the new study only once within that study.

- [R9-08](ACCEPTANCE.md#r9-08-pricing-policy) · Version the price evidence policy.
- [R9-09](ACCEPTANCE.md#r9-09-permitted-raw-prices) · Support permitted historical and ongoing prices.
- [R9-10](ACCEPTANCE.md#r9-10-rolling-sessions) · Advance from filing to eligible close.
- [R9-11](ACCEPTANCE.md#r9-11-comparison-retry) · Retry the blocked comparison.
- [R9-12](ACCEPTANCE.md#r9-12-additional-anchors) · Test two further accounting bridges.
- [R9-13](ACCEPTANCE.md#r9-13-review-and-readiness) · Verify results and private readiness.

### R10 Private watchlists

**Can someone install the open-source application, enter tickers and understand what each price requires without sharing their portfolio?** Start with a local text file, permitted financial evidence and a working offline example. No brokerage integration, brokerage exports, positions, credentials, paid subscriptions or hosted services. Keep the same workflow available to every user. Read the selection and order from local configuration only.

| Stage | Task | Investor outcome | Proof |
|---|---|---|---|
| R10A | [R10-01](ACCEPTANCE.md#r10-01-local-watchlist) | Open any local watchlist | Accept a simple ticker list and resolve dated security identities. Demonstrate a clean offline start without an account. |
| R10A | [R10-02](ACCEPTANCE.md#r10-02-market-evidence) | Check where the price came from | Use permitted non-broker sources, disclose rights and quality, and preserve price-free research. |
| R10A | [R10-03](ACCEPTANCE.md#r10-03-pilot-assessments) | Evaluate the priority pilot | Reuse existing profiles and measure each step from reported facts to a defensible growth requirement. |
| R10B | [R10-04](ACCEPTANCE.md#r10-04-operating-companies) | Onboard the remaining operating businesses | Explain normalization, dilution, capital needs and losses. Retain partial work when a comparison is unsafe. |
| R10B | [R10-05](ACCEPTANCE.md#r10-05-reusable-judgments) | Reduce repeated manual review | Prove a reviewed exception transfers across issuers, rejects a near miss and can be reversed. |
| R10C | [R10-06](ACCEPTANCE.md#r10-06-specialized-businesses) | Review banks and holding companies | Test common capital, financing and look-through claims. Show where the operating model is unsuitable. |
| R10C | [R10-07](ACCEPTANCE.md#r10-07-international-securities) | Reconcile listings and currencies | Verify share classes, depositary receipts, unit ratios, currency and timing. Flag overlapping exposures. |
| R10D | [R10-08](ACCEPTANCE.md#r10-08-incremental-refresh) | Refresh the whole list locally | Prove filing and price updates advance independently and isolate unavailable inputs. |
| R10D | [R10-09](ACCEPTANCE.md#r10-09-investor-dashboard) | Review expectations and changes | Produce a private, interactive local dashboard with evidence, uncertainties and actionable gaps. |
| R10D | [R10-10](ACCEPTANCE.md#r10-10-final-verification) | Verify coverage and privacy | Reconcile every requested security, independently check the economics and verify a public installation cannot expose private data. |

**R10A pilot targets.** For the first ten priority securities aim for ten reconciliations, eight defensible anchors, seven full A/B price comparisons and seven valid implied growth assessments. Aim for five validated accounting patterns in total and no repeated entry for unchanged mappings. Use the latest fixed R9 cutoff for scoring. Report earlier comparisons and rolling events separately. Keep refusals visible and measure shortfalls without relaxing a check.

**R10B and R10C** cover the rest of the configured queue, including cases that need specialized analysis. **R10D** brings every row together for a weekly review on demand. Keep the private report complete even when a business cannot be valued. Share only reproducible methods and privacy-safe evidence.

### R11 Reusable financials

**Can one ticker reach a defensible estimate and a testable growth requirement from live public sources?** Follow [issue #6](https://github.com/prashsub/AccountingForValuation/issues/6), [ADR 013](docs/ADR-013.md) and the [R11 acceptance criteria](ACCEPTANCE.md#r11-reusable-financials). Retain reusable accounts even when a comparison fails. Record assistance and the reasons for exceptions in private profiles.

| Stage | Outcome | Decisive evidence |
|---|---|---|
| R11-01–02 | Locate losses from ticker through implied growth and define durable records. | Freeze a real operating-company sample before seeing results. Baseline each stage and distinguish unavailable inputs, software failures and accounting questions. |
| R11-03–05 | Discover annual, interim and amended filings by cutoff, acquire permitted originals and fill historical gaps. | Rebuild financials offline from retained evidence. A separate reader opens complete and partial cases with Penman disabled. Discovery alone earns no ingestion credit. |
| R11-06–07 | Isolate Penman and refresh only affected stages. | Reproduce prior economics, ingest a later filing without repeating valid judgments, and change a close without recalculating accounts. |
| R11-08–09 | Prove a complete review on an ordinary issuer beyond the control. | From an empty private store, use the installed CLI to retrieve original SEC filings and a permitted historical raw close live for the same case. Independently verify the receipts, economics and offline replay. |

**Completion requires [live evidence](ACCEPTANCE.md#r11-08-demonstrate-the-investor-review).** Reconcile the downloaded statements, freeze the price-independent Penman estimate and compare it with the eligible Tier A or B close. Solve for implied residual earnings growth and reproduce the close within one cent. Compare coverage and manual effort across the original sample. Acquisition is a bounded, zero-cost step under the R11 assignment. No ongoing market feed is required.

The [independent R11 review](docs/reviews/d4aaf61/README.md) accepted the repaired implementation. The fresh run produced one priced assessment with accounting assistance. The separate matched workflow retained three valid inversions across ten attempts. Keep these workloads separate when measuring transfer. R11 access permissions have expired.

### R12 Operating-company coverage

**Can an investor start with a ticker and date, understand the accounting and test the growth priced in?** See [issue #7](https://github.com/prashsub/AccountingForValuation/issues/7) and [acceptance](ACCEPTANCE.md#r12-operating-company-coverage). Use one local workflow for a ticker and a batch. Preserve the same financial records for other engines. Show gaps and reused judgments at the point where they matter.

| Task | Focus | Evidence |
|---|---|---|
| [R12-01](ACCEPTANCE.md#r12-01-private-benchmark) | Private benchmark | Freeze the ordinary-company population and dated baseline. Measure coverage, effort and exclusions. |
| [R12-02](ACCEPTANCE.md#r12-02-ticker-and-filing-discovery) | Ticker and filing discovery | Resolve dated listings and automatically select eligible filing packages. Verify acquisition and gap recovery. |
| [R12-03](ACCEPTANCE.md#r12-03-standardized-statements) | Standardized statements | Extract complete and partial statements with source contexts, versions and reproducible mappings. |
| [R12-04](ACCEPTANCE.md#r12-04-common-shareholder-reconciliation) | Common shareholder reconciliation | Reconcile earnings, equity movements, shares and distributions. Explain and reverse adjustments. |
| [R12-05](ACCEPTANCE.md#r12-05-penman-inputs) | Penman inputs | Value an ordinary common claim without a forced treasury adjustment. Preserve the specialized path and refusals. |
| [R12-06](ACCEPTANCE.md#r12-06-historical-close-providers) | Historical close providers | Support interchangeable permitted price sources. Test dated compatibility, conflicts and withdrawal. |
| [R12-07](ACCEPTANCE.md#r12-07-reusable-onboarding) | Reusable onboarding | Prove cross-issuer transfer, near-miss rejection, rollback and later filing reuse. Measure manual work. |
| [R12-08](ACCEPTANCE.md#r12-08-live-coverage-demonstration) | Live coverage demonstration | Run the frozen sample from an empty store. Prove a new live priced case, a second reconciliation and offline replay. |
| [R12-09](ACCEPTANCE.md#r12-09-independent-review) | Independent review | Verify the exact SHA, live receipts, coverage, financial calculations and privacy. Record disposition. |

**Engineering targets.** Across all in-scope security dates aim for 100% identity resolution, at least 95% filing discovery, 90% reconciliation and 80% defensible valuations. Aim for eligible historical closes on at least 95% of those valuations. Report successful inversions separately. Target full source traceability and zero repeat entry of unchanged, still-valid judgments. Separate assisted results, first-pass results and refreshes. Explain every shortfall without weakening an accounting or price check.

**Completion.** Require a new live result with both downloads for the same case, transfer beyond it and independent verification. Controls or cached replay alone cannot close the milestone. Use bounded, authorized, free sources only. Keep the population and outcomes private. The [backlog](BACKLOG.md) controls the work. Stop before R13.

### After operating company coverage

R13 demonstrated local module reliability and support boundaries. R14 linked a prior review to a later filing. Distinct paired repricing remains open. The [new plan](#v1-shipping-plan) requires measured transfer, portable methods and the complete investment review. Independent work on financial interfaces may proceed while coverage gaps are repaired. Keep release downstream of both.

Specialist valuation methods for banks, holding structures and international claims require separate evidence. Keep their limitations visible. Defer broad forecasting, peer research and hosting. Brokerage integration, trading and continuous monitoring remain outside the charter.

### Databricks review milestone

Plan the project owner's first hands-on review after the [Databricks pipeline](ARCHITECTURE.md#databricks-investment-review) stores permitted source evidence and every derived stage, builds a dimensional model and exposes the five investment questions through Unity Catalog metric views. First verify financial parity, traceability, access controls and incremental refresh with a supported case and a withheld case across two cutoffs. A local demonstration cannot establish this milestone.

R19–R23 require separately authorized workspace evidence for completion. Keep local modules usable throughout. Prepare the owner's first hands-on review only after independent verification of the integrated application. Packaging follows this milestone. No personal trial is needed to progress the earlier modules.

### How we measure progress

Retain the historical [M15](docs/BENCHMARK.md#equivalent-annual-execution) baseline with 18 development dates, eight annual common earnings observations and zero currently eligible intrinsic values. Original Microsoft figures remain frozen experiments. Publish safe aggregate evidence in the existing progress log. Count issuers as well as dates. Break out indicative, supported, matched-price, assisted, unassisted, withheld and failed results. Never count a rerun as another company. Track evidence coverage, first onboarding versus refresh time, manual interventions, material errors, forecast accuracy when outcomes mature and unexplained valuation changes. Mark unmeasured items unknown.

Keep the normalized reader optional. The equivalent workload retained 18 reconciliations and added 2,417,997 logical bytes. Revisit only for a demonstrable improvement. Preserve the [metric definitions and relationships](ARCHITECTURE.md#facts-dimensions-and-relationships) needed for the Databricks review.

## Earlier milestones and retained safeguards

The rows below preserve the original exit tests. They do not set execution order for the reset.

| Milestone | Investor or contributor outcome | Exit demonstration |
|---|---|---|
| M0 · Reliable history | A review survives restarts and cannot silently follow changed evidence | Resolve all four [independent findings](docs/reviews/e38018f/AFV-Independent-Review.md) and retain every existing behavior under test. Independent verification closes the checkpoint. |
| M1 · Financial evidence | Every selected figure explains its source, period, units, vintage and claim | Demonstrate a correction, quarterly and cumulative flows, and an unsupported claim through the same selection contract. |
| M2 · Reversible research | Explain how a second filing changes an earlier assessment | Reproduce both dates, reverse one choice and reconcile per-share differences, including any unallocated amount. |
| M3 · Provider interchange | A contributor can compare a second reader without changing the financial core | Demonstrate synthetic parity, then evaluate an actual inline filing independently. Keep adoption conditional on the evidence. |
| M4 · Multiple valuation methods | An investor can compare independent calculations and challenge assumptions | Reconcile matched residual earnings and cash flows. Explain one deliberate disagreement and preserve a valid forward result when inversion is unavailable. |
| M5 · Periodic watchlist | A local user can refresh only affected cases and see why the view changed | Rehearse no change, amendment, quote-only, missing quote and failed provider in an offline multi-issuer run. |
| M6 · Portable execution | The identical research example can run through a thin optional deployment adapter | [Free Edition parity verified](docs/PROGRESS.md#m6-02-free-edition-parity) for the two-date synthetic comparison. |
| M7 · Contributor preview | A new contributor can install, reproduce and extend a worked example | Verify empty-directory installation, an extension guide and release evidence. Publication is a separate owner decision. |
| M8 · Real-company validation | Trace what changed between two filings for one operating company | [Issue #1](https://github.com/prashsub/AccountingForValuation/issues/1) · Reproduce both dated valuations, explain the difference and show when to withhold. |
| M9 · Ten-industry watchlist | Enter tickers once, compare dated assessments and inspect changes on desktop or phone | [#3](https://github.com/prashsub/AccountingForValuation/issues/3) · Run the [M9](ACCEPTANCE.md#m9-ten-industry-watchlist) panel with no issuer logic, verify [historical identity](ACCEPTANCE.md#m9-05-historical-identity) and [change attribution](ACCEPTANCE.md#m9-06-receipt-and-change-attribution), prove replay and show actionable reasons for missing results. |
| M9B · Real filing coverage | Process actual filings across different presentations and source historical closes independently | [#5](https://github.com/prashsub/AccountingForValuation/issues/5) · [Verify extraction, reconciliation and transfer](ACCEPTANCE.md#m9b-real-filing-coverage) to an issuer held out of mapping design. M9-04 retains the full panel proof. |
| M10 · Penman methodology audit | See exactly which principles the implementation supports and where it departs from the book | [#4](https://github.com/prashsub/AccountingForValuation/issues/4) · Trace all ten chapters of *Accounting for Value* to the pinned implementation, [metric definitions](ACCEPTANCE.md#financial-metric-definitions), original checks and prioritized findings under the [audit criteria](ACCEPTANCE.md#m10-penman-methodology-audit). |
| M11 · Intrinsic value and entry price | See what the common share is worth, whether the quote meets an explicit purchase rule and what would change the answer | [M11 checks](ACCEPTANCE.md#m11-intrinsic-value-and-entry-price) · Reproduce a two-date equity assessment, a withheld counterexample and separation from operating-model results. Use the existing [watchlist tracker](https://github.com/prashsub/AccountingForValuation/issues/3). |
| M12 · Challenge the valuation | Explain which business assumptions drive the gap between price and intrinsic value and when the conclusion changes | [Reproduce and challenge both dates](ACCEPTANCE.md#m12-methodology-challenge) without fitting forecasts to quotes. Retain unresolved disagreements for review. |
| M13 · Reuse standardized statements | Run diverse companies through one workflow and measure the work each additional company requires | [Compare actual provider output](ACCEPTANCE.md#m13-provider-reuse-and-coverage), validate the shared inputs, freeze the rules and use the original M9B and M9 tests for the ten-company proof. |
| M14 · Transfer beyond Microsoft | Measure what normalization saves and obtain a second two-date equity forecast | [Prove actual reuse and transfer](ACCEPTANCE.md#m14-transfer-beyond-microsoft), stress continuation assumptions and prepare the original replay for independent review. |
| M15 · Annual evidence and transfer | Verify complete filing history and connect annual controls to the existing equity engine | [Test on original evidence](ACCEPTANCE.md#m15-annual-evidence-and-transfer), measure like-for-like provider reuse and keep M14-03 open until an additional real pair qualifies. |
| M16 · Paused · Restore evidence and test transfer | Distinguish verified rights from missing history and advance the unsupported annual earnings cases | [Repair page and item handling](ACCEPTANCE.md#m16-restore-evidence-and-test-transfer), assess events independently and measure confirmed additional coverage. |

[Shared delivery](docs/ADR-004.md) remains optional and deferred. Keep local Python and the shared assessment contract independent of hosting, native clients and Databricks. No cloud deployment is a prerequisite for the research workflow.

For a research preview, require independently verified M0 repairs, a clean installation and a runnable evidence trail. Require M1–M5 and documented coverage before claiming broader scanner support. A completed audit can identify important gaps. Avoid claims of complete fidelity, exclusive capability, universal issuer support or deployment readiness without proof.

## Review archive

[Full research vision and architecture review at 4f686f0](docs/reviews/4f686f0/AFV-Research-Vision-and-Architecture-Review.md) · Historical copy including the original draft label, verification notes and recommendations. See the [later identity and attribution decisions](docs/ADR-006.md) for follow-up. Use the [vision](VISION.md) for long-term direction and the [backlog](BACKLOG.md) for current work.

[Full Penman and normalization review at 2f939df](docs/reviews/2f939df/AFV-Penman-Normalization-Review.md) · Full text with original pre-publication wording and normalized Markdown whitespace. Its calculations are independent controls. The [target architecture](ARCHITECTURE.md) and [ADR 008](docs/ADR-008.md) add the investor’s purchase criterion. Follow the [backlog](BACKLOG.md) for work and permissions in the current session for external actions.
