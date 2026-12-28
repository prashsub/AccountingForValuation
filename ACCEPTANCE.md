# Acceptance and evidence

A task is done when the behavior in its [backlog row](BACKLOG.md) is demonstrated, the applicable tests pass, and the [progress log](docs/PROGRESS.md) or linked commit records reproducible evidence. A plan, simulation or test count alone cannot establish a real financial or deployment outcome.

## Public commands

Use the repository root and a Python 3.11+ environment with the project and test extra installed per [README](README.md). The example assumes that environment is active. Use a clean install after changing the package. No private dataset, contact, token or remote service is needed for the public checks.

```powershell
python tools/check_plan.py
python tools/check_plan.py --next
python -m pytest -q tools/test_check_plan.py
python -m pytest -q -ra tests
python -I -m pytest -q -ra --import-mode=importlib tests
python -m pip check
git diff --check
git diff --cached --check
```

Run the maintained independent regressions and boundary tests explicitly for evidence changes. They are already included in the application suite. The [archive](docs/reviews/e38018f/README.md) links to the original file.

```powershell
python -I -m pytest -q -ra --import-mode=importlib tests/test_afv_review.py tests/test_evidence_history.py
```

Check native command exit codes individually in PowerShell. Record failures before continuing. Never infer success from the last command in a sequence. For planner-only edits, run the planner, its tests and link checks. For code edits, run the targeted tests, source suite and corresponding independent cases. Run the full installed-wheel gate before closing M0 and after packaging, interface, persistence or milestone changes.

## R1 and R2 delivery rules

**Deliver the report first.** Follow [ADR 011](docs/ADR-011.md) and the [architecture](ARCHITECTURE.md#single-ticker-research-path). Run one automatic row at a time in planner order. R2-01 and R2-02 can contain useful independent work if the R1 path blocks. Record the exact missing input and the highest supported result, then continue eligible work. Preserve the existing M gates and frozen replays. The [next sprint](#r25-through-r6-delivery-rules) builds on these completed tasks. M16 is paused even if an old condition changes.

- Use existing permitted local real captures only. No purchases, new quotes, filing downloads, SEC contact reuse, PG access, synthetic financial examples or hosted services. No new infrastructure, company hardcoding, vendor surveys or changes to defaults. Read-only reference to the existing [Penman audit](docs/PENMAN-AUDIT.md) is sufficient. Keep restricted materials outside Git.
- Reproduce the reviewed baseline once. Follow [public commands](#public-commands) and the [wheel controls](#installed-wheel-and-financial-controls). Run the archived cases listed under [M11](#m11-intrinsic-value-and-entry-price) explicitly. Record the exact [three inherited failures](docs/reviews/a3d1fcf/README.md) at 793145e, two partitions of the incorporated accession test and one spaced item test. Do not edit, skip or mark them expected. Report them separately and never claim the full archive is green while they persist. Only unchanged, unrelated baseline failures can remain open for these research tasks. A new regression or reliance on a compromised conclusion blocks the affected work.
- Test from source and a fresh isolated wheel at each milestone. Check the real local report at desktop and mobile widths. Reuse the progress log with safe commands, counts, first run versus refresh, analyst interventions, limitations and verified commit references. Keep issue #3 and #5 closure conditions unchanged.

### R1-01 One ticker

Implement a thin end-to-end workflow in the existing CLI. Prefer `valuation evaluate MSFT --as-of YYYY-MM-DD` with local inputs selected through configuration or explicit paths. After one-time setup, a single command should run outside the checkout. No new provider or private service required. Prefer the retained Microsoft annual filings for fastest reuse. If another permitted issuer has stronger evidence, explain the choice.

- Resolve security and eligible filing, reconcile assets and liabilities, common book basis and earnings, report currency, units, ending and weighted shares, material changes in equity and applicable adjustments. Preserve reported amounts and fact references. Demonstrate one real issuer with a supported indicative per-share range. Do not count a refusal, a replay of old prices or an EPS multiple as this result.
- Use the shared residual earnings calculation. Show opening common equity plus discounted annual residuals plus discounted continuation, divided on a consistent share basis. Reconcile payouts, share changes and direct equity movements. Support explicit bear, base and bull assumptions. Keep price outside the forward function. Persist readable JSON with date, assumptions, method, status and reasons.
- Use a versioned, declarative issuer and security profile for source mappings, scoped exceptions and assumptions. Provide safe setup instructions. Use the existing local stores and preserve old formats. No new framework.

### R1-02 Materiality and reuse

Prove that an incomplete deep review does not automatically suppress an otherwise supported screen. Show a documented nonmaterial case, a sensitivity with credible bounds, and a refusal using real observations or their withdrawal. Show combined effects on value per share and on the comparison. Never use a blanket tolerance, silent zero, unresolved material class or unreliable denominator. Retain TXN participation and Costco controls. Require valid data permissions at point of use.

Demonstrate an unchanged rerun, later filing, superseded profile entry, reversal, evidence removal and restoration. Revalidate only affected assumptions. Changing a quote cannot change the forecast or valuation identity. Removing quote permission suppresses price-derived fields including cached comparisons. Confirm a provisional result cannot reach the strict entry evaluator, including after serialization and replay.

### R1-03 Investor report

Render the stored assessment as self-contained HTML and JSON with matching numbers and a short CLI summary. Lead with ticker, claim, date, research level, bear/base/bull values, matched price, signed discount to base with the denominator labeled, relation to range and the most influential assumption. Show unresolved inputs, source links when permitted, analyst assistance, which change would alter the result and differences from the prior run. Persist one usable example privately and document the command.

Compare only when price permissions, security, currency, split basis and date align. Apply a justified, explicit bridge when the market date differs. Show what is missing for a comparison otherwise. A quote-free report remains useful. Test below/inside/above, both endpoints, uncertain classification and missing-price behavior. Keep the original personal margin unset. No purchase verdict or entry ceiling from an indicative estimate.

### R2-01 Microsoft evidence

Build separate as-known snapshots for the 2025 and 2026 fiscal years, with decision-date targets of December 19, 2025 and December 18, 2026. Use only evidence available at each cutoff. Distinguish fiscal, publication, observation, interim, forecast and price dates. Use available comparable history, aiming for five to ten years where supported. Disclose missing years. Never use later performance to tune the earlier model.

Reconstruct the original [December 2025 experiment](docs/reviews/10310c9/README.md) and the frozen 2026 control. Explain the 2025 rise to roughly USD 23.78 economic earnings per share in year five and fall to USD 12.12 in year ten. Reconcile that decline to fixed book, full payout and expiring excess returns. Distinguish economic earnings from GAAP EPS and project assumptions from Penman identities. Keep these historical controls separate from the new thesis. Never use them as forecast targets.

### R2-02 Business forecast

Use the same general model and dated profile mechanism. Explain the evidence behind revenue growth, sustainable operating margin, tax, reinvestment, capital intensity, depreciation, incremental profitability, leverage, distributions, award replacement and dilution. Where available, use cloud and infrastructure economics to challenge assumptions. Disclose estimates and unresolved limits. Avoid double counting compensation, cash, debt or reinvestment.

Separate returns on existing capital from returns on incremental investment. Derive growth from funded investment and profitability. Show annual book, charge, earnings, residuals, return, payout and shares. Compare immediate expiry, finite advantage, persistence and a gradual decline in incremental returns. Challenge any abrupt earnings drop. Vary the hurdle and duration, explain continuing value's contribution and justify scenario selection before accessing price. Do not select the base by proximity to the quote. Verify each supported case against separately discounted distributions within one cent under the same economics and explain every material difference from the original experiment.

### R2-03 Two date demonstration

Run both dates through the same installed R1 command. Preserve the original 108 sensitivities and old experiments separately. Deliver two real, price-independent Microsoft ranges with evidence, explanations, sensitivities and explicit achieved status. Explain changes due to filings, business assumptions, valuation method, passage of time and price. Label any unexplained residual. Prove that the later run cannot change the earlier one. A report with an unsupported range is partial work.

For every eligible price comparison, show price relative to the range, implied residual growth or return if identifiable, and test economic feasibility. Reprice within one cent. Label implied expectations separately from forward estimates. Attempt both permitted historical closes. If a match cannot be supported, retain the valid annual range and record the specific gap. Count a missing comparison explicitly and leave this end-to-end task blocked if neither date has a defensible comparison. Report the exact counts for ranges, comparisons and refusals. No new GO or NO-GO follows.

## R2.5 through R6 delivery rules

Follow the [vision](VISION.md), [queue](BACKLOG.md) and [R1 and R2 controls](#r1-and-r2-delivery-rules) on evidence, privacy, regressions and installed runs. Use Microsoft at 2025-12-19 and 2026-12-18 with the existing permitted captures. Reuse the installed ticker workflow, shared model and report formats. Keep the new analysis opt-in and indicative. No financial default, investment decision or issue closure changes. Preserve the frozen R1/R2 outputs, 108 sensitivities, M13 freeze, PG holdout and M16 pause.

- Reproduce the [review findings](docs/reviews/46f3437/README.md) first. Include its [12 checks](docs/reviews/46f3437/acceptance_cases.py) alongside existing archives. Run the [public commands](#public-commands) and [wheel checks](#installed-wheel-and-financial-controls) at each milestone. Record inherited failures separately. Protect all earlier evidence and record new assumptions by version. No tuning to a quote or later outcome.
- Exercise each stage on both dates. Test supported calculations independently and invalid inputs explicitly. Record exact counts, missing prerequisites and safe evidence in the progress log. Missing private inputs block the corresponding demonstration. A mathematical refusal with verified inputs is a valid outcome. Demonstrate a successful real calculation for each quantitative stage before closing it. Never commit private inputs, quotes, inferred rates or generated reports.

### R2-04 Interim evidence

R2.5 addresses the flat first year documented in the review. Reconstruct the annual and September-quarter evidence as known at each cutoff. For additive flows reconcile trailing twelve months to annual less prior comparable quarter plus current quarter. Reconcile common earnings, book, investment, shares, net distributions and the remaining date adjustment. Use period-end balances for stocks. Prove no duplicate quarter, dividend, capital charge or use of later filings.

Show the original implied remaining nine months beside a transparent seasonal baseline using actual Q1 plus the prior comparable nine months. Explain any departures. Keep this fiscal-year diagnostic separate from forward twelve-month earnings power. Reconcile each permitted normalization to the reported amount and show sensitivity to material nonrecurring items. Label unsupported adjustments. Limit new forward estimates to one year unless a second is justified. No forecasting platform or model search.

### R3-01 Accounting anchor

At one economic date and on a consistent common equity basis show opening book B, sustainable next-year earnings E, required equity return r, capital charge rB and residual earnings RE = E − rB. For positive r and a defensible level stream, compute A = B + RE/r. Cross-check against E/r before date adjustments. Show total and per-share reconciliation, share basis, timing, persistence assumption and sensitivity to normalization. Withhold unsupported persistence.

Distinguish the anchor from reported book, the original five-year model and any investment conclusion. Use the existing 8%, 10% and 12% research hurdles as sensitivities with other economic inputs held fixed. Prove that removing or changing a quote leaves the frozen inputs and anchors unchanged.

### R4-01 Implied growth

Match only compatible dated quotes. Report signed price less dated anchor in currency per share and as a fraction of the positive quote. Reconcile book, capitalized residuals, timing and gap to price. For each hurdle recompute RE. On the same date and basis as B, solve P = B + RE/(r − g) for perpetual residual earnings growth. Reverse the date bridge before solving and restore it when checking the quote. Keep the existing post-year-five inversion separate.

Independently reprice every accepted solution to within one cent per share. Test zero and negative growth, missing quotes, near-zero denominators, nonpositive residuals, incompatible signs, instability and non-convergence. Explain any refusal or ambiguity. Require g < r for this perpetuity. Show that growth is conditional on the assumptions and distinct from sales or EPS growth.

### R5-01 Funding and duration

Under stated, consistent incremental equity returns, translate required changes in residual earnings into earnings, reinvestment, retention and feasible distributions. Reconcile book roll-forward and funding timing. Separate measured returns from assumed ones. Flag insufficient spreads, payout conflicts and external capital needs. Distinguish a limiting retention ratio from the first year's funding need.

For a disclosed range of growth rates, vary the number of growth years from a common first residual, then hold residual earnings level. Document the first growth period and terminal timing. Verify the crossing with adjacent annual values or independently reprice an exact solution. Distinguish an anchor already sufficient, a finite crossing, a search bound and mathematical impossibility. A finite growth phase may exceed r. Keep duration conditional on the continuation rule and separate from the life of the business.

### R6-01 Sustainability

Compare requirements with like-for-like historical residual earnings, margins, asset turnover, capital intensity, incremental returns and funding capacity. Show comparable 3-, 5- and 10-year windows where supported, actual periods used and explicit gaps. Avoid growth rates across invalid bases. Flag distortion from financing, acquisitions, share changes and investment gains where material. Cite filing context, dates, calculation and contrary evidence for each judgment. Explain what a later filing could confirm or disprove. No opaque score or forced verdict.

Run both cutoffs through the installed CLI outside the checkout. Inspect HTML at desktop and mobile widths and verify JSON parity, offline replay and earlier-date immutability. Lead with the accounting anchor, price gap, conditional requirements and evidence for and against sustainability. Explain the change across dates by fundamentals, adjustments, assumptions, time and market price, identifying any remainder. Show unavailable comparisons and limitations prominently. Keep the R2 scenarios separately accessible.

## R7 Watchlist transfer

Use [R7 on the roadmap](ROADMAP.md#priorities), the [profile contract](ARCHITECTURE.md#company-profiles-and-refresh) and [dimensional views](ARCHITECTURE.md#facts-dimensions-and-relationships). Test the existing R6 Penman economics across companies. Skip R6.5. No new forecasting engine or investment decisions. R7A maps to R7-01 through R7-04, R7B to R7-05 and R7C to R7-06 and R7-07.

**Scope and evidence.** Use 2025-12-19 and 2026-12-18 as decision cutoffs, respecting each issuer's fiscal calendar and actual information availability. Start with existing authorized real evidence. Reuse authorized imports within their permissions. No new permission to use a contact, acquire restricted data, spend, deploy or publish private material. Record missing access precisely. Only use compatible, permitted dated prices. Keep the [original panel](#validation-panel), M13 freeze, sealed PG evidence, M16 pause and all prior gates intact. Never load PG in a mixed export. These are development companies, not an unseen validation set.

**Assessment rules.** Attempt the installed workflow unchanged for each new issuer before adapting it. Preserve failures. Prefer configuration for supported mappings and shared rules for observed accounting patterns. No ticker branches, executable profile formulas, stored answers or silent changes to assumptions. Keep the economics versioned and independent of price. Preserve useful lower-level results if a higher level fails. Distinguish measured facts, supported adjustments, research assumptions, indicative anchors and compatible price comparisons. Count a refusal separately from an error. Never equate a historical control, missing quote, copied output or unsupported estimate with a successful transfer.

**Checks.** Follow [public commands](#public-commands) and [installed checks](#installed-wheel-and-financial-controls). At each stage run planner, source, fresh isolated wheel, boundary and independent archive tests, including the [R2 review](docs/reviews/46f3437/acceptance_cases.py). At 5169d01 the baseline was 433 application passes per installation, 25 planner passes and 62 archive passes with [three inherited failures](docs/reviews/a3d1fcf/README.md). Preserve their visibility. Block any affected claim and all new regressions. Preserve R2 sensitivities, both Microsoft R6 results and prior Costco replays. Update progress with safe commands, results, limitations and recovery steps. Keep issues #3 and #5 open.

### R7-01 Costco baseline

Run COST first, before changing code. Inventory the two eligible information sets, profile requirements and quote permissions. Preserve both command outcomes, including exact first failures and affected outputs. Identify the smallest reusable change or missing input. Check actual fiscal periods and distributions. Do not assume September interim timing or a Microsoft presentation. This diagnostic can close on a documented refusal.

### R7-02 Company files

Load one versioned, schema-validated configuration per issuer through the existing profile path. Implement [profile files](ARCHITECTURE.md#profile-files-in-r7) for COST and MSFT. Keep private evidence separate. Save and replay at least one real sourced reporting difference, showing the original fact, rule, effect and rationale. Record the profile version used by each run. Demonstrate disabling a rule, reopening its original vintage, rejecting conflicting or expired rules, isolating issuers and flagging a changed filing for revalidation. Reuse unchanged decisions. Keep review status explicit. No profile may overrule an evidence gate.

### R7-03 Costco transfer

Run both dates through the installed shared calculation. Reconcile common book, earnings power, shares, distributions, timing and per-share anchor to original evidence. Independently check the supported economics and rerun without price. Where comparable closes exist, show the premium, implied residual growth, historical challenge and repricing within one cent. Show specific gaps elsewhere. Require a real, reproducible price-independent Costco anchor at least once. Report two-date coverage explicitly. An older Costco replay alone does not qualify. If blocked, leave this row open and continue R7-04 onward using supported evidence.

### R7-04 Dimensional views

Implement the [fact grains and relationships](ARCHITECTURE.md#facts-dimensions-and-relationships) through local read-only views or equivalent projections. Include a small versioned metric dictionary and relationship map for measures actually displayed. Prove two queries on real evidence. Trace a displayed number back to its filing context and any company rule. Compare the same metric across two issuers and dates without look-ahead, duplicate joins or incompatible aggregation. Test stable IDs across refreshes, units, missing states, amendments, dated aliases and permission loss. Use the views in watchlist drill-down or reconciliation. Defer a standalone semantic service or ontology runtime.

### R7-05 Five companies

Keep COST and MSFT, then add TXN, CVX and CAT individually. Run all ten slots on the same workflow, retaining failures and previously supported outputs. Demonstrate a real reconciled financial measure beyond the first two companies. Test a reusable mapping against a second presentation and a counterexample before generalizing. Record first-run and repeat effort, reused decisions, assisted fields, code changes and outstanding evidence by issuer. Reachable lower-level work can proceed while R7-03 is blocked.

### R7-06 Ten companies

Add UNP, CMG, JNJ, DHI and WM without substitutions. Exercise all ten issuers at both cutoffs. For each of 20 slots show the best supported result, assistance, source vintage and every material gap with a recovery action. Report attempts, reconciled fundamentals, anchors, priced comparisons, implied-growth results, refusals and errors separately by date and distinct issuer. Never claim ten valuations from ten attempts. Regress the earlier five with each change.

### R7-07 Watchlist

Provide a documented single local command after setup, using the existing watchlist and assessment paths. Deliver sortable, filterable, mobile-friendly HTML and matching JSON with one row per issuer, both dated assessments, meaningful changes, and drill-down to facts, applied judgments and gaps. Make clear which companies merit further study and why, without a trading recommendation. Show per-share anchor, matched price, signed gap and growth requirements where supported. Separate changes in fundamentals, price, time, profile and assumptions, labeling any remainder.

Verify source-to-display parity, desktop and phone layouts, offline replay, unchanged reuse, isolation of one failed issuer, and price-only refresh without modifying the accounting snapshot. Show a real priced comparison, a partial or withheld case and a traceable change. Document onboarding steps and measured coverage, including unresolved limitations. Leave any unproved required result blocked. R7 completes only when all seven rows have evidence. Stop before R8.

## R8 Coverage and refresh

Follow the [current roadmap](ROADMAP.md#r8-improve-coverage-and-automate-refresh) and [assisted onboarding design](ARCHITECTURE.md#learning-from-assisted-onboarding). Use only COST, MSFT, TXN, CVX, CAT, UNP, CMG, JNJ, DHI and WM. Keep 2025-12-19 and 2026-12-18 fixed for the coverage comparison. Test new information separately. Manual first-time setup is expected. Capture the original failure, decision, evidence, rationale, scope, exclusions, review status, effect and invalidation conditions in versioned company configuration and linked records. Never store an answer as an input.

**Evidence and scope.** Reuse permitted local inputs first. For remaining gaps support bounded, zero-cost, on-demand imports within current authorization and source terms. Respect filing availability, access limits and permitted use of derived measures. Past approvals for specific captures do not authorize unrelated contact reuse. Keep credentials, contacts, receipts, private data, quotes, inferred rates and generated reports outside Git. Maintain offline replay. No new financial defaults, additional issuers, cloud requirement, model search, scheduling, deployment or investment decisions. Keep #3 and #5 open, the original panel and M13 freeze intact, PG sealed and M16 paused. Preserve M11-08 and all decision rights.

**Verification.** Run the [public commands](#public-commands), focused regressions, [fresh isolated wheel](#installed-wheel-and-financial-controls), boundaries and independent archives. Preserve R2, R6 and R7 replays, historical profile support and prior evidence versions. Record exact results and commands in [progress](docs/PROGRESS.md). Identify the [three inherited failures](docs/reviews/a3d1fcf/README.md) separately. Withhold any result relying on a compromised check. No new regressions. For a block, record the missing input, affected outputs and resume command. Continue independent rows using the strongest supported evidence. R8-07 can measure a shortfall without closing another row.

### R8-01 Baseline and report

Verify [5b5dc2f](https://github.com/prashsub/AccountingForValuation/commit/5b5dc2f0ee6a28d3bd7300ffbbe2c54bde901f9b) and the [R7 baseline](docs/WATCHLIST.md#read-the-coverage). Reference counts are 445 application tests per installation, 25 planner tests and 62 independent passes with three inherited failures. Reproduce the JavaScript exception when a forecast exists without anchors. Exercise the real detail interaction, render the supported earnings and reason for withholding, and verify the other rows remain usable. Test full, partial, withheld and failed reports at phone and desktop widths. Preserve HTML and JSON agreement.

### R8-02 Compatible prices

Replace the mapping-name restriction with common eligibility checks. Anchor evidence must be frozen before reading any price. Validate permission, security and claim, currency, raw session close, split history, timing and distribution entitlement independently for each date. Test both Costco dates and the original Microsoft controls. Check the special dividend declaration, record, ex and payment dates against evidence. Reconcile the payable and avoid subtracting it twice. Distinguish the recurring payout decision from any separately supported impact on earnings. Identify an unresolved event or missing quote precisely.

Demonstrate that an eligible fiscal-week assessment reaches the matcher, reprice every supported inverse within one cent and test mismatches, revocation and restoration. No quote can change the accounting snapshot. If a real match remains unavailable, record that gap and verify the rejection path. Report matcher support and actual priced coverage separately.

### R8-03 Filing discovery

Resolve stable identities and fiscal calendars from durable profiles. Find the latest eligible annual and interim reports, amendments and like-period comparatives as of the requested date. Derive new scopes and bind the source, accession, availability, decision and method versions automatically. Keep explicit historical scopes replayable. Exercise a real later filing without a pre-entered later scope, an unchanged filing at a new decision date and a changed or conflicting presentation. Prevent future data leakage, stale overrides and ambiguous amendments. Show which prior decisions were reused or invalidated and why.

### R8-04 Evidence coverage

Start with TXN, CVX, CAT, UNP, CMG, JNJ, DHI and WM at both cutoffs. Inventory each missing input before retrieving anything. Use existing adapters and recover authorized missing evidence. Reconcile fiscal spans, cumulative versus standalone flows, annual and interim earnings, book, class and minority allocations, share changes, distributions and material investment or financing effects as applicable. A later submission record alone cannot update the financials. Identify an eligible annual basis when no newer interim is due. Preserve the actual period and availability on every result. Demonstrate new real reconciliation beyond the R7 annual records. Provide a per-slot gap list that distinguishes unavailable evidence, access, accounting judgment and unsupported code.

### R8-05 Shared valuation

Replace the annual path's unconditional stop with evidence-based eligibility. Feed supported normalized observations to the shared Penman calculation without borrowing another issuer's calendar, payout or claim assumptions. Keep partial evidence inspectable. Require at least one real independently reconciled anchor from the eight formerly partial issuers. Test the price-free identity, timing, share basis and applicable matched price path. Preserve the prior issuer results or attribute each change to evidence or a reviewed correction.

Demonstrate a real manual decision becoming a reusable pattern. Save a local explanation, extract a shared rule with explicit matching conditions, test it on a different company without copying its conclusion, and reject a near miss. Show automatic application and reversal on eligible evidence, plus conflict handling. Keep candidates advisory until validated under existing review rights. No ticker branches. Preserve [fact grains and lineage](ARCHITECTURE.md#facts-dimensions-and-relationships). Trace a new anchor through its specific formula inputs, normalized facts, applied decisions and filing contexts. Keep supporting checks distinguishable from calculation inputs.

### R8-06 Incremental refresh

Deliver one documented local command after setup. Demonstrate a real filing becoming newly available using time-ordered evidence, with the later scope absent at the start. Do not hand-edit a new cutoff or accession into any company file. Reuse applicable rules and surface only decisions needing attention. Separately test an amendment, an unchanged rerun, a price-only change, permission loss and recovery, and one issuer failure. Check affected dependencies, unchanged peers, earlier vintage replay and safe interruption. Distinguish online acquisition, offline staged progression and cache hits. Never claim live retrieval from a staged test.

### R8-07 Watchlist results

Rerun the same 20 slots. Compare with R7 per cutoff (10 reconciled, 9 parent balances, 2 indicative anchors, 1 matched quote and 1 implied growth result). Aim to retain 10/10 reconciled companies and reach at least 5/10 anchors and 5/10 priced comparisons at each date. Report actual counts per date and distinct issuer, changes since baseline, reasons for refusals, processing errors and the next action on each gap. Targets guide prioritization. A missed target requires an explanation and must never weaken evidence standards.

Measure first-time setup separately from routine refresh. Record analyst actions and active minutes where measured, proposed and accepted rules, automatic reuse on another issuer, overrides, conflicts and new filings processed without assistance. Include denominators. Distinguish replay from new work and unknown time from zero. Verify installed HTML and JSON parity, mobile and desktop use, drill-down, attribution and reproducible commands. Report which R8 tasks remain blocked. Do not claim full R8 completion until every row has proof. Stop before R9.

## R9 Usable valuations and refresh

Use the [R9 roadmap](ROADMAP.md#r9-usable-valuations-and-refresh) and [backlog](BACKLOG.md). Reproduce the [R8 baseline](docs/REFRESH.md#measured-coverage) at [57e8c59](https://github.com/prashsub/AccountingForValuation/commit/57e8c596d160d3a9f606ce2204fb041c5dabc73c) before changes. Preserve the fixed ten and both historical cutoffs. Keep rolling trials separate. Report the strongest supported result for each company and date. Count a verified refusal as a refusal. Missing evidence for a required demonstration leaves the task blocked. Record the reason, evidence needed and resume command, then continue independent work.

**Scope and data.** Carry forward the [R8 evidence and verification safeguards](#r8-coverage-and-refresh). Reuse permitted local evidence first. Allow bounded, zero-cost, on-demand imports only within existing authorization and terms. Document source rights, limits, provenance and offline replay. No new provider agreement, contact reuse beyond authorization, spending, polling, scheduling, deployment, publication of private evidence or change of financial defaults. Keep #3 and #5 open. Preserve the original panel, sealed PG, M13 freeze, M16 pause, M11-08 and independent decision rights.

**Assisted onboarding.** Expect manual review for roughly the first 100 companies. Apply the [existing learning process](ARCHITECTURE.md#learning-from-assisted-onboarding) to these ten. Save the observed exception, source facts, reason, parameters, applicability, exclusions, effect, reviewer status, effective period, invalidation and reversal in versioned company configuration or linked records. Distinguish local judgments from reusable rules. Count a pattern only after automatic application or corroboration on a different real issuer, a rejected near miss and reversible replay. Record false matches. Keep reported facts, normalized measures, assumptions, market observations and decisions distinct. Preserve [dimension keys and lineage](ARCHITECTURE.md#facts-dimensions-and-relationships) through every result. No ticker branches, pasted answers, new forecasting engine or ontology platform.

**Financial checks for R9-02 through R9-05.** Implement and test the applicable accounting treatment against real filings at each cutoff. Reconcile book, common earnings, shares, distributions and direct equity changes on one claim basis. Show any remaining difference and its consequence. Route eligible cases through the same R6 calculation, R9 price checks and investor report. Preserve original versions. Make new judgments opt-in pending independent review. A gap list alone cannot demonstrate a working treatment.

### R9-01 Historical prices

Extend the existing market interface with a documented bulk import for permitted historical data independent of the SEC text parser. Keep that parser and existing independent corroboration requirements. Exercise a real permitted import and attempt all 20 slots. Record source identity, underlying origin, receipt, permission, security and class, currency, exchange, session, raw close, split basis and distribution rights. Two copies of the same source cannot corroborate each other. Reject stale, adjusted, conflicting, ambiguous or unauthorized evidence. Demonstrate withdrawal, revocation and restoration without changing any frozen accounting result. Reproduce MSFT as a positive control. Report actual coverage separately from adapter support.

### R9-02 Costco and Union Pacific

Independently rebuild both R8 anchors for each issuer. For COST reconcile the special dividend once and preserve the original reference. Distinguish the disclosed remaining-year interest change from a permanent change to normalized earnings. Test the later lower-interest endpoints. For UNP verify treasury quantities and credits, standalone exclusions and the detached dividend exactly once in valuation and inversion. Explain how transaction expectations could affect the price gap.

Attempt both dates for each company with real permitted closes. Keep quote validity, claim eligibility and assumption uncertainty separate. Only allow conditional comparisons for bounded, reviewed alternatives on a compatible claim. Label each scenario, show its gap and supported growth or precise refusal. Withhold comparison for unresolved entitlement, missing corroboration or incompatible security. Demonstrate at least one new real matched or conditional comparison beyond MSFT and a rejection. A permitted quote without an eligible valuation does not qualify. Never treat conditional-only output as a full match.

### R9-03 Participating securities

For TXN reconcile the common numerator against filed participation allocations. Independently establish book rights from the instrument terms. Tie treasury purchases, gross awards, cash flows and the common equity roll. Test missing terms and an inapplicable class. Never infer book allocation from rounded EPS or an income share. Preserve evidence for any withheld component.

### R9-04 Share movements

For CMG and WM bridge issued, treasury, retired and outstanding shares using disclosed precision and split history. Separate award settlements, compensation, purchases and cash distributions. Check CMG retirement and payout policy and WM outside income, capex and investments. Quantify replacement assumptions once. Test which components transfer to UNP and where the treasury proxy fails. Retain conflicting observations for review.

### R9-05 Operating and financing activities

Check CVX outside claims, tax contexts, distributions and equity-method income, CAT treasury conflicts and finance operations, JNJ parent versus consolidated income and comprehensive income, and DHI financial services, minority interests and direct changes. Support a latest annual period when appropriate. Reconcile totals and signs before classifying. Show effects on recurring earnings and the anchor. Demonstrate reuse and rejection across distinct presentations. Do not infer a classification from a balanced total.

### R9-06 Watchlist refresh

Run one installed local command against all ten together. In a separate chronological trial introduce real later filings for at least two issuers at different times, including the staged TXN progression where available. Process them without editing dates, accessions or company mappings between runs. Record any manual acquisition, staging or review separately. Preserve the historical pair. New information for one issuer must not silently advance peers or overwrite their snapshots.

Track period end, filing availability, acquisition timestamp, decision date and market session separately. Test after-close, weekend and holiday availability. A comparison requires a verified session by the decision cutoff whose close could reflect the evidence used. Never attach a later filing to an earlier close or borrow a future price. Show pending status until eligible. Preserve as-of history under corrections and amendments.

Exercise quote-only changes and revocation, unchanged replay, an ambiguous or withdrawn filing, one failed issuer, interruption and recovery. Demonstrate targeted invalidation, stable unaffected rows and atomic publication. Verify byte-identical offline replay of unchanged HTML and JSON. Report new filings processed, manual steps, failures, decisions reopened, snapshots reused and timings separately. A cache hit cannot prove ingestion.

### R9-07 Investor review

Show the no-growth anchor, matched price, signed gap and fraction, implied residual earnings growth, hurdle sensitivity, funding, duration and historical evidence for and against sustainability wherever supported. Attribute changes and label uncertainty. Explain missing evidence at the affected measure. Follow a real correction through a versioned input, rerun, trace to source and reversal. Verify mobile and desktop interaction, HTML/JSON parity, drill-down and offline reproduction.

Compare all 20 slots with R8. Per date retain 10 reconciliations and aim for 5 each of anchors, matched valuations and valid growth results (stretch 7 each). Aim for 3 validated patterns overall including the R8 rule (stretch 5). Count an issuer once per measure per date. Break out raw quotes, conditional-only results, refusals, errors, manual effort and automatic reuse separately. Report unknown effort as unknown. Record each shortfall and the next action. Rerun this comparison after repairs.

Independently recalculate new anchors and scenario endpoints from source facts and reprice every supported inverse within one cent. Run [public commands](#public-commands), focused tests, [isolated wheel and controls](#installed-wheel-and-financial-controls), planner, boundaries and immutable independent archives. Preserve R2 through R8 controls and the 108 R2 sensitivities. Report the [three inherited failures](docs/reviews/a3d1fcf/README.md) separately, withhold affected results and investigate any new regression. Provide safe commands, results and reviewer handoff in [progress](docs/PROGRESS.md). The report may document a shortfall. Only close R9 when all seven rows have their own evidence. Stop before R10.

## M0 · Baseline and repair gate

At e38018f the 96 application tests passed. Four additional regressions failed and a 1,000-case Decimal control passed. The [repair checkpoint](docs/PROGRESS.md#m0-repair-review) at 74e7324 has 112 passing tests, including all five independent cases and eleven boundary cases. Record results on the actual checkout. Count each behavior once.

| Task | Maintained check | Evidence to close |
|---|---|---|
| M0-01 | `test_metadata_reversion_survives_reopen` | Reopening returns 3000 after 3000 → 6000 → 3000. Retain conflict quarantine and distinguish reversion from duplicate fetch. |
| M0-02 | `test_earlier_config_cutoff_preserves_latest` | Earlier ordinary config cannot replace the later assessment. No partial publication or stale alias. Explicit historical reports stay separate. |
| M0-03 | `test_reject_source_id_reuse_with_changed_share_basis` | Reusing S2 for altered economic evidence fails before D1 can apply or a pointer moves. A changed price alone remains valid. |
| M0-04 | `test_late_amended_facts_recovered_on_next_refresh` | The next ordinary refresh obtains the same five facts as a forced refresh. Earlier eligibility remains unchanged. |
| M0-05 | `test_two_year_flat_residual_closed_form` and all four repairs | All five archived cases and the full maintained suite pass. Each behavior has durable coverage under default test discovery. |

No M0 failures may reappear after closure. Keep the archive intact and the executable checks in one location. If a later approved refactor retires an internal API, document test equivalence and preserve the original baseline in Git.

### R9-08 Pricing policy

Keep the legacy two-origin reader and replay unchanged. Opt in to A for independent corroboration, B for one reviewed reputable source, C for a sourced manual scenario only and D for missing, conflicting, unauthorized or incompatible data. Only A and B support indicative market comparisons. Require compatible claim, session and entitlement. Never promote a scenario to a market result.

### R9-09 Permitted raw prices

Import private CSV and JSON with provenance, raw currency, instrument, split, dividend timing, storage, derived use and acquisition rights. Test revocation, restoration and refusal. Investigate SEC fails-to-deliver timing and provenance. Verify real evidence without assuming grants or scheduling collection.

### R9-10 Rolling sessions

On the same settings, a Saturday release must be able to advance to a verified Monday close independently of new filings. Separate observation, availability, session and decision. Test holidays, after-close, amendments, peer isolation, quote-only revisions, withdrawal, recovery and deterministic replay. Keep earlier decisions immutable.

### R9-11 Comparison retry

Retry R9-02 on both dates with the new policy. Also check CMG and preserve both MSFT controls. Keep interest bounds, standalone limits, ex rights, detached distributions and retirement treatment. Reprice each inverse independently within one cent. R9-02 still requires a new real matched or conditional comparison and a rejection. An eligible A or B receipt may support that comparison under the new policy. Record any missing evidence.

### R9-12 Additional anchors

Seek two additional anchors starting with TXN and WM. Require sourced, dated and reversible assisted interventions, cross-company tests and near misses. Reconcile equity, rights, compensation, distributions and timing before valuation. Preserve dimensional lineage and retain unsupported cases with reasons.

### R9-13 Review and readiness

Run the installed one-command watchlist and verify mobile, desktop, JSON, correction, reversal, attribution, gaps, growth, investment, duration and contrary evidence. Repeat R9-07 gates against b6edc47. Aim for five anchors, five usable comparisons and five valid growth results per cutoff. Separate tiers, conditional-only cases, refusals and errors. Prepare a configurable private priority list outside Git ahead of broader onboarding. Verify identities, instrument terms and blockers separately from coverage. No onboarding execution or expansion in this phase.

## R10 Private watchlists

Follow the [roadmap](ROADMAP.md#r10-private-watchlists) and [queue](BACKLOG.md). Baseline [2566892](https://github.com/prashsub/AccountingForValuation/commit/2566892a8091c2e90bf7efd80f69fb96c029f22f) has 478 application tests, 25 planner checks and the [final R9 results](docs/INVESTOR-REVIEW.md#settlement-comparison). Preserve the fixed R9 study, its original grants and its 20 historical snapshots separately. Never pool its counts with the new study. Preserve the existing benchmark, sealed PG, M13 freeze, M16 pause, M11-08, issues #3 and #5 and all decision rights. No expansion beyond the configured priority queue, new forecasting engine, purchase verdict, spending, scheduling, deployment or licensing change.

**Privacy and portability.** Accept ticker symbols alone. No brokerage connections, exports, account access, trading records, position sizes or cost basis. Require no login, API key, subscription or cloud service for the public workflow. Use permitted local evidence first. Keep the selection, membership, order, queue size, private profiles, identifiers, reports, source receipts and logs outside Git and build inputs. Do not reveal them through examples, tests, path names, commit messages, issues, telemetry or external assets. Verify a network-disabled run. Never transmit the list to providers. Prefer shared public datasets filtered locally. Document any authorized online request, what it exposes and how to stay offline. Keep remote access opt-in and within current permissions and terms. No implicit reuse of a prior contact or data grant.

**Evidence standard.** Use the existing Penman calculation, [company knowledge](ARCHITECTURE.md#learning-from-assisted-onboarding) and [dimensional lineage](ARCHITECTURE.md#facts-dimensions-and-relationships). Freeze the accounting estimate before reading a quote. Distinguish reported facts, normalization, assumptions, market evidence and derived results. Keep contrary evidence and explicit refusals. Record each security once per date and each issuer separately. Keep unresolved inputs in the denominator. A coverage target never authorizes weaker financial tests. Each task needs working behavior and evidence. Where an input prevents a required demonstration, record a block and resume instructions, then continue independent work.

### R10-01 Local watchlist

Support a simple local ticker file and the existing external priority queue through the same workflow. Validate empty, duplicate, malformed and ambiguous entries. Preserve spelling and batch order privately. Bind aliases to dated issuer, class, instrument and venue. Never collapse distinct classes or guess a symbol. Reuse an existing reviewed profile only if compatible. Provide an offline quick start from a clean installed wheel using existing public examples. Demonstrate an unrelated local list without code changes, with actionable guidance when evidence is missing. Keep private queue validation separate from the public example.

### R10-02 Market evidence

Demonstrate an accessible, zero-cost path to historical and ongoing raw closes using permitted public sources or local non-broker CSV/JSON. Document how a fresh user obtains, validates, imports and revokes an eligible observation, along with coverage limitations. Avoid a dependency on any single vendor. Test a real permitted record and an unsupported case. Keep [ADR 012](docs/ADR-012.md), strict replay, origin-specific grants, attribution, session, currency, split and entitlement checks. No blanket approval from a prior case. A/B can qualify, C is a separate manual scenario and D withholds. Missing or revoked prices must preserve accounting and remove dependent output. Never count adjusted quotes, demos or manual scenarios as market matches.

### R10-03 Pilot assessments

Attempt all ten pilot securities in configured order. Measure against 2026-12-18, with 2025-12-19 comparison where evidence permits. Preserve both historical cutoffs and report later refresh events separately. Reuse the existing control and count it once. Tie common claims, trailing earnings, direct equity movements, distributions and share counts. Review reinvestment, intangible spending, compensation, repurchases, acquisitions and cycles where material. Trace each estimate to the filing available at the cutoff. Report progress toward ten reconciliations, eight anchors, seven full A/B matches and seven valid growth results. Count conditional-only comparisons separately. Investigate every miss.

### R10-04 Operating companies

Attempt the remaining operating businesses in the private order. Reconcile differences in fiscal periods, losses, restructuring, unusual taxes, financing, dilution and changing capital intensity. Demonstrate supported treatments on real filings and distinguish temporary adjustments from unsupported normalization. Retain the evidence, risk, affected calculation and next correction for every withheld result. Do not extrapolate nonpositive residual earnings into unsupported growth.

### R10-05 Reusable judgments

Assisted onboarding remains expected during the first roughly hundred companies. Version each exception, evidence, rationale, scope, exclusions, reviewer status, effect, expiry and rollback in private profiles. Promote only after a real cross-issuer application or corroboration, rejection of a near miss and reversible replay. Aim for five validated patterns in total including prior verified patterns. Separate manual setup time, new decisions, automatic transfer, repeated data entry and cache reuse. Use unknown for unmeasured effort. No ticker-specific calculation branches.

### R10-06 Specialized businesses

Review banks, diversified groups and holding structures using relevant claim and capital evidence. Check regulatory capital, financing as an operating input, noncontrolling interests and cross-holdings where applicable. Identify overlap without adding parent and subsidiary exposures twice. Show the boundary of the existing method. Keep new judgments reversible and conditional pending independent review. Provide a sourced partial assessment where the method is unsuitable.

### R10-07 International securities

Resolve foreign listings, depositary receipts and multiple classes to the actual claim. Verify dated conversion ratios, underlying shares, reporting standard, reporting and trading currencies, exchange rates, units, corporate actions and calendars. Test an incompatible claim or ratio and a currency mismatch. Do not substitute another listing or assume parity. Trace differences or withhold the affected output. Reconcile the full priority queue across the three onboarding stages without duplication.

### R10-08 Incremental refresh

After setup, run one installed local command across the queue. Process real permitted filing and price events independently. Distinguish period end, filing availability, capture, decision and session. Test a weekend becoming eligible, an amendment, a quote-only change, stale or revoked evidence, an isolated failure, interruption and recovery. Preserve earlier vintages. Prove stable unaffected rows, byte-identical unchanged offline replay and zero repeat data entry for unchanged mappings. Report separately which inputs required manual staging. Do not represent replay as acquisition.

### R10-09 Investor dashboard

Generate private offline HTML and equivalent JSON. Support sorting, filtering, status drill-down and dated comparison. Show anchor, eligible price, signed premium and share of price, implied residual growth, hurdle sensitivity, incremental returns, funding, duration and historical counterevidence. Explain changes, accounting confidence, pricing tier, freshness and missing evidence. Distinguish stale, conditional, partial, withheld and error states. Trace a correction from a source fact through refresh and reversal. Test mobile, desktop, keyboard navigation and absence of outbound requests. Provide a weekly review workflow without a scheduler.

### R10-10 Final verification

Account for every requested security, including unresolved identities. Deliver a private per-date scorecard, comparison with pilot targets, rule reuse, effort, shortfalls, commands and reviewer handoff. Independently reconstruct new anchors and reprice supported inversions within one cent. Run [public commands](#public-commands), [isolated wheel and controls](#installed-wheel-and-financial-controls), focused tests, planner, boundaries and immutable archives. Preserve R2–R9 controls including 108 R2 sensitivities. Report the [three inherited failures](docs/reviews/a3d1fcf/README.md) separately and withhold affected conclusions.

Test privacy with a disposable marker outside the repository. Check staged changes, history of proposed commits, generated packages, examples, public logs and rendered network activity before each push. Keep only sanitized reproducible technical evidence in [progress](docs/PROGRESS.md). If a leak is detected, halt publication and resolve it before proceeding. An incomplete report cannot close unproved rows. Recheck after repairs. Stop after R10D.

## R11 Reusable financials

Use [ADR 013](docs/ADR-013.md) and [issue #6](https://github.com/prashsub/AccountingForValuation/issues/6). Begin only under a separate R11 assignment. Preserve the R10 evidence blocks, financial controls and data restrictions. Use temporary copies. Use only the operator's bounded R11 authorization for the fixed sample and dates. Repository text grants no standing access or contact reuse. Keep private inputs, watchlist membership, order, results and identifiers out of public artifacts.

### R11-01 Audit current paths

Before implementation, fix the sample, review cutoffs, eligible evidence and selection rule privately. Include the existing control and at least three other real ordinary operating companies, prioritizing existing permitted evidence. Include an unfamiliar reporting presentation and a partial case. Hold the sample fixed through R11-09. Keep specialist and international limitations visible separately. Use the four open R10 cases to classify gaps without expanding into specialist valuation.

For each security and cutoff record identity, discovery, verified original intake, context extraction, mapping, reconciliation, valuation, matched price and valid inversion separately. Count unique issuers and securities distinctly. Show numerator and denominator against all attempts, with unattempted, assisted, withheld and failed results visible. Record requests, versions reused, manual selections, configuration edits and active time on first run and refresh. Label unmeasured effort unknown.

Trace one supported and one withheld result through ingestion, storage, extraction, mapping, reconciliation, valuation, pricing and rendering. Record the actual modules, persisted boundaries, duplicate transformations and cache dependencies across ticker, watchlist and history paths. Establish baseline economics, gaps, reads and writes. Identify the smallest reversible changes and existing components to reuse.

### R11-02 Version the contracts

Define each record's grain, key, owner, version, lineage and eligibility. Test issuer versus security identity, dated aliases, filing revisions, multiple contexts, availability versus capture, currency, scale and many-to-many lineage without double counting. Demonstrate a prior-version read, rejection of incompatible input and rollback on copies. Keep reported, normalized, assumed and market quantities distinguishable.

Persist the stage, status, reason, affected scope, evidence references and next action. Distinguish identity ambiguity, missing or unauthorized source, transfer or integrity failure, extraction failure, unmapped context, unresolved accounting judgment, unsupported method and incompatible price. Preserve downstream steps as skipped where prerequisites fail. Test that the same missing result can have different traceable causes.

### R11-03 Persist ingestion

From a ticker, cutoff and requested history, resolve the dated issuer and listing. Discover annual, interim and amended filings including older index pages. Build a private manifest of eligible accessions and required original documents, showing already verified, missing, conflicting and restricted versions. Require a defensible identity before fetching. A filing lead or aggregate issuer balance alone cannot establish original statement coverage.

Implement a bounded, explicit acquisition step for permitted gaps with receipts, digests, deduplication, request limits, backoff and denial stops. Respect [source controls](docs/FILINGS.md) and current authorization. Validate document identity and completeness before publishing it for extraction. Persist authorized originals before parsing, including when extraction or valuation fails. Keep offline import and replay usable without credentials. Exercise the same intake path using permitted real responses and a recording transport offline. Distinguish replay from actual online retrieval. If live access is unavailable, continue permitted offline work and record the gap. [R11-08](#r11-08-demonstrate-the-investor-review) still requires live proof.

Stage a permitted annual filing, interim filing and correction. Verify identical retries, conflicting identities, partial-write recovery, integrity checks, amendment links and as-of replay without look-ahead. Prove a revoked grant cannot leak through a cache or derived output. Preserve the last valid authorized version after a failed write. No polling or implicit downloads.

### R11-04 Separate transformations

Re-extract from retained evidence offline. Trace one value through source context, standardized concept, reconciliation, claim allocation and a reversible adjustment. Distinguish unavailable amounts from zero. Test a profile exception, a rejected near miss and reversal. Retain the original observation and explain every difference. A missing claim withholds only dependent measures.

Reproduce an unavailable document, an extraction failure and a reconciliation exception with distinct remedies. Store the reason, evidence, scope, effective dates and invalidation conditions for assisted mappings or treatments. Reuse valid decisions across filings. Reopen changed contexts for review. Avoid issuer-specific code branches.

### R11-05 Financial repository

With the network and valuation modules disabled, persist and reopen a supported and a partial financial snapshot in a fresh process. An independent, non-valuing reader must recover reported and normalized values, eligibility, gaps and lineage without reading a valuation artifact. Verify as-of selection, permission enforcement and deterministic identities. No second valuation model is required.

### R11-06 Isolate Penman

Reconnect Penman through the versioned financial contract. Deny access to providers, parsers, market inputs and file storage inside the forward calculation. Reproduce prior estimates and refusals with explicit assumptions. Independently reconstruct book value, capital charge, residual earnings and the level residual earnings anchor. Remove or vary the close and verify identical forward values. Withhold any unreviewed economic change.

### R11-07 Prove incremental refresh

Exercise every row of the [refresh matrix](docs/ADR-013.md#what-changes-on-refresh). Record stage executions, reads and reused identities. Verify unrelated issuers and earlier cutoffs, safe restart, restoration after reversal and clean-run equivalence. A quote-only refresh must leave financials and the forward estimate unchanged. A later filing must avoid reacquiring unchanged inputs.

On a temporary copy with a missing historical period, capture the request manifest, restore only the missing evidence, apply a later filing and repeat unchanged. Verify the exact requests and writes. Require no repeat entry of still-valid profile decisions and no duplicate document retrieval. Change applicability and verify that only affected judgments return for review. Replay the original cutoff unchanged.

### R11-08 Demonstrate the investor review

**Mandatory live run.** Use the installed CLI, a fresh empty temporary evidence store and one ordinary issuer beyond the control from the frozen sample. Start with a ticker and historical cutoff. Keep the issuer, security, class and review cutoff consistent throughout. Record profile assistance. Disable fallback to other stores. Both downloads must supply the inputs actually used in this assessment.

1. **Acquire the filings.** Resolve the dated listing. Download original SEC EDGAR filings and required components over HTTPS, including applicable amendments available by the cutoff. Verify identity and timing. Persist the originals before parsing. Trace contexts, transformations and judgments through reconciled common equity, earnings and shares to a frozen price-independent Penman estimate.
2. **Acquire the price separately.** Download the compatible historical raw close directly from a permitted origin through the acquisition workflow. Check each origin's automation, private retention and derived-use rights before retrieval. Apply [ADR 012](docs/ADR-012.md) with private `tiers-1` opt-in. Prefer Tier A. Label Tier B indicative and disclose single-source reliance. Check actual session, class, currency, split basis and distribution rights. For settlement data independently establish the referenced prior session and raw basis. Reject stale, adjusted, conflicting or incompatible quotes.
3. **Connect the evidence.** Retain private proof of the empty start, installed revision, commands, timestamps, request outcomes, source identities, grants, receipts, digests and input-to-result links. Distinguish retrieval time from historical availability. Verify that both new captures feed the same comparison. Produce the valuation and valid inverse below, including independent cent-level repricing. An unavailable inverse fails this demonstration.
4. **Replay and revoke.** Deny network access and reproduce the financials, valuation, matched close and implied growth from the new captures. Revoke the price grant on a copy and verify that the comparison and inverse disappear while the accounts and forward estimate remain identical. Restore valid authorization and reproduce the original comparison.

Use bounded, zero-cost requests with caching, backoff and denial stops. Keep the declared SEC contact process-only and confined to authorized SEC hosts. No credentials, subscriptions, brokerage access or polling. Keep public tests offline and publish only sanitized verification evidence.

**Failure rule.** Mocks, staged or cached inputs alone, index hits, manual prices, Tier C/D, control-only results and separate successes on different cases cannot pass. Try eligible alternatives within scope. If the live demonstration remains incomplete, mark R11-08 blocked with the missing evidence and resumption condition. Keep R11-09 pending and issue #6 open.

Repeat in a batch. Record first-time assistance separately from refresh. Replay the first review offline after a later filing. Explain what the business delivered, what the earlier price required and which assumptions changed.

Repeat the R11-01 measurements across the fixed sample from the same installed entry point. Show first-pass, assisted and subsequent results. Demonstrate original-to-reconciled financials on at least one additional ordinary issuer and trace one real gap through resolution. Separate gains from additional evidence, improved processing and analyst intervention using a matched-input rerun. Show all remaining gaps, including unchanged valuation coverage if applicable. A green regression suite or a control-only replay cannot substitute for transfer evidence.

Show sustainable earnings, a conditional Penman value or range under explicit assumptions and a separately identified no-growth benchmark. Use the latest eligible raw close by the review cutoff under the [quote policy](docs/ADR-012.md). Show session, freshness, basis, tier, signed gap, share of price and implied residual earnings growth. Reprice valid inversions independently within one cent. Test reinvestment, incremental returns and duration against comparable history, including contrary evidence and gaps. Explain alternative assumptions and transaction effects. Never treat the implied rate as a unique forecast or issue a purchase verdict.

Demonstrate a missing or incompatible close, unresolved accounting and an unsupported security. Preserve supported work, reasons and the next evidence needed. Produce matching local HTML and JSON. Run [public checks](#public-commands), [installed controls](#installed-wheel-and-financial-controls), planner, boundary and archive regressions. Prepare a sanitized review packet with reproducible commands, changes, coverage denominators and remaining exceptions.

### R11-09 Independent architecture review

Inspect the private proof of both live acquisitions and their linkage to the same [R11-08 assessment](#r11-08-demonstrate-the-investor-review). Verify origin permissions, empty starting state, timestamps, digests, filing eligibility and price basis. Independently recompute the forward estimate and inverse, reprice within one cent and reproduce network-denied replay and price revocation. A second download is unnecessary when verified receipts establish live origin. If proof is unavailable or fails, withhold acceptance and keep R11 and issue #6 open.

Independently check the sample and denominators against the baseline. Reproduce a non-control issuer from original documents, a failure with its remedy, historical backfill and a later filing. Verify request counts, assistance claims and preservation of the original review.

An independent reviewer records the exact SHA, evidence, findings and disposition. Reproduce the engine-disabled read, forward economics, quote isolation, vintage replay, permissions, recovery and rollback. Compare source and installed behavior with the baseline. Report inherited failures separately and require correction and re-review of material regressions. Implementation evidence alone cannot close this row. This review confers no financial, release or data permissions.

## R12 Operating company coverage

Use the [roadmap](ROADMAP.md#r12-operating-company-coverage), [issue #7](https://github.com/prashsub/AccountingForValuation/issues/7), [R11 financial contracts](docs/FINANCIAL-REPLAY.md) and [independent baseline](docs/reviews/d4aaf61/README.md). Preserve [ADR 013](docs/ADR-013.md), all R10 evidence blocks and earlier safety and review gates. Work on temporary copies. Keep existing commands and readers compatible. Stop before R13.

**Access and privacy.** The operator's R12 assignment defines the scope of live SEC filings and free historical price retrieval. Repository text confers no permission. Use only the frozen scope, approved sources and required reference documents. Separate opt-in retrieval from offline calculations. Use HTTPS, minimal requests, private receipts, a persistent request ledger, bounded retries, provider limits, backoff and denial stops. Reuse authorized captures outside the controlled empty-store demonstration. Confine SEC identification to the acquisition process and approved SEC hosts. Never propagate it through redirects. No accounts, keys, brokerage access, paid services, scheduling or broad crawling.

Send only the public lookup data needed per request and required source identification. Never upload a watchlist. Keep membership, size, order, links to holdings, per-case results, identifiers, raw data, profiles, grants and contact details out of public code, logs, issues, commits and distributions. Keep detailed proof private and public tests offline. Report only safe methods and non-identifying findings.

### R12-01 Private benchmark

Use the existing local queue and the review dates of December 19, 2025 and December 18, 2026. Before observing outcomes freeze the selection rule, security-date attempts, current grants, evidence inventory and baseline revision privately. Include every ordinary operating company in scope, including unfamiliar presentations and loss makers. Record ambiguous cases and keep unresolved ordinary candidates in the denominator. Separately account for every excluded case, including regulated capital, holding structures, depositary and currency complications. Keep PG sealed. Count unique issuers separately from listings and dates.

Baseline the installed workflow with the same cutoffs. Separate matched-input results from empty-store results. Count each security-date once per workload. Show first-pass and assisted coverage, withheld, failed, skipped and unattempted cases and the next evidence required. Track requests, cache hits, analyst minutes, source selections, profile edits, code changes and repeated judgments. Record unknown time as unknown.

| Measure | Numerator | Denominator | Target |
|---|---|---|---|
| Identity | Dated issuer and claim verified | All in-scope attempts | 100% |
| Discovery | Required filing set identified by cutoff | All in-scope attempts | ≥95% |
| Reconciliation | Common earnings, equity and shares reconciled | All in-scope attempts | ≥90% |
| Valuation | Supported conditional Penman estimates with evidence | All in-scope attempts | ≥80% |
| Historical close | Compatible Tier A or B matches | Valuations above | ≥95% |
| Implied growth | Valid independently repriced inversions | Report against both matched closes and all attempts | Report actual |

Show counts alongside rates. An empty denominator is unavailable. Separate indicative estimates and price tiers. Distinguish original filings from aggregate-only screens. Exclude unsupported sensitivity cases from defensible valuations. Coverage targets guide engineering and require a shortfall analysis. The live demonstration, traceability and review requirements remain mandatory.

### R12-02 Ticker and filing discovery

From a ticker and cutoff, resolve the issuer, listing, class and effective alias without a hand-entered accession list. Use dated submissions, older indexes, fiscal calendar and statement needs to select originals, relevant events, amendments and supporting components. Explain inclusion, rejection and ambiguity. A filing lead cannot count as a verified original.

Retrieve permitted missing items on demand, validate accession, index membership, identity, form, role, period, integrity and availability, and persist before parsing. Test prior cutoffs, revised filings, missing pages, a wrong issuer, substituted components, interruption, retry, deduplication and unchanged refresh. Retain R11 admission protections and existing archive restrictions.

### R12-03 Standardized statements

Derive balance sheet, earnings, cash flow and equity movements from original contexts. Keep reported facts separate from mappings and adjustments. Preserve sign, precision, scale, units, dimensions, dates, ownership, fiscal periods and lineage. Resolve annual, interim and year-to-date comparatives without double counting. Exercise different real presentations, extensions, contradictory contexts, explicit zero and missing values. Persist partial records with precise reasons. Rebuild from receipts offline with Penman disabled.

### R12-04 Common shareholder reconciliation

Trace parent and common claims, minority and preferred interests, comprehensive income, retained earnings, distributions, repurchases, issuances, awards and share changes where relevant. Reconcile opening to closing equity and distinguish point-in-time from weighted shares. Test an ordinary claim and a contrasting presentation. Show residuals and evidence-based tolerances. For each adjustment record before and after values, linked effects, rationale, validity and reversal. Unresolved material differences must withhold dependent outputs. No balancing plugs.

### R12-05 Penman inputs

Feed versioned financials and explicit assumptions into the same quote-independent Penman path. Demonstrate an ordinary company without requiring a treasury-share intervention. Select special treatment by evidenced economics. Preserve the existing standalone control and refused cases. Independently rebuild owner earnings, book charge, residual earnings, benchmark and per-share basis. Keep forward estimates distinct from a level residual earnings anchor and purchase decisions. Vary hurdles and remove quotes without altering the accounts. Keep changes to financial defaults behind independent review.

### R12-06 Historical close providers

Provide an interchangeable interface for historical observations. Exercise two input paths, including the existing settlement route and a distinct source or permitted import. Test source switching, shared upstream origins, conflicts, staleness, withdrawal and restoration. Seek a second free automated origin when permitted. Document unavailable rights or coverage. A local import can test compatibility but cannot satisfy live proof.

Before retrieving prices, verify and privately record each origin's terms, automation, retention and derived-use rights. Recheck on reuse. Follow [ADR 012](docs/ADR-012.md) with private tiers-1 opt-in and unchanged strict defaults. Prefer matching independent Tier A origins. Disclose single-source Tier B as indicative. Reject adjusted, ambiguous or contradictory data. Verify historical class, exchange session, currency, split and dividend basis. Establish the prior trading session and raw basis independently for settlement archives. Preserve scenarios separately. Never count Tier C or D as a match.

### R12-07 Reusable onboarding

Provide a documented local entry point for one ticker or a private list. Automate routine selection and prompt only for unresolved judgments. Count all first-run assistance. Keep scoped, versioned, reversible decisions in private profiles with evidence, applicability, expiry, exclusions and reason for review. Test a shared pattern on another real issuer, reject a near miss, roll back and reopen changed contexts. No issuer branches or silent overrides. On a subsequent filing require zero repeat entry of valid unchanged judgments. Trace every financial result to its contributing facts, decisions and assumptions.

### R12-08 Live coverage demonstration

Run the installed application from an empty private evidence store across the frozen sample. Use one bounded acquisition pass. Live captures from earlier R12 steps can count if they started in that empty store and the reviewed application can reproduce the complete chain. Retain proof of the starting state. Share verified originals across dates and listings. Disable fallback to older stores. Compare first-pass, assisted and refreshed outcomes with the baseline. Repeat with matched inputs to separate software gains from new evidence and analyst work. State every missed target and explain the earliest limiting stage.

**Required transfer.** Complete the [R11 live proof](#r11-08-demonstrate-the-investor-review) for an ordinary issuer beyond the prior live demonstration. From ticker and cutoff, download actual SEC originals and separately acquire a permitted Tier A or B historical raw close for that same security and cutoff. Prove both receipts feed the same result. Reconcile another distinct ordinary issuer from originals. Demonstrate the ordinary valuation path, one resolved real gap, a justified refusal, a later filing and unchanged prior review. Mocks, old exports, different cases for each download or the prior control alone cannot pass.

Show the conditional estimate, level residual earnings anchor, dated price, signed premium and percentage, implied residual earnings growth, funding, returns, duration, sensitivity and contrary evidence. Reprice every valid inverse independently within one cent. Replay with networking denied. Withdraw and restore the price grant while preserving accounts and the forward estimate. Compare single and batch results, HTML and JSON. Keep an audit trail of sources, digests, assistance and stage counts privately.

Run [public checks](#public-commands), [clean wheel and controls](#installed-wheel-and-financial-controls), planner, boundaries, historical sensitivities, prior economics and immutable archives. Verify privacy in proposed commits, logs, packages and reports. Report inherited failures separately. If live proof is missing, exhaust permitted alternatives, record the precise resumption condition and leave this row blocked and review pending.

### R12-09 Independent review

An independent reviewer follows the public instructions from a clean install and records the exact SHA, commands, findings and disposition. Verify scope and denominators against the frozen list privately, including all exclusions and assisted cases. Inspect both live receipt trails, rights, claims and amounts. Reproduce the new priced case, second reconciliation, refusal, profile transfer, repricing, offline replay, price withdrawal and rollback. Confirm unchanged historical controls and privacy. Valid receipts allow review without duplicate downloads. Resolve material findings and repeat affected gates on the repaired revision. Only independent acceptance closes this row. Verify the remote commit before closing the sprint issue. No release or further acquisition follows from review.

## V1 release evidence

Use the [charter](CHARTER.md), [milestones](ROADMAP.md#v1-shipping-plan) and [product issue #8](https://github.com/prashsub/AccountingForValuation/issues/8). R13–R14 preserve the historical local acceptance criteria. Dates on those tasks are historical. The December 26 plan moved the three unstarted release tasks to R24 with their original decision rights. The current R15 covers intake.

For R15–R24 record exact revisions, commands, versions, expected and observed results, failure recovery, rollback and unresolved limits. At module handoffs run the applicable [installed controls](#installed-wheel-and-financial-controls) and update the [scorecard](CHARTER.md#product-scorecard) or state why a measure was unaffected. Keep private evidence local unless specifically authorized for transfer. The personal priority cohort must remain outside Git and public issues. No grant follows from a task. Independent reviewers must verify affected repairs on the actual revision.

<a id="r13-01-private-beta"></a>

### R13-01 Module reliability

**January 22, 2027.** Use the [accepted R12 evidence](docs/reviews/27ba4c8/README.md) and permitted private copies. Exercise a clean installed build with networking denied and real retained evidence at both review cutoffs. Reuse existing tests. Add focused regression coverage for missing checks and repair reproducible defects. No owner walkthrough, additional download or live workspace is needed.

| Module | Minimum evidence for the handoff |
|---|---|
| Identity and intake | Resolve the dated security, verify original receipts and restore after interruption. Reject a mismatched filing or revoked source. |
| Extraction and standardization | Trace contexts, periods, units and mapping versions. Demonstrate that a parser or mapping change recomputes only affected records. |
| Accounting | Reconcile statements and common claims, reopen complete and partial snapshots with Penman disabled, then reverse a decision. Explain every withheld claim. |
| Penman and price comparison | Rebuild the estimate without a quote. Verify funding, duration and inverse repricing within one cent. Withdraw and restore the price while keeping financial and forward records unchanged. |
| Reporting and downstream reuse | Reconcile single and batch outputs, HTML and JSON. Verify keys, grain, metric definitions, valid aggregation, missing states and lineage against the [dimensional contracts](ARCHITECTURE.md#facts-dimensions-and-relationships). Test for double counting. |

**Integrated proof.** For each module record the reviewed revision, input and output versions, commands, expected and actual results, failure handling and rollback evidence. Run the connected pipeline on a priced case and an unsupported case. Rebuild from sources, repeat unchanged and introduce a later filing. Check for duplicate records, unnecessary work and repeated valid judgments. Preserve earlier results and reconcile coverage against the frozen R12 denominator. Explain unresolved gaps, effort and changes separately. Run the [installed controls](#installed-wheel-and-financial-controls). Keep the full evidence private and record a sanitized handoff. A passing local run establishes local reliability only.

### R13-02 Supported security types

**February 5, 2027.** Publish a privacy-safe support table by business and security type. Exercise ordinary common shares, regulated capital, holding-company ownership, depositary or other share rights and currency differences. Address losses and multiple classes where relevant. For each category demonstrate a supported result, a documented assistance requirement or an actionable refusal. Never force the ordinary-company model onto an incompatible claim.

Limit specialist work to this window. Keep unsupported calculations withheld until independently substantiated. Record unresolved extensions for V1.x. Retain original denominators and R10 holds. A documented scope limit does not resolve a blocked accounting task.

### R14-01 Investment history

**February 19, 2027.** Reopen a real saved review with its original cutoff, source versions, profile, assumptions, price and implied requirement intact. Add a later eligible filing. Show realized changes in earnings, capital investment and returns where comparable. Label revised expectations separately. Explain changes in the estimate, share basis and price, and disclose any unexplained remainder. Never treat a forecast revision as realized performance. Test a missing later price, visible contrary evidence and network-denied replay of the original review.

### R14-02 Feature freeze

The [independent review](docs/reviews/890c1fb/README.md) accepted the assisted local scope and recorded exclusions. Preserve this baseline and its tested refusals. The later charter supersedes the calendar restriction and places the next product freeze at [R23-03](#r23-investor-application). Historical review evidence does not certify new capabilities.

### R15-01 Intake baseline

Freeze the private priority list, original R12 denominator and a separate, previously unseen sample before tuning. Use two review dates. Split unseen cases into a development set for R15 and a sealed evaluation set for R16. Run the latter only after rules are fixed. Record inclusion rules, first-seen status, immutable sample identifiers and known exclusions privately. Keep the sealed holdout untouched. Run the installed R14 baseline with authorized evidence on the priority and development cohorts. Log missing setup and halted cases as results. Capture commands, stage counts, elapsed time, assistance and [scorecard](CHARTER.md#product-scorecard) by cohort. Distinguish historical controls, new first attempts and cached refresh. If the baseline consumes a blind case for development, reserve a fresh blind sample before claiming generalization.

### R15-02 Dated discovery

From a ticker and cutoff after one-time provider setup, resolve issuer, dated alias, exact class and exchange. Verify the original cover and select eligible filing versions including relevant amendments, interim comparatives and events. Require no per-issuer directory, accession list or supplied financial IDs. Test rename, symbol reuse, ambiguous class, missing originals, later disclosures and interrupted retrieval. Persist a resumable request with the reason for each gap. Never bind an ambiguous claim or use a future filing.

### R15-03 Issuer profiles

On each verified issuer identity, atomically create or reuse one versioned private configuration even with zero exceptions, incomplete accounts or an unsupported claim. Include schema, dated aliases, securities, calendar where known, review state, rules and unresolved questions. An unknown issuer remains an unresolved request. Prove duplicate retries, two classes and renames cannot overwrite decisions or create duplicate issuer files. Migrate existing profiles on copies, show rollback and reject stale or conflicting rules. Test partial and successful runs, concurrent creation and a failed write. Audit all verified issuers against the profile store. Require 100% valid profile coverage. A blank rule list grants no approvals.

### R15-04 Integrated workflow

Connect single and batch requests to the same installed orchestration. Accept ticker and cutoff or a private list with dates. Reuse existing acquisition, financial, valuation and comparison modules. Allow offline replay and explicit opt-in acquisition within current grants. Retain supported work at each stop. Explain the next evidence or judgment needed. Resume an assisted case without editing source or hand-entering ledger IDs. Keep methods and prices out of company facts. Prove an unrelated issuer and a prior assessment remain unchanged after a correction.

### R15-05 Transfer and refresh

From an empty store, demonstrate a previously unseen eligible operating company through original filings, accounts, conditional Penman estimate, compatible dated raw close, implied growth, funding, duration and report. Use actual permitted inputs. Distinguish imported originals from fresh downloads and require a live filing and free price receipt for the same new case under separate authorization. Record assistance. Reprice within one cent at each valid hurdle. Show an unresolved case, assisted correction, later filing, quote withdrawal and restoration. Require offline agreement of single and batch results, unchanged valid judgments, zero needless retrievals and no duplicate facts on replay. Keep the application usable if a quote fails.

### R15-06 Intake review

Independently reproduce the exact installed revision and inspect private evidence for discovery, profile coverage, live receipts, price independence, refusal, recovery, refresh and scorecard denominators. Repair and recheck findings. Distinguish evidence of transfer from broad coverage. Close the intake issue only after acceptance and remote verification.

### R16 Accounting knowledge and coverage

Use the [R15 evidence](docs/reviews/876d54f/README.md), [installed workflow](docs/INTAKE.md#installed-workflow) and [scorecard](CHARTER.md#product-scorecard). The deliverable is a working investment review with measurable gains in coverage and reuse. Keep the evaluation sample sealed during development. Preserve the private list order and all prior holds.

**R16-01 · Locate and repair the first failure.** On the frozen priority and development inputs, follow each security date through identity, filing discovery, document admission, extraction, normalization, common-claim reconciliation, Penman eligibility, matched close and valid inversion. Separate HTTP success from valid original evidence. Preserve admission conflicts during offline replay. Count each first stop once and retain later diagnostics separately. Distinguish a blocked downstream step from a failed one.

Rank causes by affected dates and measured human effort. Start with the largest recoverable losses. Check periods, amendments, equity movements, financing, distributions and share counts against original disclosures. Preserve conflicting facts, partial financials, reversals and specialist refusals. For each fix reproduce an actual failure, test an incompatible case, rerun the affected installed path and count newly advanced dates, valuations and valid inversions separately. Report regressions, unchanged cases and remaining stops. Save verified improvements before expanding scope.

**R16-02 · Make decisions reusable.** Classify each intervention as a provider or parser repair, shared accounting rule, industry treatment, issuer exception or analyst judgment. Keep reusable logic out of ticker branches. Follow the [profile contract](ARCHITECTURE.md#company-profiles-and-refresh). Save source references, rationale, effective scope, exclusions, before and after effects, review state, invalidation and rollback. Keep accounting approvals separate from forecast assumptions. Require independent review before adopting financial policy changes.

Demonstrate a shared treatment on a distinct issuer and reject a similar incompatible case. Reverse and reinstate it, preserve earlier cutoffs and revalidate on a later filing. Measure human interventions and actual analyst minutes apart from runtime. Report unknown where unmeasured. Claim savings only on comparable work.

**R16-03 · Measure transfer.** Freeze the code, rule versions, assumptions policy, cohorts and exclusions before opening the reserved R16 evaluation sample. Preserve the original blind run. Use clean stores for first attempts with no hidden issuer approvals. Measure the unchanged priority benchmark and evaluation cohort separately, then run assisted and refreshed passes. Keep development results separate. If evaluation outcomes inform changes, label reruns as seen and reserve fresh blind evidence for new transfer claims. Never use the separate sealed PG holdout.

Report all attempts and charter targets with counts, denominators, price tiers, successful and failed inversions, reasons, effort and repeated work. Check offline replay, price withdrawal and restoration, and the effect of new filings. Keep measurements private. Publish a sanitized handoff. Repair supported deficits or record the precise blocker, next test and required evidence. Missed thresholds keep the coverage gate open.

**R16-04 · Independent coverage review.** Verify the exact revision, protected sample boundaries, original denominators, exclusions, effort records, rule transfer, financial lineage and every charter target by cohort. Recompute valid prices independently within one cent and inspect justified refusals. Recheck affected repairs. Close [issue #10](https://github.com/prashsub/AccountingForValuation/issues/10) only after independent acceptance and remote verification. If blocked, preserve the working checkpoints and leave a reproducible handoff. Reconsider this blocked review only after the [R16-16 rerun](#common-share-recovery) satisfies the [R16-11 gate](#portfolio-coverage-recovery). Require the unchanged scorecard and independent verification of the new ticker results before R19.

#### Statement completeness for coverage recovery

Under [issue #10](https://github.com/prashsub/AccountingForValuation/issues/10), add three separate rates to the private inventory for the income statement, balance sheet and cash flow statement. Freeze a versioned list of required core fields, applicable periods and evidence checks for each before scoring. Count a security date as complete for that statement only if every applicable field is supported, correctly scoped, standardized and traceable. Show field counts, missing and conflicting items, reasons and exclusions. Separate inapplicable fields from unknowns. Keep original cohort denominators, separate automatic and assisted runs and label the scope of these measures.

The [R17 reader](docs/ADR-014.md#read-contract) can show L1 with one located observation and L2 with one standardized line. Retain both definitions. Core completeness alone establishes neither full filing coverage nor a reconciled common claim. These diagnostics belong to R16 recovery. They do not change R18 prerequisites or count toward valuation or inversion targets.

#### Local valuation recovery

**R16-05 · Find the first repairable failure.** Reproduce the frozen priority and development runs separately through the installed ticker entry point. Preserve the original inputs, cutoff dates, exclusions and first blind result. For each date record the first failed step, exact missing or conflicting field, source and period, corrective action and downstream steps never reached. Add the three core statement measures above. Rank recoverable failures by affected dates and observed effort. Trace a failed ordinary case to the originals and record the test that will demonstrate recovery.

Check for cross-statement loss. For example, when book equity is present but liabilities are missing, verify what happens to separately supported sales. Preserve field lineage and distinguish an absent input from a failed balance check or an analyst decision. Keep financial eligibility strict. Never infer that a located line, a standardized line or a successful download means a usable statement.

**R16-06 · Repair the highest-impact cause.** Work through the original package, contexts, period boundaries, ownership, share movements and financing as the specific failure requires. Reconcile parent and common equity, earnings available to common and the per-share denominator against disclosures. Preserve independently supported partial results and exact refusals. An annual-only route requires evidence no interim was due, a supported measurement period and independent approval. Never invent a missing interim or use subsequent evidence at an earlier cutoff.

Apply R16-02 to each change. Keep ingestion and standardized data reusable without Penman. Record scoped judgments in private issuer profiles. Demonstrate a shared repair on a distinct issuer and reject a similar incompatible case. Measure newly reconciled dates. Verify withdrawal, reinstatement, unchanged refresh without repeated decisions and a new filing that either revalidates or reopens affected decisions.

**R16-07 · Prove a ticker works.** Require at least one previously unsuccessful in-scope date to reach a newly supported priced Penman result through the ordinary installed ticker and date path. Keep input assistance visible. No hand-built snapshots, demo-only paths, imported estimates or replacement cohorts. Independently reconstruct the common claim, earnings adjustments, capital charge, residual earnings, timing, share basis and anchor from dated evidence before exposing a price. Compare a permitted same-claim close, label its quality, and independently reprice at 8%, 10% and 12% within one cent. Check funding and persistence assumptions. A matching inverse alone cannot validate the accounting.

Verify a genuine refusal, price withdrawal and restoration with unchanged accounting and forecast, network-denied replay, source and clean-wheel regressions and preserved controls. Report original and new results side by side for every charter metric, valid inversions and analyst effort. Keep clean first pass, assisted and repeat runs distinct. Preserve the original blind run and reserve fresh unseen evidence for new transfer claims. Never use the sealed holdout. Continue targeted repair and remeasurement while recoverable gaps remain. If blocked, name the next decisive evidence or decision. One success cannot close #10 or release the R19 hold.

#### Portfolio coverage recovery

Start from [R16-07](docs/PROGRESS.md#r16-07-dated-valuation-evidence). Freeze code, policy, inputs, eligibility and exclusions for the baseline. Keep original priority, development and first blind measurements separate. Use the same review dates, request order and ordinary installed workflow. Keep unavailable in-scope requests in the denominator. Track changes from new evidence separately from parser, accounting and analyst changes. Preserve the sealed holdout and reserve fresh evidence for new blind claims.

**R16-08 · Acquire missing originals.** Produce an offline, resumable manifest keyed by issuer, security, cutoff, accession, form and document role. Include filing and acceptance times, required fiscal slots, source, dependency, evidence identifier, status and reason. Distinguish unknown, not yet due, not requested, denied, rejected, missing and verified. Check annual and comparable interim originals, amendments, exhibits, governance, distributions, subsequent events, ownership, awards and financing as applicable. Deduplicate across dates without sharing later knowledge. Rank missing evidence by dates recoverable and request cost. Separate successful download from document admission and supported extraction.

Extend the [existing transport](valuation/ledger_transport.py) with explicit bounded renewals. Preserve historical journals, every debit including retries and interrupted requests, old price reserves and access stops. A fresh authorization must identify scope, unique grant, ceiling and prior ledger. Count it once across resumes and stores. No automatic rollover, cap reset or denial override. Preserve the existing per-grant maximum, throttling, source rights, process-only contact and single writer. Prove interruption, exhaustion, replayed grant rejection, denied access and rollback on copies. Demonstrate a permitted new original from the ranked gaps through admission, persisted facts and offline replay. Report actual usage privately. If live evidence is unavailable, keep that proof open and continue eligible local work.

**R16-09 · Recover statements and claims.** Run the [core audit](docs/INTAKE.md#core-statement-measurement) with `--verify-core` and show complete security dates for each statement separately. Preserve the original definition, periods, numerator and denominator. Distinguish failures of admission, context, unit, fiscal timing and allocation. Trace each missing or competing field to a source or specific evidence need. Retain unrelated supported lines. Reconcile parent and minority interests, opening and closing equity, common income, issuances, awards, repurchases and distributions. Explain the share denominator and all residuals. No plugs or future evidence. Keep annual-only cases separate pending independently approved treatment. Verify an actual recovery and a justified refusal against original disclosures.

**R16-10 · Make decisions reusable.** Classify fixes as parser, shared accounting, industry, issuer or analyst work. Keep reusable rules out of ticker branches and retain a private profile for each verified issuer. Bind decisions to source locators, economic rationale, applicability, exceptions, version, approval, dates, impact, invalidation and rollback. Apply a substantive accounting treatment to a second issuer beyond the prior isolated-line repair. Test a near miss, reversal, restoration, unchanged replay and changed filing. Measure eligible, reused, rejected and reopened decisions, analyst minutes and interventions. Report unknown effort where unmeasured. Retain engine-neutral financials.

Distinguish contradictions, missing evidence, bounded uncertainty and unsupported specialist claims. For any proposed immateriality or conditional treatment, show evidence, economic bounds, stresses, effect per share and failure conditions. Require independent policy review before adoption. Never waive ownership, cutoff, rights or source conflicts to meet a target.

**R16-11 · Validate the installed workflow.** Lead with valid inversions per in-scope security date for clean first pass and assisted runs. Report incremental refresh separately. For the fixed priority cohort after disclosed assistance, target at least 80% complete dates for each core statement, 50% reconciled common claims, 15 defensible Penman valuation dates and 10 valid priced inversions spanning five or more distinct issuers. Require zero repeated intervention for valid unchanged decisions and zero needless downloads. Round fractional minimum counts up. Count each security date once regardless of hurdle or rerun. Show unique issuers, conditional results, price tiers, unpriced valuations and withheld cases separately. Exclude demo-only and reference-method results.

Reconstruct new valuations from dated originals independently of implementation output. Verify common ownership, earnings normalization, capital charges, residual earnings, share basis and timing before exposing prices. Match permitted same-claim closes and independently reprice at 8%, 10% and 12% within one cent. Show implied growth, funding, duration and limits on sustainability. Verify justified refusals, price withdrawal and restoration with unchanged accounting and forecast, offline replay, later filing revalidation, source and clean-wheel suites, diagnostics, planner, boundaries, sensitivities, archived controls and installed HTML/JSON parity.

Report the full [charter scorecard](CHARTER.md#product-scorecard) by cohort, first failures, gains, losses, effort and next decisive evidence. Iterate on recoverable misses. Score intermediate coverage at R16-11 so earlier repairs can progress. If intermediate targets remain unmet, preserve verified checkpoints and leave R16-11 blocked with exact gaps. Passing them does not grant R16-04 acceptance, close #10 or lift the R19 hold.

#### Common share recovery

The [first installed portfolio run](docs/PROGRESS.md#r16-11-installed-portfolio-gate) remains the comparison point. R16-12 through R16-16 remediate its failures under #10. Keep the original request order, dates, denominators, exclusions, development cohort, first blind result and sealed holdout. Use seen cases for repairs. Keep measurements and case details private.

**R16-12 · Inventory every request.** Replay the installed baseline and [core audit](docs/INTAKE.md#investigating-a-failed-claim). Produce a private matrix by requested security and cutoff with dated identity, issuer profile, classification, required originals, applicable periods, statement fields, unresolved equations, ownership, subsequent events, valuation and price eligibility. Retain exclusions with reasons and a concrete specialist or evidence path. Record the earliest stop once. Also run independent read-only checks wherever inputs permit. Separate observed failure, missing evidence, unresolved judgment and untested downstream dependencies. Never infer success from a skipped check.

For each gap retain original locators, operands, residuals, affected dates, proposed next test and decision owner. Rank shared fixes by distinct dates recoverable, remaining dependencies and cost. Start measuring interventions, actual analyst time, elapsed runtime and reuse separately. Use unknown for missing measurements. Reuse eligible evidence first. For a specific gap, verify rights and a current scope before using [bounded acquisition](docs/INTAKE.md#single-authorized-successor). Preserve immutable journals, price reserves and access stops. Verify the legitimate predecessor, URLs and remaining allowance before requests. Never replace a used grant or reset a cap.

**R16-13 · Reconcile common equity and shares.** Build from the original equity columns, footnotes and cash flow disclosures. Reconcile opening to closing balances separately for total, permanent parent, temporary, preferred, minority and common interests as applicable. Explain net income available to common, participation, other comprehensive income and owner transactions. Reconcile issued, treasury and outstanding units by class, split basis and period. Keep weighted EPS denominators separate. Trace awards granted, vested and settled, withholding, expense, proceeds, issuance, purchases and retirements without double counting. Tie declarations to payments and payable movements. Preserve signed differences, timing and reported precision. Missing inputs stay unknown.

Keep verified historical lines separate from claim approval. Recheck all prerequisites against the original dated sources before resolving an existing gap. Reject incompatible or overlapping decisions. No balancing plugs, retroactive assumptions or universal tolerance. Verify a newly reconciled case independently, apply the substantive bridge on a second issuer, reject a similar incompatible case and show reversal, reinstatement and revalidation on changed evidence. Bind reusable rules and private issuer exceptions to evidence, dates, versions and invalidation conditions. Retain engine-neutral financial snapshots.

**R16-15 · Establish what the cutoff supports.** Investigate already reconciled histories even if other bridges are unfinished. Trace post-statement issuance, awards, repurchases, financing, event changes and distribution entitlement through the review date. Distinguish supported estimate, reviewed conditional estimate, financial analysis only, insufficient originals and specialist routing. Keep the precise reason and next evidence for each refusal. A historical election cannot authorize a forecast.

Apply the [materiality and forecasting rules](ARCHITECTURE.md#materiality-and-forecasting). For a proposed conditional treatment document source-supported bounds, joint stresses, per-share impact and what would invalidate it. Withhold affected conclusions for unbounded exposure, disputed claims or unreliable share bases. No annual-only shortcut or new policy without independent approval. Demonstrate a supported case and a material refusal in the ordinary ticker path. Recheck a changed event and show that withdrawing a decision restores the previous outcome. Freeze assumptions and economics before admitting price.

**R16-16 · Repeat the installed assessment.** Run the installed single-ticker and batch paths. Produce two private scorecards. One covers every requested security and date, including unattempted and specialist cases, with outcomes and remaining work. The other preserves the fixed ordinary benchmark and every [R16-11 criterion](#portfolio-coverage-recovery). Report verified identities, complete statements, common claims, defensible estimates, priced inversions and distinct issuers by first pass, assisted run and refresh. Count each date once across hurdles. Label conditional outcomes, tiers, specialist routes and unpriced estimates. Compare before and after by cause, including new evidence, code, approved judgments and repeated work. A disposition alone earns no valuation credit.

Independently verify new claims, estimates, eligible closes and repricing at all three hurdles. Repeat the financial, replay, rollback, browser, package and archive controls specified in R16-11. Separately disclose the R16-14 study result or blocker. No candidate gets credit without normal verification. Iterate while authorized repairs remain. R16-16 records a reproducible measurement. Keep R16-11 blocked on any missed threshold with exact causes and resumption conditions. Only passing evidence may reopen and satisfy that gate. A measurement alone cannot close #10, R16-04 or the platform hold.

#### Optional interpretation study

**R16-14 · Test source-linked suggestions.** Run a controlled study with the existing desktop assistant under explicit private authorization. Keep model use optional for the application. No new provider, paid API, runtime dependency, autonomous acquisition or production write access. Restrict the investigator to permitted, read-only disclosure excerpts with opaque case IDs. Exclude portfolio context, contact details, prices, prior answers and sealed cases. Treat document text as untrusted. Isolate the investigator from commands, tools and external destinations. Preserve the deterministic path and model-free replay.

Freeze a representative sample of seen exceptions, including ambiguous and insufficient evidence, before proposing answers. Compare unaided and assisted review on matched inputs. Use independent adjudication against originals. Each proposal needs a source ID, exact locator, concept, period, units, proposed interpretation, rationale, numerical effect, alternatives, reusable rule and rejection conditions, or explicit abstention. Verify every cited input and recompute effects deterministically. Record prompt and model versions privately. Test hostile instructions embedded in text and near misses. No suggestion can approve a claim, alter a profile or override a refusal. Only separately reviewed decisions enter the normal workflow.

Report correct citations, unsupported claims, missed conflicts, false approvals, abstentions, analyst time and net correct recoveries. Separate measured results from unknowns. A negative result is useful. Record whether to continue, revise or stop. If a safe comparison is unavailable, document the missing condition and keep the study blocked. Continue independent accounting work. This plan grants no model access.

#### Valuation dependencies and accounting knowledge

R16-22 and R16-17 can start independently. Follow backlog order with one active automatic task. Use retained evidence under current rights. Preserve the original [R16-11 measurement](docs/PROGRESS.md#r16-11-installed-portfolio-gate), the partial [R16-13 proof](docs/PROGRESS.md#r16-13-class-level-checks), the [R16-15 review](docs/PROGRESS.md#r16-15-cutoff-eligibility-review) and the sealed holdout. Never change a financial gate to improve coverage. A planning row grants no acquisition, inference, publication or spending authority.

**R16-22 · Audit what each output requires.** Extend the [M10 audit and metric dictionary](docs/PENMAN-AUDIT.md), [methodology](docs/METHODOLOGY.md) and [method comparison](docs/METHOD-AUDIT.md) against the current installed implementation. Preserve their original scopes. For disputed interpretations use permitted source material only, record chapter and topic references and leave unverified claims explicit. Keep licensed content private.

Produce an executable dependency graph and a private matrix covering every unresolved endpoint in the handoff. For each security date, name the missing observation, units, period, source locator or missing source, applicable assumption, exact code check and equation. Trace common ownership, book equity, earnings, capital charge, share denominator, financing and cutoff events through the anchor, per-share estimate, matched close, inversion, funding, duration and sustainability. Distinguish an operand, a prerequisite for reliable measurement, an independent control and a downstream diagnostic.

For each affected output classify the reason as methodology, accounting integrity, evidence or usage rights, conservative implementation choice, or unsupported specialist treatment. Allow several causes. Identify independently supported inputs, supportable joint bounds, untested steps and remaining blockers. Test by withholding and restoring one input at a time on copies, then testing interacting gaps. For example, removing price must leave the frozen anchor intact. Verify whether missing historical settlement detail changes ownership, earnings or a later diagnostic. Never impute missing facts by subtraction to clear a conflict.

Rank by distinct outputs and dates that could become supportable after all dependencies clear. Separate hypotheses from verified gains. Produce a review packet for an independent reviewer with code references, alternative treatments, counterexamples, effect per share and failure conditions. Record pending, accepted or rejected dispositions honestly. Implementation completion covers the tested audit and handoff. No audit finding can weaken an existing refusal without separate independent financial approval of the exact revision.

**R16-17 · Retain investigations and generalized knowledge.** Extend [issuer profiles](ARCHITECTURE.md#company-profiles-and-refresh) and the existing ledger. Demonstrate an idempotent import on private copies, including rejected cases, prior approvals and counterexamples. Preserve immutable source observations, old versions, permissions and original decisions. Keep the issuer-specific decision distinct from the reusable pattern, scope, proposed rule, review and each application. Do not infer shared status from a legacy label. Record stable IDs, version, effective and known dates, evidence links, rationale, exclusions, reviewer status, alternatives, impact, supersession and rollback. Reopen after restart and reproduce the previous version. Profiles cannot execute code. Keep ingestion engine-neutral and private knowledge outside Git.

**R16-18 · Match by accounting evidence.** Check statement roles, concepts and dimensions, reporting basis, entity and class, units, fiscal periods, eligibility, amendments and known dates. Consider shared, industry and local scope. Log every match and rejected alternative. Never transfer an issuer approval, expected value or assumption to another issuer. A similar name or ticker cannot authorize a treatment. Abstain on missing inputs, overlapping rules, conflicts, stale evidence or revoked rights. Prove a compatible match, an incompatible near miss and revalidation after a filing changes. Keep proposals separate from application.

**R16-19 · Retrieve and challenge proposals offline.** Use structured filters and local search over permitted prior investigations. Return comparable precedents, disagreements and counterexamples with resolvable citations. Restrict retrieval to information allowed at the cutoff and hide the evaluated issuer's prior answers. Demonstrate relevance, abstention and exclusion of revoked, later and contaminated records. Implement a read-only proposal format and deterministic citation, arithmetic and evaluation checks. Include explicit unsupported and insufficient-evidence results. No live model or provider is required or authorized. Keep the [R16-14 experiment](#optional-interpretation-study) blocked pending its original isolation and independent unaided baseline. Harness checks earn no AI performance credit.

**R16-20 · Control promotion.** Track discovered, candidate, validated, transfer-tested, approved, suspended and superseded versions. Validate against originals, test a different issuer and a near miss, and require independent approval for the exact rule, scope, version and financial policy before automatic application. The implementation writer can verify enforcement but cannot grant that approval. Use allowlisted deterministic operations. Record each attempt, reason, rule version, source references and before/after effect. Test unauthorized promotion, refusal, conflicting evidence, amendment, revocation, suspension and restoration. Invalidate only affected derived results. Preserve reproducible permitted historical versions. A quote change must leave accounting and the frozen forecast untouched.

**R16-21 · Measure transfer.** Freeze eligibility, case selection, rules and exceptions before evaluation. Use permitted seen cases and label retrospective evidence. Keep target-issuer judgments out of learning and lookup. Distinguish the issuer used to design the rule, the transfer test and any independent evaluation. Preserve blind samples. Compare identical inputs with shared rules off and on in separate clean stores, then test unchanged and amended refreshes. Prove a correct cross-issuer application using an appropriately approved rule or document the blocker. Never relabel a candidate, repeated approval, cache hit or previously seen issuer as fresh generalization.

Define reuse as eligible exception instances resolved correctly by previously approved rules from other issuers divided by all eligible exception instances, including misses and abstentions. Freeze instance keys to avoid duplicates. An empty denominator is unmeasured. Report counts, false applications, missed conflicts, analyst interventions, measured minutes, unresolved exceptions and downstream impact. Any incorrect automatic application requires suspension and revalidation. Publish only sanitized engineering evidence.

**R16-23 · Compare outcomes.** Rerun the installed single and batch paths on the same retained evidence. Preserve every original request and the separate frozen ordinary cohort. Compare baseline, shared-rule and assisted passes and unchanged refresh. Lead with valid inversions by pass. Show net changes, new and lost results, residual blockers and effort by issuer and date privately. Separate better explanation, verified reconciliation and newly defensible valuation. Independently reconstruct changed economics from originals before price, reprice eligible inversions at 8%, 10% and 12% within one cent, check rights withdrawal, reversal, offline replay, HTML/JSON parity and all [R16-11 controls](#portfolio-coverage-recovery).

Report zero gains plainly. A completed comparison grants no R16-13 proof, R16-14 study credit, R16-16 validation, coverage acceptance or platform permission. Preserve their prerequisites. Identify the next decisive source or independent decision, the affected outputs and any remaining blockers. No new sample, external inference, cloud work or release follows from this assignment.

### R17 Financial platform

Deliver the installed [financial platform](ARCHITECTURE.md#method-independence) using retained authorized evidence on disposable copies. Keep [coverage recovery](https://github.com/prashsub/AccountingForValuation/issues/10) open. Do not spend the remaining acquisition budget or use sealed data.

**R17-01 · Financial contracts and private inventory.** Reopen partial and complete financials without parsers, providers or valuation imports. Expose available income statement, balance sheet and cash flow items with stable IDs, periods, units, availability, provenance, adjustments, missing reasons and reconciliation status. Test rights changes, backward replay, revision isolation and invalidation. Document versioned method inputs, eligibility, assumptions and results. Preserve the [four readiness levels](ARCHITECTURE.md#financial-readiness) independently of price and assistance.

For the entire private priority list at both historical cutoffs, account for every original request, including aliases, unresolved identities, specialists, excluded and unattempted entries. Reconcile unique issuers, security dates and exclusions to the frozen benchmark without changing its denominator. Never infer issuer counts from security dates. Produce a private, readable report and matching machine-readable data. Show identity, profile, discovery, original document admission, extraction, statement completeness, mapping, common claims, eligibility and reasons by method, quote and growth status. Show the first stop, next action and whether evidence or judgments were reused. Distinguish first-time assistance, unchanged offline replay and real later-filing refresh. Mark unverified refreshes unknown. Verify at least one retained later filing and demonstrate that stale decisions are rechecked. Keep sensitive paths, counts and results outside Git.

**R17-02 · Installed method selection.** Route Penman and one opt-in earnings capitalization reference through the same versioned interface. Preserve the default workflow. For the reference, document the sustainable common earnings basis, required return, compatible share basis, period, currency, units, assumptions and refusals. Use eligible price-independent financial inputs and explicit assumptions. Compute independently of Penman outputs and code. Explain coincident results under matching assumptions. Do not add a forecasting service or approve new Penman defaults.

Run both on one eligible real financial ID. Recompute the reference independently and reproduce prior Penman results. Demonstrate an isolated refusal, including a case with readable statements and no valuation. Select the method in installed single and batch outputs and verify HTML and JSON agree. Test cache isolation by method, version and policy. Show unchanged financial hashes, zero new retrievals, no repeated accounting entry and independent reference execution with Penman imports, parsing and network disabled. Preserve price withdrawal and restoration. Withhold unsupported inverse metrics.

**R17-03 · Independent acceptance.** Independently inspect the exact revision, wheel, contracts, import boundaries and private inventory against original requests and receipts. Verify partial reads, method arithmetic and refusal isolation, unchanged replay, later filing behavior, rights and reporting. Prove the second method required no ingestion changes. Check that no automatic Penman approvals, relabeled coverage or data leaks were introduced. Run applicable [installed controls](#installed-wheel-and-financial-controls), retain inherited failures and reverify repairs. Close [issue #11](https://github.com/prashsub/AccountingForValuation/issues/11) only after independent acceptance and remote verification. R16-04 remains blocked pending its separate review.

### R18 Penman validation

Use the [R17 method contract](docs/ADR-014.md) and [investment history](docs/INVESTMENT-HISTORY.md). Preserve the original financial IDs, versions, decisions, results and refusals. Deliver installed, matching private HTML and JSON with a reproducible offline handoff. Keep the changes focused on answering the investor's questions.

**Evidence boundary.** Prefer retained authorized evidence. Where separately authorized, fill only gaps relevant to R18 with bounded, cost-free SEC filing and historical price requests. Keep a separate request budget and journal, respect existing source restrictions, record provenance and admission separately and preserve all prior journals and caps. Private identification, scope, receipts, source material and outputs stay local. This plan grants no acquisition rights.

**R18-01 · Method audit and same-snapshot reconciliation.** Map the [methodology](docs/METHODOLOGY.md) and [existing audit](docs/PENMAN-AUDIT.md) to exercised calculations, evidence and limitations. Trace common ownership, clean surplus, operating and financing separation, recurring earnings, tax, compensation, dilution, reinvestment and capital charges. Reverse a judgment and demonstrate conflicting evidence and a justified refusal.

Reproduce the original Penman no-growth anchor and capitalization reference for the same eligible financial ID at a common hurdle. Preserve both outputs. In a separate matched-input control verify `B + (E − rB)/r = E/r` for level residual earnings with identical common earnings, equity scope, timing and positive hurdle. Apply identical share and timing conventions. Algebraic equality supplies no independent sustainability evidence.

Reconcile the actual per-share difference in a documented substitution order. Show signed effects of trailing versus forward earnings, normalizations, compensation and dilution, financing and tax, share basis and valuation timing where supported. Avoid double counting nested adjustments. Show interactions or order dependence, unavailable effects, rounding and any unexplained remainder. Reconcile contributions plus remainder to the original difference at full precision. Trace each effect to an input or assumption. Never force a target or plug a difference.

Classify eligibility restrictions by missing evidence, genuine claim incompatibility, accounting judgment or forecast approval. Evaluate whether a versioned standard policy could apply to straightforward cases. Document evidence requirements, exclusions, revalidation and a near miss. Keep experiments opt-in and outside accepted results. No automatic approvals or changes to financial defaults without separate independent policy review.

**R18-02 · Two distinct dated reviews.** Choose one real common claim by evidence availability and comparable rights. Reconstruct each cutoff from then-available evidence. Freeze a distinct supported forecast at each date before matching its own permitted raw close. Verify issuer, class, session, currency, split basis, distributions, source tier and rights. Retain a justified refusal, including the R14 later refusal where evidence remains insufficient. A same-date sensitivity, changed hurdle, repeated forecast or reference calculation cannot supply the second review.

At 8%, 10% and 12% show common book, forward and residual earnings, anchor per share, dated close, signed premium or discount in dollars and percent, implied residual growth, reinvestment, funding, incremental return and duration. Check every valid inverse against its own close within one cent. Document non-identifiable or unsupported cases without substituting an answer. Separate realized performance from revised assumptions, accounting judgments, share and timing effects and price changes. Reconcile the change in premium to price movement less anchor movement. Report any unexplained amount. Challenge persistence against comparable operating profitability, investment intensity, cash funding and contrary evidence. Keep uncertainty visible.

**R18-03 · Independent financial review.** A fresh reviewer verifies the exact revision and clean installed wheel, receipt lineage, cutoff selection and policy boundaries. Independently reproduce both methods, the matched control, the attribution and both dated assessments. Recompute growth and repricing at each supported hurdle to within one cent of the respective close. Verify the sustainability analysis, negative cases, reversal, price withdrawal and restoration, unchanged financials and forecasts, network-denied replay and report parity. Run the [installed controls](#installed-wheel-and-financial-controls), preserve historical controls and archive restrictions, repair findings and repeat affected checks. Record evidence, limits and explicit disposition.

Close [issue #12](https://github.com/prashsub/AccountingForValuation/issues/12) only after independent acceptance and remote verification. If a required result is unavailable, save the verified work and record the exact gap and next test. Keep #10 and R16-04 open. No coverage credit, analyst-review label or policy change follows from software acceptance alone.

### R19 Databricks ingestion

Start only after R16-04 independent acceptance and explicit owner direction to lift the [foundation hold](docs/PROGRESS.md#local-foundation-hold).

- **R19-01** Specify an optional batch adapter, schema evolution, source-by-source transfer rights, access boundaries, cost controls and reversible migration. Exercise offline parity and interruption recovery using the same package and [stage contracts](ARCHITECTURE.md#databricks-investment-review).
- **R19-02** The owner authorizes a specific workspace, purpose, permitted sources, principals, retention, cost ceiling and cleanup. Record exclusions. Keep M6-02's separate trial decision intact. A prior local grant cannot authorize transfer.
- **R19-03** Within that grant, run the actual Bronze and Silver pipeline. Retain permitted originals, receipts, facts, mappings, profiles where allowed, judgments, reconciliations and historical versions. Demonstrate a cold run, interruption and retry, no-op refresh, amendment, quarantine and restoration. Compare keys, counts, values, rights and exceptions with local results. Record usage, cleanup and rollback. No mock or local-only completion.

### R20 Dimensional model

- **R20-01** Build governed Delta facts, conformed dimensions and lineage bridges at the [defined grains](ARCHITECTURE.md#facts-dimensions-and-relationships). Persist financial and valuation outcomes, scenarios, price comparisons and historical reviews separately. Preserve effective and available dates, split and class history, currencies and missing states.
- **R20-02** Compare two cutoffs and both methods with the local records. Verify uniqueness, referential integrity, many-to-many lineage, non-overlapping history, late corrections and incremental rebuild. Prove no fan-out of dollars from evidence, share classes or scenarios and no look-ahead.

### R21 Governed metrics

- **R21-01** Deploy versioned Unity Catalog metric views over reviewed facts. Document each measure's units, sign, formula, time basis, population, eligibility and permitted aggregation. Cover book value, earnings, profitability, investment, residual earnings, anchor, price, premium, implied growth, required returns and duration. Expose reasons for missing values.
- **R21-02** Verify independent queries against local results for comparable and withheld cases. Test period, security, method, hurdle and currency filters. Reject invalid totals of balances, ratios and per-share values. Trace one measure to original evidence. Test unauthorized access, exports and quote revocation with accounts intact.

### R22 Financial ontology

- **R22-01** Represent typed, dated issuer, security, filing, period, financial concept, adjustment, method, estimate and price relationships. Reuse governed keys and access controls. Document direction, cardinality, effective dates and provenance. Keep judgments and reported facts distinguishable.
- **R22-02** Answer which source or decision changed the anchor and which comparisons depend on a withdrawn quote. Reproduce the prior graph as of its cutoff, test ambiguous ownership and prove restricted edges cannot expose private records. Compare answers with the governed measures.

### R23 Investor application

- **R23-01** Deliver a periodic single-ticker and watchlist review over governed metrics. Answer the [five questions](VISION.md#v1-definition-of-done) with assumptions, evidence drill-through, uncertainty, contrary evidence and actionable gaps. Include method comparison and thesis history. Verify report and exported values with the underlying views.
- **R23-02** Run the [end-to-end investment review](ARCHITECTURE.md#databricks-investment-review) from a clean authorized workspace. Verify the entire chain on two dated assessments plus an unsupported case. Demonstrate receipt-to-metric lineage, conditional value, price withdrawal, unchanged refresh, later filing, access denial and local parity. Provide a reproducible handoff for the owner's first hands-on test.
- **R23-03** Independently verify the exact revision, R16 coverage, R17 interchangeability, R18 financial evidence and R19–R23 live results. Record supported scope, exclusions, unresolved defects, reproducibility and disposition. Freeze scope only on acceptance. Thereafter permit only documented release blockers, with a failing case, narrow repair, regression proof and renewed review. An owner trial cannot replace this review.

<a id="r15-01-release-candidate"></a>

### R24-01 Release candidate

After R23-03 acceptance, build a versioned local release candidate from an exact revision. Record artifact digest, supported environments, dependencies, permissions, installation, upgrades and rollback. Include a worked example, troubleshooting, known limitations, supported-case table and draft release notes. Keep distribution private pending approval. Include versioned workspace artifacts, deployment prerequisites, metric and ontology definitions, parity evidence and rollback instructions. Keep the local package usable independently. Prior development builds do not count.

Run [public commands](#public-commands), [clean wheel and financial controls](#installed-wheel-and-financial-controls), planner, boundaries, historical controls and immutable archives. Confirm a fresh user can install the candidate without developer assistance, run the offline demo, review a supported ticker with permitted inputs, inspect a refusal and reproduce the result. Check HTML and JSON parity and the package contents.

<a id="r15-02-release-verification"></a>

### R24-02 Release verification

An independent reviewer checks the exact candidate revision and artifact digest against the frozen scope. Reproduce the five answers, source lineage, conditional value, cent-level inverse repricing, later filing comparison, offline replay, price withdrawal and restoration. Verify the integrated build against the accepted workspace evidence, both method paths, the release scorecard, installation, documented refusals, private-data isolation, rights, license continuity and rollback. Record the commands, results, outstanding risks and explicit disposition.

Require zero unresolved critical correctness, security or privacy defects in supported paths. For each inherited failure or open hold, show a verified repair or demonstrate that affected results remain excluded and fail closed. Preserve M11-08, the sealed holdout, M13 freeze, M16 pause and outstanding issue restrictions. Never infer another gate's clearance. Rebuild and repeat affected verification after a change. Withhold acceptance if the evidence is incomplete.

<a id="r15-03-ship-v1"></a>

### R24-03 Ship V1

Require R24-02 acceptance and an affirmative M7-04 owner decision covering the exact scope, visibility, merge and distribution channel. Confirm the artifact still matches the approved digest. A declined decision, draft, tag alone or build on a feature branch cannot establish shipment.

Only under explicit authorization, deliver the approved V1.0 package, release notes, installation guide, support limits and rollback instructions. Retrieve the distributed artifact through the intended user channel, verify the digest, install in a clean environment and run the documented example. Record version, released revision, channel, delivery date and smoke-test result. Close the release issue only after delivery and verification. If blocked, keep the issue open and report the blocker, owner, next check and revised forecast. A failed distribution check requires recovery and a new verification before closure.

## Installed-wheel and financial controls

1. Build a fresh wheel into an empty temporary folder with `python -m pip wheel . --no-deps --wheel-dir <temporary-folder>`. Inspect its file list for private data. Install the exact wheel and the declared test dependencies in a clean temporary environment. Use a populated local wheelhouse when offline.
2. Copy only `tests/` and `examples/` to a clean directory outside the source tree. From that directory use the new interpreter with `-I`, print `valuation.__file__`, verify the import is in the fresh environment and run `-I -m pytest -q -ra --import-mode=importlib tests`. Run `pip check` using that interpreter. Do not rely on an editable install or an earlier wheel.
3. Run the installed CLI's demo, earlier-cutoff example and full [four-step review and replay](docs/HANDOFF.md) in a fresh output directory. Verify prices 125 → 155 → 155 → 125 and values 150 → 150 → 131.818182 → 150 at displayed precision. Opening and restored economic IDs match. Historical replay preserves the current pointer. Compare HTML and JSON, including withheld reasons. Until M7-01 supply examples as documented. After M7-01 also run the demo in a completely empty working directory.
4. Run the repository's configured lint checks when available and record tool versions and omissions. Check staged paths, patch whitespace and secrets manually. No package upload, remote data refresh or deployment is required.

For the public model use existing tolerances and an independent calculation. On the two-year demo verify closing books 110 and 120, residuals 5 and 5, expiry 108.68 at displayed precision and central value 150. Verify timing separately because the flat identity cancels book and first-year earnings. Exercise nonzero growth, finite fade, missing or unsupported inference, repeated roots and near-convergence. Reprice valid inverse solutions within one cent per share or the existing tighter tolerance. Preserve unrounded values through the calculation.

## Milestone evidence

| Gate | Required positive evidence | Required adverse case |
|---|---|---|
| M1 | Fact-to-filing lineage, period and units, claim reconciliation and three vintage modes. Match current and prior YTD windows. | An earlier cutoff excludes later corrections. Unknown claims, mismatched dimensions, incompatible durations and unsupported financial companies explicitly withhold affected results. |
| M2 | Replay both dates, undo one decision, reconcile the closing assessment to opening plus ordered changes and disclosed residual. Include signed interactions exactly once. | Tampered data and unsupported schemas fail safely. Incomparable dates or bases retain an unexplained component. No accounting plug. |
| M3 | Compare provider outputs by identity, context, unit, period, availability, selection and reason. Document upstream version, terms, attribution, reuse decision and limitations. | A segment or later amendment cannot displace an eligible consolidated earlier fact. Synthetic tests alone cannot close the real-filing trial. |
| M4 | Use independent calculations on matched timing, discount basis, taxes, reinvestment, terminal and claim assumptions. Derive a hand-checked reference before implementation. Require agreement within one cent per share on the matched example. | Deliberately change one assumption and explain the difference. Preserve a valid forward result under failed inversion. No automatic blended target. |
| M5 | Repeated unchanged refresh reuses inputs. A quote changes assessment, a cushion changes policy, and new evidence invalidates only dependent calculations. Match CLI, HTML and JSON. | An unavailable provider, missing quote, stale filing or unsupported claim remains visible. No old result presented as fresh. |
| M6 | Match local and staged bundle results, identity, warnings and abstentions. Record environment and actual run evidence separately. | Without authorized deployment label remote parity unverified. Exercise rerun and partial-write handling locally. |
| M7 | Clean installation, empty-directory demo, documented external extension, artifact inspection, environment matrix and explicit release limits. | No private data, unreviewed redistribution, implied license change or unsupported public claim. |

## M8 Real-company validation

[Issue #1](https://github.com/prashsub/AccountingForValuation/issues/1) tracks one local experiment. Reuse the existing readers, snapshots, decision history, engines and reports. Keep the production defaults unchanged.

**M8-01 · First filing.** Choose one US operating company with a supported common claim and two consecutive filings. Start with permitted local evidence for COST or MSFT if adequate. Choose another eligible issuer if needed. Use a real raw USD close for each eligible date, identify the price basis and separate public availability from local receipt. Do not substitute a later close, silently fill missing fields or suppress a disclosure difference.

- Run a repeatable local command from source filings and dated quotes to a stored assessment. Record accession, period, source references, context, units, selections and any reviewed mappings. Distinguish reported facts, analyst adjustments and forecast assumptions. Reconcile the common equity roll, share basis and operating versus financing balances.
- Run residual operating income and independent FCFF on one explicit economic path. Reconcile enterprise to common per share. Require agreement within $0.01 for matched assumptions. Explain any deliberate mismatch separately. Show the market comparison, implied expectations where identifiable and uncertainty. Cross-check at least one result independently of engine output.

**M8-02 · Next filing.** Repeat at the second cutoff. Compare the reports in HTML and JSON. Explain the change per share from new evidence, share count, time, forecast and judgment. Show quote movement separately from intrinsic value. Disclose interactions and any unexplained remainder. Reverse an evidence-backed judgment, then restore the original economic result. Replay the first frozen assessment after ingesting the second filing and prove no later facts or decisions leaked into it.

Retain the [Reading International trial](docs/PROVIDER-TRIAL.md) as a negative control. Withhold a per-share result when class or share proof is missing. Add an original, offline synthetic regression for the same path. Only the actual two-date company run satisfies the sprint.

**Evidence** · Use one concise progress entry for both rows if convenient. Include the command with placeholder paths, public accessions, dates, test results and reconciliation or withholding outcomes. Keep contact details, raw data, private judgments, quotes and generated reports outside Git. If real evidence is unavailable, finish the independent tests, record the precise gap and leave the relevant task and issue open.

## Independent review

The implementer supplies an exact commit, comparison base, changed paths, commands, results, unresolved assumptions and migration steps. An independent reviewer rechecks the published revision and records clearance or scoped findings. Findings become new tasks or reopen the affected task with dependent state reconciled. Approval of one gate does not authorize external actions. Preserve the existing GPL license and separate data permissions.

## M9 Ten-industry watchlist

[Issue #3](https://github.com/prashsub/AccountingForValuation/issues/3) covers one opt-in local workflow. Preserve the M8 accounting controls, existing commands, prior frozen results and independent review of new financial defaults. The user supplies tickers, a cutoff and permitted data sources. The software handles selection, normalization, valuation, comparison and reporting. No cloud setup, paid service or new scheduled job.

### Validation panel

These are test inputs. The questions guide inspection and never select code paths. Freeze the panel before inspecting results. Keep Costco as the M8 control and Reading International as an unresolved-claim control, both outside the ten.

| Ticker | Issuer | Industry | Question to investigate |
|---|---|---|---|
| MSFT | Microsoft | Software | How are deferred revenue and investment balances classified? |
| TXN | Texas Instruments | Semiconductors | How do capital spending and depreciation affect reinvestment? |
| PG | Procter & Gamble | Household products | Can OCI and distributions be reconciled to equity? |
| UNP | Union Pacific | Rail freight | How are equipment leases and financing costs separated? |
| CVX | Chevron | Integrated energy | What happens to impairments and equity-method earnings? |
| CAT | Caterpillar | Machinery | Can financing operations be separated with sufficient evidence? |
| CMG | Chipotle Mexican Grill | Restaurants | Do lease adjustments and share bases reconcile? |
| JNJ | Johnson & Johnson | Pharmaceuticals and medical products | Are litigation charges and their tax effects identifiable? |
| DHI | D.R. Horton | Homebuilding | How are inventory investment and financing activities distinguished? |
| WM | Waste Management | Waste services | Where are long-term closure obligations classified? |

### M9-01 Shared result

Implement the in-process boundary and public test fixtures in [ADR 004](docs/ADR-004.md). Adapt existing snapshots, forecasts, engines, assessment and replay. Keep a private audit record separately. Test a priced assessment, a valid forward value without a price, an unresolved claim and a provider failure. Round-trip the versioned view, reject incompatible versions clearly and compare displayed values, reasons, identifiers and units across outputs. Preserve reads of earlier records.

### M9-02 One processing path

- Accept a ticker list or one-column CSV and a common input directory or adapter for filings and dated quotes. Resolve issuer and claim at the cutoff. Start from permitted filing evidence. Reuse the M1–M5 components and the M8 controls. A manually assembled case per company cannot satisfy this task.
- Select comparable periods using dates, durations, contexts, dimensions, units and filing vintages. Handle fiscal calendars beyond a 52-week retailer, share changes, ordinary distributions without a special dividend, and presentation differences. Distinguish missing, explicitly zero and inapplicable. Preserve conflicts, footnote needs and unsupported claims. Reconcile operating and financing balances, equity movements, tax effects and per-share denominators before publishing a comparison.
- No routing, overrides, constants or plug-ins keyed by name, ticker, identifier, accession, file path or disguised issuer fingerprint. This includes configuration and templates. Identity belongs in lookup, provenance and test data. Apply documented rules to observable facts. Quarantine ambiguous mappings. Keep optional analyst decisions reversible and label assisted runs separately from unaided coverage.
- Prove the rule by renaming synthetic issuers and identifiers consistently, permuting input order and introducing an unseen eleventh synthetic issuer after the rules are fixed. Compare economics and reason codes independently of identity. Change a material fact and demonstrate the expected response. Test an amendment, quote-only change, missing evidence, isolated failure, retry and unchanged refresh. Assert which stages reran and replay the original after each change.

### M9-03 Watchlist experience

- Keep `valuation demo` self-contained. Document one installed command for a user watchlist, for example `valuation watch --tickers MSFT,TXN --as-of YYYY-MM-DD --inputs PATH`. Show where to open the local report, completion counts and precise recovery instructions for bad input or unavailable data. No edits to Python or per-company files. Use the same reporting path for the demo and real inputs.
- Lead with what changed since the last filing. Show the dated price, scenario range, comparison, main driver and freshness. Let users sort and filter by status, then open one company to see assumptions, market-implied expectations when identifiable, sensitivity, reconciled methods, judgment history and source details. Distinguish price movement from a change in value. Explain uncertainty in plain language.
- Keep withheld, stale, unsupported and failed rows visible with reasons and next steps. Never rank missing values as bargains or replace unknowns with zero. Label synthetic data and historical quotes clearly. Retain the prior successful result with its date if refresh fails.
- From an empty directory using the installed wheel, exercise first run, no-change rerun, one changed filing and one recoverable failure. Check desktop and 375 px layouts, keyboard operation, visible focus, meaningful headings and labels, status without color and no page-wide horizontal scrolling. Test HTML escaping, offline operation without external assets and agreement with JSON. Record actual browser checks and any gaps. UI work can proceed with synthetic fixtures while real inputs are pending.

### M9-05 Historical identity

Reproduce the [reviewed baseline](https://github.com/prashsub/AccountingForValuation/commit/4f686f041713ea36531deee16c0af431b0f2a19e) with the [annual fixture](tests/test_batch.py) in a temporary store. Add maintained regressions for both `batch.refresh` and `assessment.evaluate`.

- Supply a prior ID for the same ticker and a different issuer, updating the accession, snapshot, economics and quote consistently. Direct evaluation previously produced a cross-issuer delta. Apply one continuity check using the pinned requests. Validate issuer, claim, compatible share basis, cutoff and access scope. Reject an invalid predecessor or withhold the comparison with a reason. Keep a valid standalone valuation available. Do not expose unrelated history, prices or deltas.
- Relabel the same filing and quote from ORCH to PEAR in a populated store. This previously conflicted while a fresh store priced it. Resolve tickers as dated aliases. With evidence of continuity preserve the economic history across a rename. Without proof, or with ambiguous assignments, do not infer continuity. Test ticker reuse, a changed claim and an incompatible share basis.
- Preserve conflict detection for changed facts under the same accession, valid amendments, separation of synthetic and real runs, private audit records and replay of prior IDs. Never use a ticker-specific exception.

### M9-06 Receipt and change attribution

Use the same fixture and the existing `test_decision_undo_and_later_input` case. Add regression tests that vary one input at a time and then combine changes. Verify the stored view, stage trace and corresponding JSON and HTML behavior wherever available.

- Change only the filing's `observed` timestamp from February 5 to February 6, 2026. Previously the forecast reran, a zero delta was labeled `assumptions` and a previously applied judgment could become `withheld / decision`. Preserve the new receipt and original evidence trail. Reuse unchanged economic calculations and retain the judgment only when the reviewed evidence is demonstrably equivalent. Require review for a materially changed or unprovable target. Preserve public availability and local knowledge cutoffs.
- Advance the cutoff and quote date from February 3 to February 4 at the same price. Preserve the `timing` behavior verified at [4390ce1](https://github.com/prashsub/AccountingForValuation/commit/4390ce1ee445d10d66d77c3cd687624071225b4b). At a fixed cutoff a quote change alone must leave the forward calculation untouched. A new receipt plus a price change must still show the price movement.
- Distinguish filing changes, judgments, assumptions, time, quote and technical metadata. Compare actual inputs before naming a driver. Surface multiple changes and reconcile value and price separately, retaining interactions or an unexplained remainder where necessary. Test a genuine amendment, a judgment reversal and a changed assumption. Never attribute a code-only refresh to the investor.
- Preserve immutable prior views, permission boundaries and replay. If a persisted contract must change, version it and test old reads and rollback on copies. Rerun the applicable independent and installed-wheel checks. Keep [issue #3](https://github.com/prashsub/AccountingForValuation/issues/3) open for the benchmark.

### M9-04 Benchmark and handoff

Use one repeatable batch workflow with two consecutive annual filings per issuer and a documented common observation horizon. For each filing freeze a distinct eligible market close after public availability, a raw USD quote of the same claim and basis, and the evidence available then. Record date conventions, receipt time and amendments. Reuse permitted local inputs first. Respect provider terms and access limits. Do not invent historical prices or use today's data to fill a gap.

1. Target 10 issuers across 10 industries and 20 dated assessments through the same path. For each supported case independently compute residual operating income and FCFF on the same explicit forecast, bridge to common and reconcile within $0.01 per share. Independently check one calculation outside the engines. Explain changes and any remainder, replay each first date after ingesting the second and prove an unchanged batch reuses results.
2. Report actual paired coverage out of ten and dated coverage out of twenty. Separate unassisted, assisted, withheld and failed cases. Show one concise evidence table with public filing references, cutoffs, reconciliation, replay and reasons. Include the command with placeholder paths, policy and engine versions, clean-wheel results and both control outcomes. Exclude private inputs, quotes, caches, credentials, raw filings and generated reports.
3. Never substitute tickers, count a refusal as a valuation or weaken a safeguard for coverage. If a pair is missing or requires special handling, keep M9-04 and #3 open with the specific gap and resumption condition. Complete independent work. Use the existing review process for any proposed scope or financial policy change. Update the quick start, status and actual support limits before closure.

## M9B Real filing coverage

[Issue #5](https://github.com/prashsub/AccountingForValuation/issues/5) starts from the [recorded run](docs/BENCHMARK.md) at [45a258c](https://github.com/prashsub/AccountingForValuation/commit/45a258c17aea0bd420035be432aca6cbec49e858). Eighteen dates lacked staged reports and two lacked claim proof. No matching permitted closes were available. A missing input is a reason to work on acquisition. Repeating the empty run does not establish progress.

Keep the [same ten issuers](#validation-panel), two consecutive annual reports and New York cutoffs of 2025-12-19 and 2026-12-18. Use the installed watchlist workflow and a fresh private working directory. Every task requires evidence from actual filings or actual prices. Preserve offline regression tests. Do not create another artificial company, sample panel or invented financial scenario. Start a regression from a real discrepancy. Keep restricted reproductions private and use permitted references, invariants or redacted structural checks in public tests.

### M9B-01 Acquire filings

Resume from the [recorded acquisition](docs/BENCHMARK.md#m9b-acquisition-and-independent-checks) in a new private store. The operator must separately authorize online use. For the bounded M9B run keep identification process-only and out of commands, history, settings and logs. Respect the existing request ceiling across the run, denial stops and rate limits. Reuse captured packages offline. Do not restart the budget, schedule a refresh or send the identification to another service. Report only safe outcomes. A completed command can still contain failed rows. Inspect the manifest before counting any package.

Start with the two Microsoft accessions already identified and a different reporting layout from the panel. Use [the acquisition helper](tools/fetch_pilot.py) and existing readers where useful. Automate discovery and retrieval of the actual primary inline filings and necessary exhibits, taxonomy or linkbase files for the full panel. Company Facts and submission metadata help locate and cross-check reports. Neither establishes the complete filing context.

Honor [SEC access guidance](https://www.sec.gov/about/developer-resources), the configured identification and provider limits. Use permitted local copies first, then bounded, explicit on-demand retrieval. Cache privately, back off on limits, resume individual failures and verify integrity on reuse. Never fabricate contact details or bypass access controls. If online access is unavailable, process previously obtained packages and identify the precise missing input.

For each issuer and cutoff freeze issuer identity, fiscal period, accession, accepted time, public eligibility, amendment chain and scope, source references, hashes and actual retrieval times. Handle partial amendments without discarding unaffected disclosures. Keep retrospective retrieval separate from what was known locally. Demonstrate both vintages for at least two panel issuers, an unchanged offline reread and a recorded outcome for every requested filing. Index links alone do not count.

### M9B-02 Extract contexts

Use available real filing packages immediately, even if panel retrieval is incomplete. Revisit the [existing reader trial](docs/PROVIDER-TRIAL.md) and [reuse assessment](docs/REUSE.md) before writing a parser. Prefer a proven optional reader when it preserves required evidence. Verify extraction against the human-readable statements for at least two different panel issuers and retain the existing amendment control.

Preserve issuer, class, taxonomy namespace and version, concept, original context, period, axes and members, units, scale, sign, rounding precision, nil status and source location. Distinguish unknown dimensions from confirmed consolidated scope. Test a real instance of a difference between presentations. Expose duplicate conflicts and extension concepts without forcing a match. Identify share rights and splits from dated evidence. A single symbol alone cannot prove the common claim.

### M9B-03 Acquire closes independently

Attempt the twenty required issuer and session combinations without waiting for normalization. Implement repeatable retrieval from a permitted zero-incremental-cost source or bulk import of existing permitted records. Verify provider terms for local use and derived outputs. No subscriptions, redistribution, guessed permissions or manual price entry by ticker.

Preserve security identity, source, market session, currency, raw close basis, split history, receipt time and permissions. Check both dates for at least one real panel security against corroborating source evidence. Reject adjusted or ambiguous closes, substituted days, conflicting records and mismatched claims. Prove repeat import and an exact dated join. Record uncovered dates and the next viable source. A missing price blocks the market comparison only. Continue work on forward values.

### M9B-07 Verify context coverage

At [254fce5](https://github.com/prashsub/AccountingForValuation/blob/254fce5757998d02dcbb392159ffe5b989f89791/valuation/coverage.py#L42-L82), the coverage reporter cannot mark `contexts` passed. Connect [inventory evidence](docs/PROVIDER-TRIAL.md#m9b-numeric-inventory) to the reporter through an explicit optional input. Preserve old reports and the existing no-inventory CLI path.

- Bind verified inventory to issuer, accession, eligible filing chain, period, cutoff, captured member hashes and extraction version. Validate the selected scope, dimensions and units against the source. Record which evidence supported the decision. File presence or a priced view alone is insufficient.
- Give the stage explicit pass, withheld, failed and unattempted outcomes. Keep extraction, claim eligibility and valuation independent. Treat missing input as unattempted, unresolved required contexts as withheld and mismatched or corrupt evidence as failed. Preserve independent blockers. A successful context check may coexist with a withheld claim.
- Use the existing Reading International original and amendment privately for an offline control while panel access is pending. Verify eligible contexts, a mismatched accession, a changed hash, missing inventory and repeatability. Preserve the multi-class refusal. Keep both controls outside the panel. Check HTML and JSON counts, individual reasons and IDs on replay. Show panel results only when that issuer's own evidence qualifies. Existing unsupported dates must never turn green by inference.

### M9B-08 Test reuse before adding mappings

Follow the [source review](docs/REUSE.md#m9b-normalization-decision) and the [ten-field audit](docs/PENMAN-AUDIT.md#findings-for-independent-review). Compare the direct path and the existing optional EdgarTools reader with its generic standardization on the same pinned MSFT and TXN annual packages. Use the two benchmark dates and preserve the PG holdout. Try an independent zero-cost comparator if compatible and permitted. Record concrete limits and proceed if optional services or rules cannot be used. Do not build a new parser, broad taxonomy or vendor framework for this trial.

- For each issuer and cutoff record direct, standardized, derived, conflicting, missing and inapplicable outcomes. Account for `minority`, `split`, `issued_shares`, `repurchased_shares`, `oci`, `issues`, `buybacks`, `direct`, `lease_inside` and `lease_outside`. Separate count movements from money. Distinguish a conditional field from a verified zero. Include shared statement totals as controls.
- Trace every proposed match to the eligible original concept, period, unit, sign, scale, dimensions, claim, amendment and statement or note locator. Capture reader and rule versions and whether a company-specific override was involved. Exclude such overrides from automatic coverage. Check cash-flow direction, parent versus consolidated scope, equity movements and any gross versus net differences. Apply the historical cutoff before choosing a revision.
- Save one concise comparison in [the benchmark](docs/BENCHMARK.md) with independently reconciled coverage gains, conflicts, missing evidence, costs, terms and a reuse or rejection decision per field. Keep the full comparison private. Actual filings must drive this decision. A provider feature list cannot close the task.

### M9B-09 Recheck staged evidence

Use the [review and filing references](docs/reviews/7280434/README.md) for M9B-09 through M9B-11. Work offline from authorized captures. Do not access the holdout, refresh filings, infer absent balances, create synthetic examples or change valuation defaults. Each task needs an executable result on actual evidence, a negative control and a reproducible trace. Keep restricted details local. Reuse existing evidence, adjustment, provenance and replay interfaces.

- Run `python -m pytest -q docs/reviews/7280434/acceptance_cases.py` explicitly. Reproduce one pass and three failures at 7280434. Make all four pass and maintain equivalent coverage with the existing suite.
- Revalidate the complete scope review at staged-feed admission before relying on it. Reuse the staging checks. Verify source, class, security, reporting interval, basis, review chronology and cutoff coverage against the document and available proof. Reject truncated, mismatched or expired evidence with a safe reason. Preserve existing accounting errors, valid legacy replay and support for feeds outside this adapter. Distinguish structural verification from validating the contents of a human review.
- Show each independently missing required field with a concrete recovery step. Cover total equity and both lease components individually and together. Test combined blockers, unknown names and redaction in HTML and JSON. Distinguish absent evidence, a missing implementation path and an unsupported financial policy. Inventory the actual producers of required fields including conditional ones.

### M9B-10 Trace common income and ownership

- Use the same presentation-aware evidence path for the two issuers in the review. Verify the basic EPS numerator separately from face income for both years. Prefer existing inventory and available statement roles. If necessary use a versioned reference to a verified local note row with period, units, class, locator and digest. Validate against the pinned source. No free-form amount overrides. Label assisted evidence.
- Prove two equal numerators and two exact signed participating-security bridges. Preserve gross earnings in the equity roll and separate weighted shares from ending shares. Test a removed locator, wrong period and wrong basic or diluted role. An explained allocation still withholds single-class valuation.
- Separate consolidated balance and profit checks from attribution to parent, then common. Check senior interests, NCI and total equity independently. Retain real unresolved or unsupported ownership evidence and identify the precise proof needed. A zero balance residual or an absent tag cannot establish absence of a claim.

### M9B-11 Reconcile distributions and leases

- Reproduce the original note versus equity differences for both years and the changed prior-year comparative with the same generic rules. Preserve signed differences and evidence IDs. Test both processing orders, cutoff selection, immutable replay and removal of later evidence. Distinguish distribution declarations, obligations, payments and entitlement. Reuse the existing settlement logic for supported diagnostics. Tie changes in operating and financial balances and test against a second deduction. If a quarterly control is unavailable locally, identify the missing document and leave that step unverified.
- Trace both lease totals and implement an evidence path for the inside and outside components only where independently sourced. Reject mixed periods, overlapping components, cash substitutions and unexplained residuals. Exercise the unresolved route on the real filings. If no positive allocation exists, report the missing proof and keep that route explicitly unsupported. Reuse existing bounds only as labeled diagnostics. No imputed split.
- Report which evidence changed field coverage and which blockers remain for each date. These diagnostic tasks may finish with documented abstentions after the required real checks. They never satisfy M9B-04 themselves. Retry M9B-04 once after all three tasks pass. Inspect the existing development issuers for a supported pair even if the priced candidate remains blocked. If none qualifies, record the smallest outstanding evidence or proposed policy decision, mark it blocked and stop retries pending new evidence or review.

### M9B-12 Earnings evidence

Follow [ADR 007](docs/ADR-007.md) and the [independent review](docs/reviews/f619c10/README.md). Both M9B-12 and M9B-13 use the installed local workflow with explicit opt-in, the original two cutoffs and existing authorized private evidence. Keep PG sealed. No new financial fixtures, issuer switches, manually prepared feeds, new acquisition or global policy changes. Use the smallest shared layer over verified observations. Retain original evidence and all unresolved fields.

- Reproduce the six independent arithmetic controls. Verify the four real EPS presentations, weighted and closing denominator roles, period, source, precision, signed movements and split basis. Check the two original reported equity component ties from actual evidence. Preserve unidentified rights. A direct presentation tie cannot fill missing competing claims. Show which items are assisted.
- Separately compute the conditional reference from eligible common earnings and period-end shares at explicit research rates. Target both MSFT dates through the generic adapter. Withhold the simple forecast for participating claims, including both TXN dates. Require source-bound, supported class rights. If evidence prevents the positive reference, mark the task blocked with the exact missing locator or conflict and continue independent work. Do not claim a valuation from a test oracle.
- Test actual denominator substitutions, wrong-role and stale evidence, missing rights, mixed vintages, duplicate inputs, nonpositive rates, unavailable or restricted data and replay. Verify the reference and its identity persist unchanged with every quote removed. Avoid double deductions for lease interest and declared distributions. Preserve original operating abstentions and show why earnings persistence is uncertain.

### M9B-13 Price implied earnings

- Independently resolve existing pinned historical closes through the verified market path. Match issuer, common security, currency, raw basis, split history and session. Revalidate evidence and permission for price-derived measures. Never bypass an access flag. No permission means no amount, ratio, derived hint or cached disclosure. Reuse earlier research work when present. A missing forecast does not prevent a permitted price-only calculation.
- On both eligible sessions for the same security, compute the forward EPS hurdle from each explicit equity rate and prove exact repricing before display rounding. A comparison with basic EPS requires separately verified annual facts, comparable units, visible fiscal and price dates and elapsed time. No extrapolated return, implied growth rate, premium, rank or buy/sell label. Do not use a later comparative at the earlier cutoff. Exercise wrong dates, changed sources, revoked permission, absent quotes and replay. If either price cannot be used legitimately, mark blocked and report the missing evidence.
- Present the results in a simple local HTML and JSON view with source references, formula, assumptions and a visible full-model refusal. Verify matching values and statuses on desktop and narrow screens. Count historical evidence, conditional references, reverse calculations and full assessments separately over 20 dates and 10 pairs. Preserve identical default behavior. Report safe counts, test names, version and rollback in the existing benchmark. No private reports, raw closes or quote-derived values in Git.
- Leave M9B-04 blocked until new evidence or an independently reviewed treatment resolves its actual dependencies. Report the smallest outstanding decision and exact evidence required. No repeated unchanged panel attempt or issue closure.

### M9B-04 Normalize reporting differences

Use the M9B-08 decision for each field. Prefer an exact reported observation, then a verified equivalent concept, then a documented derivation from disjoint facts. For an unresolved item check the statement and notes, require a reviewable judgment or withhold. A conflict requires investigation even when a preferred source exists. Keep source IDs, transformation, version, precision and any residual. Preserve existing financial defaults. Never confuse a concept match with evidence of scope, ownership or recurrence.

Apply the same adapter to direct outstanding-share movements and an issued-minus-treasury reconciliation where justified. Respect split basis and time, and keep gross count changes distinct from cash movements. Do not infer a split of lease interest from the total. Connect the selected observations to the existing annual input contract. Prove the first eligible pair through the installed watch command and both forward methods. Prioritize MSFT with the two existing close observations. Require a valid dated claim and permission before pricing. Publish an exact field-level blocker if no pair qualifies. A missing quote alone must not stall forward checks.

Compare actual disclosures side by side before adding a rule. Record the source concepts, contexts, economic meaning, compatibility checks, reconciliation and reason for rejecting alternatives. Use one shared mapping path based on evidence. No company branches, ticker-specific configuration, hard-coded values, extension-name guesses or hand-assembled valuation feeds.

Investigate alternative tags and extensions, combined versus separate line items, signs and scale, calendar versus 52/53-week years, segment versus consolidated totals, equity movements, share counts and operating versus financing items. Verify that components are disjoint before summing them. Never count a parent and its components twice. Preserve absent, nil, inapplicable and explicit zero separately. Keep unsupported cases visible for review. Never plug a difference or silently change financial policy.

Demonstrate at least two materially different real presentations producing reconciled inputs, with source-to-field traces and an independent check against each statement. For each rule show where it applies and where it must abstain. Exercise the existing forward engines independently of quote availability. Record every residual and retain the existing accounting and review gates.

### M9B-05 Expose coverage by stage

Use the real failed panel as the starting case. Show, for each issuer and date, acquisition, context extraction, selection, claim proof, reconciliation, forward value, quote eligibility and priced assessment. Track the quote path separately so an earlier failure cannot hide missing prices. Distinguish failed, withheld and unattempted stages. Show the blocking field, relevant source or missing context, reason and recovery step. Preserve multiple blockers and successful peers on retry.

Report actual counts out of 20 dates and 10 complete pairs. Reconcile counts to individual outcomes and compare the next real run against the recorded baseline. Keep private evidence, raw quotes, provider payloads, identifiers subject to restrictions and generated reports outside Git. Summarize safe evidence in [the benchmark record](docs/BENCHMARK.md).

### M9B-06 Generalize and retry

Follow the [M13 frozen transfer protocol](#m13-05-freeze-and-transfer) for the first PG run. Confirm the first real pair and verify the panel context totals against the underlying inventory records. Expand to a different presentation, then to a third panel issuer reserved before designing the mappings. Apply the unchanged rules to the held-out issuer first. Record the first result, including any refusal. If a rule must change, retain the failure, generalize the rule, retest previous issuers and choose a fresh holdout. Keep the panel fixed.

Run all ten through the same installed command. Demonstrate a reconciled two-date forward pair, different reporting layouts and an independent held-out success. Prove prior-view replay and unchanged rerun. Show priced results wherever authorized quotes exist. If price access is blocked, complete the forward work independently. Keep missing quotes explicit. Publish only safe source references, versions, counts, gaps, recovery steps, reproducible commands and check results. Close #5 only after all M9B tasks have real evidence and the remote checkpoint is verified.

The [full benchmark](#m9-04-benchmark-and-handoff) remains with #3. Retry it automatically after M9B price and filing work. Any remaining gaps keep #3 open. Report the exact acquisition or mapping obstacle and continue independent work. Never count a withheld case, synthetic run or assisted override toward unaided coverage.

## M10 Penman methodology audit

[Issue #4](https://github.com/prashsub/AccountingForValuation/issues/4) covers an independent audit. Neither starting nor closing M10 requires M9B or M9-04. The benchmark retains its own real-company gates. Compare Stephen H. Penman's *Accounting for Value* with the implementation a user actually runs. The audit may add original tests and documentation. Keep production decisions, financial defaults, stored results and existing regression expectations intact.

### Source and scope

- At M10-01, pin the current published implementation SHA, installed version and configuration. Record which real cases were available. Use the existing Costco filing control and Reading International refusal where relevant. State which paths those controls cover. Mark missing real-world verification as a gap. Use this same baseline throughout. If relevant code changes, identify and recheck the affected findings against the newer SHA before reporting them as current.
- On Windows use the owner's authorized, signed-in CUP Reader to examine each chapter in the normal reading interface. Confirm the title and edition. Use the introduction and notes as needed. Record chapter and stable section or page locators where available. The contents page, prior notebook, summaries and existing code cannot establish fidelity.
- Keep reader text, images, tables, worked examples and exports out of the repository, logs and issues. Use original explanations and invented test data. Never extract reader files or work around access controls. If access is interrupted, preserve completed work, record the next chapter and missing access in the existing progress entry, and leave the affected row blocked until access returns. Never mark an unread chapter verified.

### Chapter checks

Use these questions to guide inspection. Determine each actual requirement from the reader. Do not attribute a project convention or an illustrative example to the author as a general rule.

| Task | Chapter | Question to verify in code and user-facing output |
|---|---|---|
| M10-01 | 1 | Which reported fundamentals anchor the assessment, and which inputs depend on forecasts or judgment? |
| M10-01 | 2 | Are the common claim, opening book, earnings, distributions, direct equity movements and residual earnings aligned in time and units? |
| M10-01 | 3 | Which assumptions are held fixed when challenging the price? Does the inferred expectation reproduce the price, and when is it indeterminate? |
| M10-02 | 4 | Can leverage raise equity returns while operating performance stays fixed? Are debt, interest and lease effects counted once? |
| M10-02 | 5 | Does the model distinguish growth from value creation after charging for incremental operating investment? |
| M10-02 | 6 | Can the user see the required return assumption, its uncertainty and the effect of changing it? |
| M10-02 | 7 | How much of the comparison depends on growth, persistence and continuing value? What would reverse it? |
| M10-03 | 8 | How are recognized remeasurements treated in book value and subsequent earnings? Where could double counting occur? |
| M10-03 | 9 | Can the analyst trace reported amounts through normalization, challenge a classification and reverse a judgment? |
| M10-03 | 10 | Does the final report distinguish what is known, assumed and unresolved, including reasons to withhold a conclusion? |

### Financial metric definitions

As M10-01 through M10-03 examine the chapters, maintain one financial metric dictionary inside `docs/PENMAN-AUDIT.md`. Define each material measure used in an audited calculation or report once and reference its stable ID from relevant chapters. Keep the definitions in original words and link to the authoritative implementation. This is documentation and verification work only.

For each definition record the following, grouping shared conventions where useful.

- Stable ID, display name, definition version, economic meaning and classification as reported, adjusted, assumed, calculated or market-implied.
- Equation or derivation, source fields and dependencies, sign, currency, scale, units, issuer or claim scope, period, denominator timing and aggregation rule.
- Applicability, missing or invalid input behavior, relevant chapter locator and any project-specific convention or departure. Mark a missing implementation explicitly.
- Implemented path and function, consuming output, and an existing check or an independent calculation from a permitted real case. If two paths disagree, record the difference and its consequence.

Trace at least common book value, residual earnings, net operating assets, after-tax operating income, return on net operating assets, residual operating income, free cash flow to the firm, per-share value and market-implied operating income. Check opening versus average capital, ending versus weighted shares, and reported versus implied profit. Explain how to recompute a ratio at the intended scope. Keep unsupported concepts visible as gaps without introducing a new calculation.

At M10-04 check that each material metric maps to a definition or documented gap, references resolve and one shared measure is traced from available real inputs through two consumers or its precise evidence gap is documented. Record any discrepancy for review. Preserve the reader restrictions and existing financial defaults.

### Evidence and closure

Maintain one concise `docs/PENMAN-AUDIT.md` as the work proceeds. For each chapter record the source locator, principle in original words, applicable path and function, observed output or test, disposition, and investor consequence. Separate supported, partial, divergent, missing and out-of-scope behavior. Explain any noncomputational principle through a concrete report or workflow check, or justify why it has no implementation implication. Distinguish intentional extensions and approximations from defects. Check the live watchlist as well as the individual calculation functions. A formula in documentation alone is insufficient.

For material calculations derive expected values independently from permitted real observations where available. Reuse sound existing tests for regression checks. Do not create new synthetic company examples or infer empirical validation from them. Where real inputs are missing, document the limitation and continue the source and implementation review. Include a normal case and a counterexample or boundary where applicable. State units, timing, assumptions and tolerances. Compare against actual results, including withholding behavior. Distinguish agreement between engines from evidence of fidelity to the source. Preserve evidence of any discrepancy through a reproducible diagnostic with expected and observed values. Never bless a known error as the expected result or weaken a passing test.

At M10-04 account for chapters 1 through 10 explicitly, check all evidence links, run the applicable public and installed-wheel checks and link the report from [methodology](docs/METHODOLOGY.md). Summarize which conclusions are justified and rank gaps by impact on eligibility, value, implied expectations or interpretation. Identify the smallest next correction and a regression check for each material gap. Use the existing queue for actionable follow-up and independent review for financial changes. Keep one sprint issue. Close it only after publication is verified and all chapters were actually examined. Findings may remain open. Audit completion conveys no approval of financial defaults or blanket fidelity claim.

## M11 Intrinsic value and entry price

Use the [review and source comparison](docs/reviews/2f939df/AFV-Penman-Normalization-Review.md), [earnings decision](docs/ADR-007.md) and [purchase policy](docs/ADR-008.md). These additions are opt-in. Keep the [original benchmark](docs/BENCHMARK.md#bounded-retry-after-annual-review) and M9B-04, M9B-06 and M9-04 criteria unchanged. Reuse the existing watchlist tracker. The [backlog](BACKLOG.md) alone controls order and state.

Use real evidence at 2025-12-19 and 2026-12-18. Work offline with the [captured events](docs/BENCHMARK.md#material-event-validation) in fresh private output directories. No other financial downloads or new quotes, new financial examples, issuer-specific rules, generated feeds from the memo or PG inspection. A real company's name below identifies a regression case only. Work through independent rows even if missing quarterly or market access blocks another row. Never mark a positive case complete on a refusal or an arithmetic test alone. On a block, record the exact missing item, the command to resume and the smallest decision needed.

Keep changes within the existing package. Retain legacy readers and default behavior. For each affected output check source and installed-wheel behavior, removal of a required input, historical replay, access restrictions, redaction and a real counterexample. Run the [public commands](#public-commands), boundary checks and all archived suites explicitly with `python -m pytest -q --import-mode=importlib docs/reviews/a2b4d59/acceptance_cases.py docs/reviews/1676988/acceptance_cases.py docs/reviews/7280434/acceptance_cases.py docs/reviews/f619c10/acceptance_cases.py docs/reviews/95a5563/acceptance_cases.py docs/reviews/4c63284/acceptance_cases.py docs/reviews/10310c9/acceptance_cases.py docs/reviews/a85733e/acceptance_cases.py docs/reviews/a3d1fcf/acceptance_cases.py`. Record safe counts, method versions and evidence in the existing progress and benchmark documents. Keep notices and source rights separate from data permissions.

### M11-01 Reuse

- Compare pinned EdgarTools generic candidates and the five additional company-fundamentals dictionary matches from Appendix A with the existing selector. Focus on treasury shares acquired, common treasury shares, new issues, repurchased shares and finance lease interest paid. Never substitute a payment for an expense. Use pinned source files read-only, with no financial uploads or execution of unreviewed code. Keep external checkouts out of Git.
- Limit the first comparison to the four already reviewed annual inventories and their original accession-specific statement or note rows. Record correct new selections, existing coverage, misses, conflicts, bad automatic acceptances and manual steps by date. Test a claim or direction mismatch and a later comparative. Keep labels, dimensions and signs. Stop any automatic adoption on a wrong acceptance.
- Report a reuse, retain or reject decision for each candidate with license and lineage. No improvement is a valid measured result. Use SECFSDS or XUSSS only where applicable local sources and terms are verified. Avoid broad mapping work, new dependencies or unrelated framework changes. Record an upstream candidate without contacting maintainers.

### M11-02 Materiality

- Give each output its required evidence and an explicit refusal reason. Exercise unknown, unsupported, conflicting, direct, derived and estimated inputs. Keep provenance, time, units, scope, signs, duplication, access and security identity mandatory wherever relevant. No generic percentage waiver. A missing split of lease costs affects the operating adjustment, while a verified EPS disclosure survives.
- Retain exact amounts and original residuals. Use documented precision intervals only for comparable items. Keep equally precise conflicting duplicates unresolved. Reproduce the two Microsoft dividend vintages and sign reversal. Distinguish the small disclosure difference from the entire payable and the price entitlement question.
- Quantify one-time and persistent exposures separately in comparable units. Combine interacting changes without double counting. Exercise a bounded uncertainty, an unbounded exposure and a judgment reversal. Show warnings on independent outputs. Withhold any conclusion that cannot be supported across the stated evidence bounds. A projected downside scenario is distinct from a data integrity failure.

### M11 quarterly acquisition

**Closed for further use.** This historical record does not authorize another request. See [reported intake](docs/BENCHMARK.md#annual-common-allocation). Any extension requires explicit owner scope.

24 December 2026 · The owner authorized Windows Codex to reuse the existing private SEC contact for this M11 run. This exception supersedes the earlier local-only instruction for missing items in the following two Microsoft packages only (CIK 0000789019). No future or standing permission follows from this record.

| Quarter ended | Accession | Primary filing |
|---|---|---|
| 2025-09-30 | 0001193125-25-256321 | [10-Q](https://www.sec.gov/Archives/edgar/data/789019/000119312525256321/msft-20250930.htm) |
| 2026-09-30 | 0001193125-26-436133 | [10-Q](https://www.sec.gov/Archives/edgar/data/789019/000119312526436133/msft-20260930.htm) |

- Check private holdings and verified receipts first. The shared intake for M11-04 and M11-03 may run once before the ownership checks. Fetch only missing primary documents and necessary directly referenced SEC filing components within these accessions. Stop when sufficient. No crawling, other periods, expanded issuer downloads, unrelated exhibits, quote requests or new providers.
- Apply a **30-request aggregate ceiling** across both packages, including failures, retries and resumed processes. Use a private count saved before each attempt. The general capture default is higher and resets on construction. Constrain it for this run without changing global defaults. Reuse existing direct SEC checks, pacing, backoff and denial stops. Do not follow redirects or bypass a refusal.
- Use the existing contact only for SEC identification via the local process environment. Never print, pass on a command line, store in the project, log or commit it. Keep raw files, receipts, counters and reports private. Verify issuer, accession, form, period, filing availability, source identity, hash and integrity. Preserve originals. Reuse verified captures offline for all tests and replays.
- If the contact is unavailable, remaining budget is uncertain, access is denied or the cap is reached, stop online work. Record a sanitized reason and continue independent local tasks. Report aggregate requests and missing roles. End permission once intake is complete or this run ends. Acquisition alone cannot complete either task. Keep all valuation and review gates intact.

### M11-03 Earnings quality

- Start with the [primary quarterly roles](docs/reviews/95a5563/README.md#quarterly-roles-and-recurrence). Inventory permitted private copies by accession and digest. Validate the period header and original column position before reading each cell. Reject absent, shifted, duplicate or conflicting amounts. Verify common numerator roles and any allocation separately from investment adjustments. Reconcile both the signed changes and reported-to-adjusted subtotals. Test removal of the required source, reversal and time isolation. If inputs are missing, list exact accessions and roles, preserve the verified subset and block. No feeds derived from this review.

- Select comparable annual and interim filings available at each cutoff. Reuse existing interim and observation code. Compute trailing common earnings as annual plus current interim less prior comparable interim. Check comparable weeks, scope, currency, reporting revisions and publication times. Reconcile period flows and stock dates separately. Never sum overlapping YTD flows or quarterly EPS.
- Verify the Microsoft controls of USD 104,912m and 142,631m from supported local evidence. Check closing versus weighted shares. At the later cutoff reproduce the signed after-tax investment effect of USD 8,256m and the separate USD 134,375m sensitivity. Trace each component and prevent later explanations from entering the earlier decision. These are independent checks, never runtime constants. If the local package supports only part of the calculation, preserve those results and record the missing proof.
- Preserve original earnings, the issuer adjustment and the analyst scenario separately. Show what would have to recur, corresponding asset and tax treatment, and undo the judgment. Keep annual-only results available with their actual age. No automatic assumption that all unusual items vanish.

### M11-04 Common equity

- Implement [ADR 009](docs/ADR-009.md) alongside the legacy parent result. Prove the route can succeed with source-bound, dated evidence. Distinguish reported common allocation from eligibility to forecast. Reject a stale incorporation, substituted security, altered source or unresolved allocation. Demonstrate both real dates with a verified class and a real competing-rights refusal before closing. If proof fails, identify the exact remaining right, affected balance or cash flow and required source. Never promote an arithmetic control.

- Establish parent and common book, class rights, split basis, equity changes and share movements on both dates. Where direct affirmative evidence supports the same common claim, demonstrate a separately named evidence path using the actual statement, note and class locators. Check preferred, temporary, participating, convertible and minority claims. Absence of a tag, EPS equality and balance by subtraction are insufficient. Do not infer a missing zero.
- Require an independent tie of reported equity components, gross share rolls and direct movements, including OCI, compensation, distributions and retirements. Preserve the original operating gate. Prove that suppressing a necessary rights reference prevents common valuation.
- Verify both TXN two-class reconciliations. Keep gross earnings and basic allocations distinct. Withhold single-class forecasts on unresolved participation. A second issuer with adequate evidence can demonstrate a supported route if the first is blocked. Record the remaining MSFT evidence gap separately.

### M11 event acquisition

**Completed and closed.** The [capture record](docs/BENCHMARK.md#material-event-validation) supersedes this historical intake instruction. Remaining capacity is not permission to make more requests.

24 December 2026 · The owner explicitly authorized Windows Codex to reuse the existing private SEC contact once for the missing Microsoft documents below, plus only the necessary directly associated SEC exhibits of the five 2026 filings. The owner separately included the two 2025 documents in this same extension. This supersedes earlier local-only restrictions solely for these items. No new grant arises from reading this file.

| Accession | Primary document within the accession | Purpose |
|---|---|---|
| 0001193125-25-311196 | `d34077d8k.htm` | December 5 plan approval, filed December 8 |
| 0001193125-25-245150 | `d908201ddef14a.htm` | Referenced October proxy, Proposal 4 and Appendix A |
| 0001193125-26-436149 | `msft-20261028.htm` | Segment recast |
| 0001193125-26-437008 | `d150456d424b2.htm` | Preliminary supplement |
| 0001193125-26-439794 | `d799291dfwp.htm` | Pricing |
| 0001193125-26-442618 | `d150456d424b2.htm` | Final prospectus supplement, distinct from the fee exhibit |
| 0001193125-26-447173 | `d178557d8k.htm` | Issuance, including supplemental indenture `d178557dex41.htm` as needed |

- Use CIK 0000789019, direct SEC Archives only. Check existing verified private holdings first. No other accessions, provider calls, quote refreshes, contact discovery, unrelated exhibits or broad searches. Identical filenames in different accessions must never collide. The [review](docs/reviews/4c63284/README.md) supplies source pointers and checks only.
- Keep **one cumulative cap of 30 requests** including the earlier four. At most 26 further requests across both years, all attempts, retries, workers and resumes. Read the existing private counter, honor any higher usage and persist the debit before each attempt. Never reset on restart. Stop on an uncertain budget or exhaustion. Fetch only what is missing, then switch offline. This one-time authority ends when intake is complete or this run ends.
- Apply the previous intake controls for process-only identification, direct access, pacing, backoff, denial stops, receipts, hashes and private storage. Never print, log, commit or put contact data on a command line. Do not bypass an unavailable contact, refusal or network restriction. Verify identity, source, availability, version and integrity before parsing. Keep raw files, extracted text, private manifests, counters, receipts and outputs out of Git. Record aggregate usage and safe findings only.
- The intake may run during M11-10 for reuse in M11-05. If access fails, continue offline with permitted evidence. Keep exactly which accession or term is required visible. No result, classification, policy change or release is authorized merely by acquisition.

### M11-10 Intervening events

- Reproduce the [stock plan failure](docs/reviews/4c63284/acceptance_cases.py) before editing. The observed December 2025 approval must never be cleared by 8-K item numbers, an event list digest or a nonempty note alone. Validate issuer, class, accession, original availability, referenced document identity and dated disposition. Apply the rule by economic effect without issuer switches. Reject missing, changed, stale, future or unresolved evidence. Preserve earlier eligible annual facts.
- Model separate states for arithmetic replay, an analyst experiment and eligibility for a purchase screen. Missing terms must prevent a supported or conflict-free flag on a new decision. Preserve frozen historical outputs under their original version. Show the specific missing source or effect in CLI, JSON and HTML. Do not require private downloads to repair this validation defect.
- Run all archives unchanged. Prove the red case turns green, the two independent dividend calculations still agree, and suppression of terms prevents price eligibility. This task covers validation and replay only. Positive evidence on both real dates remains mandatory for M11-05.

### M11-05 Intrinsic value

- Apply the [forecast review](docs/reviews/4c63284/README.md) to both dates. Resolve the December 2025 award changes separately from the 2026 segment recast and debt issuance. Test the retirement cost proxy against separately modeled withholding. Distinguish new grant capacity from shares issued. Preserve an unresolved state if primary evidence is unavailable.
- Distinguish preliminary, pricing, definitive and issued terms by accession and content. Count the financing once. Require a supported positive event path. Reconcile face, proceeds, discounts, cost, debt and equity. Quantify the effects on stub and forward earnings, including carry, deployment and taxes. Recheck after removing the final terms or changing the accession. Do not silently use reporting-date inputs for a December screen. Report missing evidence precisely and block if either date remains unsupported. Use permitted holdings only unless explicitly authorized by the owner.

- Verify any [interim equity movements](docs/reviews/95a5563/README.md#a-separate-bridge-through-the-valuation-date) through the last supported anchor. Distinguish dividends declared from paid. Cover the remaining time to the quote without hindsight. Require a documented treatment of awards and other claim effects before a per-share output.

- Use the existing equity kernel for an explicit, price-independent residual earnings forecast. Require documented, versioned assumptions grounded in contemporaneous evidence. Forecast at least two years of opening common book, earnings, payouts, net issuance or repurchase, other direct movements, ending book, capital charge and residual earnings. Reconcile opening to closing balances and handle dilution once. No unexplained balancing entries or silent annualization.
- Run downside, base and upside paths. Challenge growth against reinvestment and incremental profitability. Include fade or expiry alongside a supported continuing case. Distinguish equity and operating rates, enforce convergence, quantify terminal dependence and verify a matched distribution bridge. Show what drives differences. The repeated-earnings control cannot qualify.
- Demonstrate an eligible pair on two dates. Use M11-03 when supported. An annual-only forecast needs an explicit, supported bridge through the valuation date, including known material interim events and distributions. Otherwise label it as of its actual anchor and withhold any later comparison. Removing or changing the market price must preserve the forward scenario identities and values. Only then run an optional inverse, require repricing and keep unidentified expectations unavailable.

### M11-06 Purchase screen

- Implement [ADR 008](docs/ADR-008.md) independently of provider code. Work on policy and refusal checks even if a full model is still blocked. Use existing public controls or permitted real evidence for boundaries. A complete demonstration needs two eligible, dated M11-05 results and their compatible, permitted closes. Integrate when available. Keep this task blocked if that proof is missing.
- Check price just below, equal to and above the ceiling, a discount to the base value that fails the cushion, a premium, absent or invalid margin, explicit zero, invalid range, restricted price, stale quote, wrong class, changed split and unsupported assumptions. Exercise strict precision at the boundary. Do not tune the scenarios to obtain GO. A genuine NO-GO is a valid demonstration. When no personal margin is specified, use an explicitly labeled 20% test policy for the demonstration only. The ordinary view must leave the personal screen unset until configured. A price-only or margin-only edit must reuse the forward values.
- Show the investor the intrinsic range and base, dated market price, signed discount, chosen margin, ceiling, decision and what would change it. Separate required EPS and implied residual growth from forward value. Explain both dates and isolate updates to evidence, judgments, forecasts, price and policy. Match CLI, JSON and HTML on desktop and narrow screens. Count research, supported valuations, screens and legacy panel results separately. Withhold derived disclosures on permission loss.

### M11-07 Operating cross-check

- Review the Microsoft restricted supplier investments across both asset lines, other investment balances and related income. Check operational need, restrictions, ownership, taxes and treatment of the corresponding obligations. Never add a holding twice or presume every short-term investment is excess cash.
- Keep declarations, payable balances, entitlement, settlement and the comparative revision separate. Verify conservation of net value on supported simultaneous cash and liability settlement. Compare operating lease treatment with disjoint expense locations if available. Use the existing Costco bounds outside the panel. Reject double deductions and counterfactual point allocations.
- Reconcile residual operating income and FCFF under matched economics where supported. Otherwise provide a tested, dated explanation of why this route still abstains, with results from the real controls. A supported diagnostic can finish this row. Only the original gates can establish panel eligibility. Document the smallest new evidence or treatment for independent review before another M9B-04 run.

### M11-09 Rate replay

Reproduce both failures in the [independent cases](docs/reviews/95a5563/acceptance_cases.py) first. Preserve distinct accepted rates exactly through validation, canonicalization, storage, forward and reverse calculations. Reject duplicates and unsupported magnitudes without silent rounding. Isolate precision, rounding and traps locally. Preserve ordinary stored results and verify replay with changed caller settings. Include the observable report and stored identity, original denominator controls and all archives. No global context change, new issuer data or edits to archived cases.

### M11-08 Independent review

A separate reviewer verifies the published SHA, methods, assumptions, data rights and claim evidence. Reproduce both dates, the price boundary, one judgment reversal and a real withholding case. Confirm that historical outcomes and the original ten-company metrics remain intact. Report unsupported cases and remaining model risk. This gate does not approve trading, default policy changes, broader rollout, licensing or deployment.

## M12 Methodology challenge

Start automatically after M11-06 demonstrates the two Microsoft dates. Verify the published pair first. An alternative issuer cannot substitute. M11-08 remains independent. Experiments can run while it is pending. Do not promote a method, assumption, investment rule or release by completing these tasks. Apply the existing M11 tests, installed workflow, private evidence and replay requirements throughout M12 and M13. Reuse the existing issue trackers, progress log and benchmark.

### M12-01 Reproduce and attribute

- Freeze each as-of snapshot, source and method versions, class, economic claim, decisions and assumptions. Reproduce the two supported forward ranges without a quote and restore the earlier result after the later evidence has been loaded. Test quote removal and quote-only changes. Record whether each input was reported, inferred, an explicit analyst election or unsupported.
- Use the [Penman audit](docs/PENMAN-AUDIT.md) and [independent forecast review](docs/reviews/4c63284/README.md). Trace opening common book, economic earnings, charges, payouts, share changes and continuing value. Distinguish identities, project choices and unsupported judgments. Check per-share values with a separate dividend calculation using the same economics, within one cent. Reconcile each value to its parts before rounding.
- Explain both the within-date price gap and the between-date change. Separate new disclosures, timing, investment election, financing, dilution, forecast revisions, market movement and interactions. Show a like-for-like bridge where supported. Leave any residual visible. Never treat a September reconstruction as a December valuation. Record supported and unsupported claims before moving on.

### M12-02 Challenge the economics

- Lock the original forward cases and predeclare evidence-based alternatives before using market prices. Test hurdle, duration of competitive advantage, payout, reinvestment and incremental returns individually and jointly. Compare finite fade, expiry and persistence. Distinguish fixed operating paths from terminal income that resets with the rate. Quantify the effects of award replacement, investment gains or losses, financing and intangible investment where supportable. For any R&D capitalization sensitivity reconcile opening assets, amortization, taxes, income and book. Preserve reported GAAP. Do not invent missing history.
- Compare residual earnings and net distributions under matched assumptions. Where available compare independent operating residual and FCFF paths with a documented bridge to common. Explain method disagreement or the precise missing inputs. Avoid treating equivalent accounting identities as independent evidence that the assumptions are realistic.
- Only after freezing the forward results, solve a separate price-implied question at each eligible close. Vary one identifiable assumption at a time, hold others fixed, state economic bounds and reprice to one cent before display rounding. Identify multiple solutions, no admissible solution and non-identifiability explicitly. Do not force a root. Distinguish implied expectations from predictions.
- Report what would reverse the demonstration decision, whether that change fits contemporaneous evidence, a counterargument to the base case and the strongest unresolved uncertainty. Match CLI, JSON and HTML. Verify that the inverse cannot alter the original forecast. Document findings for independent review even when the challenge contradicts the original thesis. Two observations cannot establish predictive accuracy.

## M13 Provider reuse and coverage

Start after the Microsoft demonstration, independently of M12 results or M11-08 adoption. Run in planner order and continue independent rows when blocked. Follow [ADR 010](docs/ADR-010.md). Use existing authorized offline captures and permitted local exports only. No new contact reuse, external financial requests, accounts, spending, raw-data publication or provider dependency in the default installation. No new synthetic financial examples or issuer-specific runtime logic. Retain private data and evidence restrictions from M9B. Work on the fixed [panel](examples/panel.csv) at the original cutoffs of 2025-12-19 and 2026-12-18. Keep PG sealed through M13-05.

### M13-01 Common inputs

Inventory actual data consumed by statement reporting, common earnings, each forward engine, reverse analysis and price screening. Tie each field to its definition, source, eligible period, unit, claim, reconciliation and consequence if missing. Separate universal inputs from conditional disclosures, optional diagnostics, judgment and forecast choices. Mark absent, nil, explicit zero, inapplicable, conflicting, restricted and unsupported distinctly.

Run a baseline on the nine development issuers and both dates. Count each required field once per issuer, date and use. Publish denominators, coverage and effort by stage. Identify whether each miss belongs to access, historical vintage, source data, mapping, accounting, claim rights, method assumptions or price matching. Preserve the same comparison population for subsequent runs. Do not count a mapped label as a verified value.

### M13-02 Run normalized statements

- Implement an actual provider-to-snapshot route. Compare A, the original filing path, B, complete standardized statement output from an available upstream normalizer, and C, B with targeted evidence for exceptions. Feed all three through the same selection, checks and financial calculations. Run the upstream software on real inputs. A dictionary scan, reformatting AFV's own selected values or describing an API cannot close this row.
- Include a portable local file adapter for independently supplied normalized statements. Exercise a genuine independent export when already permitted. If unavailable, identify the missing export or rights and mark that comparison untested. Continue B and C with a pinned, executable offline upstream library on original captures. Never describe this as independent vendor validation. Keep source availability and package adoption separately reported.
- Test income, balance sheet and cash flows, plus equity changes where available, on two materially different issuers over both dates. Preserve point-in-time vintages, periods, currency, scale, sign, scope, share basis, source IDs, transformations and permissions. Validate stock versus flow, quarterly versus cumulative, gross versus net and entity versus segment. Reconcile independent totals and material components. Challenge amendments, duplicate concepts, lost dimensions, restated history, restricted inputs and conflicting sources.
- Count fields accepted directly, corroborated, derived, rejected and missing. Measure incorrect acceptances, missed valid facts, exception lookups and avoided work. No known material false acceptance can enter the promoted path. Demonstrate provider substitution with unchanged economic outputs where inputs agree and trace every material disagreement. Use verified reusable fields in the installed workflow, or document a reproducible rejection per field. Retain prior readers and prove rollback.

### M13-03 Portable valuation

Prove a company can supply common fundamentals without reproducing one issuer's note text, investment adjustment, particular equity plan or dividend calendar. Move source-layout parsing to adapters. Keep the existing experimental method intact. Make legacy replay independently callable so failure of an unrelated experiment cannot veto another otherwise supported engine. Test which assumptions actually apply, including no applicable special investment, no payout, net issuance, declining growth and different treasury or award presentations, only where real evidence supports them. Absence alone never proves inapplicability. Do not force a positive spread or project an unsupported claim.

Demonstrate the same financial contract on two different presentations outside the original single-company path, with explicit source traces and a real refusal. Preserve TXN participation safeguards and Costco history. Show one additional issuer completing at least a reconciled common earnings or book result through the shared path. Keep method-specific failures independent. A priced decision still requires all applicable evidence. Identify the next missing disclosure when no model qualifies.

### M13-04 Development panel

Use one installed command, the published panel identities, the two cutoffs and no issuer routing. Run all nine development issuers on both dates. If other M13 work is blocked, use the strongest available paths and retain every missing arm. Show 18 attempted dates out of 20 and nine attempted pairs out of ten. Mark PG as reserved without loading its evidence. Never inspect the reserved issuer in a cross-company export. Require a segregated development subset if needed.

- Return the highest supported result for each issuer. Distinguish reconciled statement fields, basic common metrics, conditional research, a price-free forecast by engine, matched price and a policy decision. Missing quotes do not block forward work. A refusal or flat earnings reference is never a completed valuation. Keep the M9 operating benchmark distinct.
- Compare against M13-01 with identical inputs and denominators. Count unassisted, analyst-assisted, withheld, failed and unattempted rows separately. Count an issuer-specific memo, manual mapping, source pick or judgment as assistance. Report total and median active minutes, number of interventions, code/config changes per added issuer, reuse rate by required field, false acceptances, unresolved conflicts, missing data rights and the top recurring causes. Report unmeasured effort as unknown. Include a before/after example where real data supports it.
- Address the largest shared blocker before isolated exceptions. Prove each new rule on a materially different presentation and a case it must reject. If validation is unavailable, keep it experimental. Re-run all affected issuers and show an unchanged offline rerun, amendment isolation, rule rollback and failures confined to the affected output. Retain private evidence locally and publish only safe aggregates, source pointers and commands.
- This row closes the measurement exercise only. Report explicitly how many non-Microsoft companies reached each stage without assistance. Zero improvement is a finding, never evidence of successful transfer.

### M13-05 Freeze and transfer

Re-run the development comparison after M13-02 and M13-03. Require successful end-to-end ingestion of standardized statements, statement controls across multiple presentations and a non-Microsoft issuer with independently verified results on both dates at least through the common metrics stage. Freeze the adapter, rules, assumptions, method versions, dependency versions and their hashes before any held-out execution. Record which fields use upstream data, which require targeted verification and which remain unsupported. Prepare a one-command, no-code onboarding example using an actual development company. Unknown inputs must result in a specific gap, never an issuer-specific code path.

1. Compare the evidence with [M9B-04 attempt 2](docs/PROGRESS.md#m9b-04-attempt-2). For each outstanding claim, distribution, lease or operating classification dependency, cite what changed and the effect. Only when new verified evidence or an independently reviewed treatment resolves the relevant blockers, restore M9B-04 from blocked to todo with its original prerequisites and record the reason. This conditional resumption is part of this handoff. An equity forecast alone cannot reopen it. Otherwise retain the block and specify the minimum missing evidence without another unchanged retry.
2. Once the original M9B-04 proof and all M9B-06 prerequisites pass, use M9B-06 for the first frozen run on PG using existing permitted holdings. Preserve its first result, including a failure, before any tuning. Then run the same installed workflow on the original ten companies, both dates, with the M13 measures. If rules change, preserve the original failure and follow the fresh holdout requirement. Never replace a company in the ten. Keep the original M9-04 tests and issue closure conditions.
3. Before declaring the approach scalable, document the next unseen cohort selection and predeclared evaluation criteria. Cover reporting differences, loss makers, regulated financials, foreign issuers, complex securities and delisted names where supported by evidence. No new acquisition or deployment is authorized. Report observed support by class, failure and intervention rates, and how to add another provider or method without editing the other. Never claim universal support from the ten.

M13-05 closes the freeze and readiness assessment. It cannot close the transfer or priced benchmark. Use [#5](https://github.com/prashsub/AccountingForValuation/issues/5) for statement coverage and [#3](https://github.com/prashsub/AccountingForValuation/issues/3) for the watchlist. Reuse the existing implementation log. Keep all current review and owner decisions intact.

## M14 Transfer beyond Microsoft

Start from [the independent review](docs/reviews/10310c9/README.md) and the M13 freeze. Apply the [existing controls](#m11-intrinsic-value-and-entry-price) to each change. Use only existing permitted local captures, installed tools and real cases. No requests for filings, prices or provider data, contact reuse, new spend or synthetic companies. Keep PG sealed. Preserve original artifacts and the frozen rules. Isolate experimental changes by version and opt-in. Compare against the freeze on all affected development dates. A candidate version cannot silently replace a held-out test version.

Work one eligible row at a time. Record a concrete obstacle, the highest supported output and minimum remedy for a blocked task, then move on. Reuse the current issues, log and commands. Do not wait for independent review to run unrelated experiments. Keep all financial defaults and approval rights unchanged.

### M14-01 Blocking inputs

- Reproduce 846 slots and the 367/174/305 split across 18 dates. Check the 32 candidate keys and 15 exclusions against code. Account for 152 of 174 fallback slots outside that mapping. Distinguish mapping exclusions, unsupported provider scope, missing disclosures, contextual conflicts and alternate presentations. Missing and inapplicable are distinct. Report the denominator for every rate.
- Use M13 common inputs to compute the smallest unsatisfied sets for each output. Respect alternative evidence routes. Rank shared fixes by additional issuer-dates and complete pairs they could unlock, counting each once. Verify by removing and restoring real observations. Keep conditional estimates, priced decisions and M9 operating eligibility separate. Report any change to M9B-04 evidence against its original criteria. Retain the block unless the M13-05 resumption test passes.

### M14-02 Provider reuse

- Choose safe high-impact fields using M14-01. In the installed opt-in path load real normalized records first. Validate historical lineage, rights, scope, units, sign, presentation, amendments and independent totals. Read the original only for required verification or specific exceptions. Never accept a broad label or infer zero from absence. Keep ambiguous facts unresolved. Preserve the original comparison as a separate offline control.
- For two contrasting issuers at both dates prove by instrumentation that a supported output succeeds with the redundant full native extraction disabled. Include upstream parsing, caches, targeted reads and manual steps in the accounting. Separate avoided duplicate reads from net savings. Compare with the frozen result, test affected real conflicts, revocation, amendments and fallback, then restore the old route. Any unexplained material difference or false acceptance blocks promotion. Report zero savings honestly. If nothing is replaceable leave the task blocked and continue M14-03.

### M14-03 Second issuer

- Run both CAT and CVX through the same installed workflow and select by completeness of evidence before considering value. Attempt both annual dates for each, then run across the nine development companies. Aim for at least one additional complete pair. This task can use the existing verified path independently of M14-02. Use no ticker-specific branches, issuer templates, fresh quotes or bespoke code. Count all manual input separately.
- Separate common forecast requirements from optional tax adjustments, award treatments and financing events. Require positive evidence for non-applicability. Preserve TXN participation and all existing claim, distribution, dilution and cutoff safeguards. Do not copy Microsoft economic parameters into a new issuer by default. Document support for each assumption and independently reconcile opening book, common numerator, capital charge, payout, reinvestment, share basis and terminal economics.
- Require two quote-free, as-known annual anchors for one further issuer, a supported opt-in range with an independent dividend reconciliation within one cent, sensitivity, exact offline replay and a withdrawal test. Label the economic date and when the filing became knowable. Keep later decision-date comparisons withheld without intervening evidence. No credit for a flat reference, refusal or single date. Preserve both Microsoft results, Costco and excluded cases. Publish only safe aggregate changes and reproducible commands.

### M14-04 Growth challenge

- Keep the original 108 cases and all forward values unchanged. Reproduce expiry, fade and flat persistence while holding the explicit path and financing fixed. In a separate optional reverse calculation use the [review equation](docs/reviews/10310c9/README.md#what-changed-in-the-valuation) and the existing permitted matched prices. Show the year-six start and the growth of residual earnings after the equity charge. Do not equate this with EPS growth, investor beliefs or a forecast.
- Require a unique admissible solution, positive economic base, growth above minus one and below the hurdle, stable precision and repricing within a cent. Withhold on missing rights, invalid inputs, singularities or failed repricing. Compare with a finite competitive advantage period and explicit reinvestment, incremental returns, payout and book continuity. Explain feasibility or identify unsupported assumptions. Removing quotes must remove only price-dependent results. Never calibrate a forward value to a close.

### M14-05 Review evidence

Use an isolated copy of the original 10310c9 checkpoint. Reuse existing private replay instructions and receipts. Verify both cutoff manifests, claim and corporate events, source rights and offline wheel replay. Exercise evidence removal and restoration, permission withdrawal, one judgment reversal, TXN refusal and both sides of the unrounded entry threshold. Distinguish source evidence from analyst assumptions about award replacement, financing deployment and terminal returns. Provide a reproducible local route for an independent reviewer. Keep restricted material, paths, receipts, hashes of private inputs and prices private. Record only safe results and any missing proof. The implementation agent cannot close M11-08. No approval follows from preparing these checks.

## M15 Annual evidence and transfer

Follow the [independent review](docs/reviews/a85733e/README.md), [M14 protections](#m14-transfer-beyond-microsoft) and [common ownership decision](docs/ADR-009.md). Work offline with permitted material already on hand. No new data access is granted here. Keep private evidence out of Git. No spending, PG access, policy changes, additional synthetic companies or changes to independent archives. Use the existing issues and progress log. Preserve all frozen methods and historical artifacts. Version new outputs, compare source and isolated wheel, run planner, boundaries and every archive. Reproduce the new failure before repair. Record any remaining failure and never describe a failing suite as passing.

Run one eligible automatic row at a time. If blocked, record the missing proof and continue the independent rows. Keep M11-08 with the independent reviewer and M9B-04 under the original operating rules. New work must not turn an annual estimate into a dated recommendation. No repeated M14-03 attempt with unchanged evidence.

### M15-01 Filing coverage

- Reproduce [the withdrawal failure](docs/reviews/a85733e/acceptance_cases.py). Check the submissions vintage and declared older file ranges before trusting a negative search. Cover class history from the applicable instrument through both endpoints, including pre-opening amendments, and intervening events through cutoff separately. Apply original availability rules. Track which dates and evidence each conclusion covers.
- Use one coverage check for rights and events. Verify issuer, source binding, interval, all required local pages, accession identity and duplicate conflicts. Reject unknown coverage, stale or malformed manifests and unavailable overlapping history. Ignore provably irrelevant pages. Do not treat a sparse period as proof of missing filings or invent daily filing requirements. Test a nonempty recent block with an overlapping unavailable page, restoration, boundary filings, conflicting duplicates and an irrelevant missing page. No network fallback.
- Recheck the two original Microsoft dates using retained data. Report completeness or precisely what cannot be verified. Withhold only dependent outputs if incomplete. Keep original replay distinct from new eligibility. Compare frozen claims, event counts, both forward ranges, reversal, TXN, price withdrawal and entry boundaries. Report safe counts for independent review.

### M15-02 Annual evidence

- Trace the current call order. A portable EPS success currently arrives after the original claim attempt. Build a shared, typed annual input from either route before allocation. Reuse the existing ledger, reviewed instruments and rights logic. Accept a reported common book only with both endpoint checks and independently supported attribution. Keep gross parent earnings and competing allocations separate. Test supported Microsoft evidence, TXN refusal, CAT and CVX parent and gross movement checks, evidence withdrawal, amendment and restoration. Keep missing economics distinct from reported book.
- From existing inputs only, resolve the five linked accession leads to exact exhibit roles and effective intervals. Deduplicate by source and role. Identify any missing amendments, change of charter, trust rights, preferred issues, awards, net settlement, acquisition shares, withholding and split basis at each date. Separate evidence already in the notes from missing documents. Report a minimal remaining list and stop at the supported stage. No blanket zero or guessed URLs. Keep this work independent of retrieval. A verified refusal tests routing and never counts as a successful allocation or valuation.

### M15-03 Annual forecasts

- Reuse the common financial kernel with an opt-in fiscal-end route. Keep the first knowable date explicit. A true fiscal anchor requires no artificial stub, later quote, quarterly bridge or specific plan event. Require evidence of applicability for each adjustment, financing effect and award treatment. Separate nonrecurring acquisition shares from employee compensation. Never default to Microsoft assumptions or infer absence from a missing tag.
- Exercise the calculation boundary on already permitted real evidence and the existing positive forecast controls. Check dividend parity, capital charge, book continuity, payout, residuals, share settlement and terminal value. Test rejection of incomplete or conflicting evidence, withdrawal and replay. Preserve December forecasts and all 108 cases. Keep arithmetic-only checks outside eligible results. If a working annual route cannot be demonstrated, record the block rather than closing on documentation.
- Once coverage, admissible rights and economic evidence materially change for a further issuer at both dates, document why and resume M14-03 under its existing requirements. Otherwise keep it blocked. Recheck this condition after any M15 task that affects admission.

### M15-04 Provider reuse

- Compare identical outputs from the same initial artifacts on the same 18 dates. Report staging and cold export costs separately. Trace a verified normalized input through the installed annual evidence workflow, identifying direct use, prior native vetoes, targeted exceptions and any unavoidable full extraction. Retain separate original, opt-in and rollback results.
- Require exact parity on accepted observations and explicit explanations for changes. Include CAT and CVX, challenge scope, conflicting roles, date, sign and permission changes, and verify TXN protection. Count exclusions, unresolved cases, reads, bytes, interventions and actual dates advanced. Only report measured savings on equivalent work. Preserve all refusals and the original freeze. A normalized statement alone cannot establish class rights.

## M16 Restore evidence and test transfer

**Paused by the owner.** Retained for future review. No part of M16, including its resumption instructions, is active during the [reset](#r1-and-r2-delivery-rules).

Read the [independent review](docs/reviews/a3d1fcf/README.md), [M15 evidence](docs/BENCHMARK.md#filing-history-recheck) and [ADR 009](docs/ADR-009.md). Follow the existing source, installed wheel, planner, independent archive and boundary checks. Use permitted local inputs only. This plan does not authorize contact reuse, acquisition, new quotes, spending, new synthetic companies, PG access, defaults, release or deployment. No changes to the historical records, M13 freeze or independent tests. Use the current issues and log. Continue unrelated eligible work when blocked. Keep M11-08 for the independent reviewer.

### M16-01 Historical instruments

- Run `python -m pytest -q --import-mode=importlib docs/reviews/a3d1fcf/acceptance_cases.py`. Reproduce the two page cases and one item formatting failure before editing. Preserve the four passing controls.
- Pass the appropriate issuer-bound submissions and verified page catalog through the portable workflow. Resolve older linked accessions independently of where the recent block starts. Retain each source vintage and original report identity. Never silently substitute a later instrument. Verify issuer, accession, effective interval, conflicting duplicates, original availability and receipts. Separate discovery of the filed date from proof of terms. A selected charter change requires predecessor, successor and transition review for the relevant endpoints.
- Parse codes as exact tokens with whitespace handling or reject malformed lists. Keep original evidence. Test 3.02, 3.03, 5.03 and multi-item omissions. Reject missing overlapping pages while retaining valid disjoint searches. Test deletion, restoration and movement of an accession between equivalent partitions. Exercise the installed annual command as well as the helpers. Verify frozen Microsoft calculations, both TXN refusals and Costco.

### M16-02 Event review

- Classify individual events by evidence and effect, independently of the presence of an offering, proxy or plan vote. Reuse the current verified source reader. Preserve all existing requirements for actual plan, recast and funding events. No issuer, accession or item-code shortcuts. Bind each disposition to issuer, class, effective and available dates, relevant filing and exhibit receipts, material terms and dependent outputs.
- Use retained real evidence to test a director departure independently of issuance. Recheck that a vote, compensation change, unresolved amendment, unknown or mixed event cannot be cleared by a generic governance disposition. Test incorrect documents, withdrawal, reversal and replay. Verify that the September boundary event is detected and remains unresolved without primary evidence. The independent review links are leads only. Code improvements can pass offline without claiming that a specific missing document was inspected.
- Keep annual rights at the fiscal endpoint distinct from event coverage through the decision date. Identify any economic effect known by filing availability that applies to an earlier balance date. Never backdate a subsequent event. Suppress only affected results.

### M16-03 Earnings coverage

- Use the ten dates excluded before provider lookup in [the comparison](docs/BENCHMARK.md#equivalent-annual-execution). Group real disclosures by the first unsupported role and pick the highest-yield reusable rule before examining valuation. Distinguish missing numerator, competing rights, denominator, period, presentation and provider conflict. Reuse existing notes, provider and field audit machinery. No additional adapter survey or repeat benchmark without a change.
- Aim for at least one additional two-date pair of independently supported annual basic earnings. Require original basic numerator, parent and outside reconciliation, weights, units, precision and period evidence. Preserve TXN and alternative layouts. Never infer a numerator by multiplying rounded EPS by shares. Test a second presentation and real rejection, rerun all 18 development dates, withdraw and restore evidence, prove replay and rollback. Compare assisted and unassisted counts, errors and work against M15. Leave blocked with specific evidence if no pair qualifies. Earnings alone cannot reopen M14-03.
- Keep the equivalent annual provider comparison optional. Measure savings on the same output and initial artifacts. No mandatory duplicate full extraction for a speed claim.

### M16-04 Microsoft reassessment

This row stays blocked while the required evidence is unchanged. Reopen only when both prerequisites pass and materially changed, permitted evidence is available or a separate explicit acquisition authorization applies. Record the basis. Follow only the exact current authorization in the originating session. No implicit budget, renewal, provider contact or broader scope follows from the repository.

1. Start with the private receipt inventory. Distinguish original frozen replay from a newly bound historical reconstruction. Preserve old raw objects, page catalogs, judgments and all sensitivities. Verify coverage from the controlling charter, intervening amendments and each cutoff independently. Never assign a fresh observation time to an earlier import or include later events in earlier economics.
2. Verify the July 2023 amendment and the September 2025 director event from actual permitted documents. Check new candidates individually. Rebind reviews to the right source version. On evidence gaps record the affected date and smallest missing item. Never force two matching outcomes.
3. Run fiscal and dated workflows separately. Reconcile original versus new values and eligibility by input and policy. Verify one-cent dividend parity, 108 frozen cases, revocation, threshold probes, source withdrawal and restoration. Use existing permitted prices only. Confirm no policy defaults. Resume M15-03 or M14-03 only under their own admission conditions. A single remaining gap keeps that result withheld. Publish only safe aggregate evidence and reproducible commands.
