# Target architecture

The [current system](docs/IMPLEMENTATION.md) already has a working local CLI, accounting functions and two persistence paths. This document guides incremental changes. [Status](docs/STATUS.md) records what actually runs. Preserve existing public commands while extracting the smallest independently testable interfaces.

## Preserve financials before valuation

[ADR 013](docs/ADR-013.md) defines the financial storage boundary. Store permitted evidence, extracted facts, standardized statements and reconciled financials before any forecast or valuation. Keep the price on its own path. An independent reader must be able to inspect the same dated financials with Penman disabled. Preserve partial results, permissions and historical replay. [R11 acceptance](ACCEPTANCE.md#r11-reusable-financials) describes how to prove this incrementally.

## Method independence

The [charter](CHARTER.md) requires two separate proofs. The existing [financial reader](valuation/financial_reader.py) can reopen a stored statement independently. The current [study](valuation/ledger_profiles.py) calls Penman directly. R17 must prove interchangeable computation and reporting.

| Boundary | Contract to verify |
|---|---|
| Financial reader | Return a dated, versioned snapshot, claim, units, reported and normalized values, reasons and lineage. Preserve partial data. Keep model eligibility separate from financial reconciliation. |
| Method selection | Declare required financial measures and allowed assumptions. Select by method and version. Pass authorized snapshots and explicit policies. Prohibit provider requests and issuer-specific code inside an engine. |
| Results | Store financial ID, claim, cutoff, method version, assumption digest, units, scenario, outputs or reasons. Retain prior methods and versions. A missing input withholds only the affected method. |
| Comparison and report | Bind a compatible price to a frozen result. Expose only applicable inverse calculations. Revocation removes dependent outputs. Consumers select a method without recalculating it. |

### Financial readiness

R17 exposes four kinds of evidence in the [installed workflow](docs/INTAKE.md#installed-workflow). Record readiness by security, cutoff, statement, measure and method as applicable. Mark partial or withheld results with reasons. Keep review state, price availability and source rights separate. Missing earlier evidence cannot become valid through a later approval.

| Level | Available result | Boundary |
|---|---|---|
| L1 · Reported | Authorized filing observations, context, units, period and locator | Distinguish downloaded, admitted and extracted evidence. A receipt alone supplies no financial value. |
| L2 · Standardized | Mapped, versioned measures with adjustments and reconciliation status | Return available income statement, balance sheet and cash flow items independently. Preserve reported values, gaps and non-comparable periods. |
| L3 · Indicative | Method-specific estimate under explicit eligible inputs and policy | A preapproved standard policy can run only within its independently reviewed scope. Show assumptions, method and limitations. No implicit approval. |
| L4 · Analyst-reviewed | Result with documented review of that claim, assumptions and applicable evidence | Record revisions, effective dates, revalidation triggers and superseded decisions. An assisted input alone cannot establish L4. |

Preserve historical Penman approvals and labels. The [forecast form](valuation/assistance.py) and [Penman checks](valuation/ledger_penman.py) currently require scoped assistance. R17 separates those requirements from the reader. A new automatic Penman policy requires its own independent financial review. The reference method cannot supply missing Penman inputs or count as a valid inversion.

## Single-ticker research path

The [reset decision](docs/ADR-011.md) adds a local opt-in research workflow. Start with one issuer and one cutoff. Resolve the ticker to the correct historical issuer, security and class. Reuse current package boundaries and immutable records. Store the setup once so subsequent filings can be evaluated with one command. This diagram describes intended behavior.

```mermaid
flowchart TD
    Source["Permitted source versions"] --> Facts["Dated observations"]
    Facts --> Mapped["Standardized statements"]
    Profile["Versioned company profile"] --> Select["Selection and reconciliation"]
    Mapped --> Select
    Select --> Snapshot["Stored financials and gaps"]
    Snapshot --> Reader["Independent financial reader"]
    Snapshot --> Gate["Evidence required for each output"]
    Gate --> Drivers["Business scenarios"]
    Drivers --> Engine["Residual earnings valuation"]
    Drivers -.-> Other["Matched cross-checks"]
    Engine --> Frozen["Frozen estimate and sensitivities"]
    Frozen --> Compare["Price comparison and inverse"]
    Quote["Compatible permitted close"] --> Compare
    Gate --> Report["Stored assessment"]
    Frozen --> Report
    Compare --> Report
    Other -.-> Report
    Report --> UI["CLI, HTML and JSON"]
```

A missing price leaves the forward estimate available. A missing claim blocks the per-share result it affects. A valid statement snapshot can stand alone. The existing [strict purchase policy](docs/ADR-008.md) remains a separate consumer of independently admitted valuations. An indicative report never becomes its input.

## Research levels

Use a requested level plus an achieved status for each output. Keep estimate type, economic date, information cutoff, evidence sufficiency, assistance and uncertainties explicit. No single confidence score or automatic promotion.

| Level | Required evidence and permitted output |
|---|---|
| Screening | Reconciled annual evidence, basic security and claim identification, traceable common equity and earnings basis, reliable shares and an explicit model. A documented, bounded approximation may support an **indicative** range. Show price context only on a compatible basis. |
| Fundamental valuation | Justified adjustments, claim economics, reinvestment, dilution, distributions, business forecast and terminal assumptions. Apply [ADR 009](docs/ADR-009.md) to verified common allocation. A conditional model with unresolved proof retains its lower status. |
| Deep research | Inspect original instruments, amendments, settlement, operating classifications and other material risks. Apply existing strict evidence, pricing and investor policy checks independently for any decision. |

## Company profiles and refresh

**R15 invariant.** Every verified issuer gets one durable private file keyed by issuer ID. Provision it when identity is confirmed, including for partial statements and unsupported claims. Keep multiple dated securities under that identity. Never create an issuer from an unverified alias. Record unmet evidence separately. Creation is atomic and repeatable. Empty rules imply no approval. Reconcile existing files on copies and preserve manual work. Reject conflicts for review. Audit profile coverage on every batch.

Consider shared accounting patterns, then industry-specific applicability and issuer-scoped exceptions. Record the selected rule and why alternatives were excluded. No silent precedence when treatments conflict. Keep provider setup, access grants, evidence receipts, forecast assumptions and prices separately versioned.

- Keep canonical facts immutable. Profiles are declarative data keyed by stable issuer and security IDs. Record fiscal calendar, effective interval, version, source and mapping references, supported reporting patterns, reversible exceptions, assumptions, rationale, reviewer or assistance status and conditions for revalidation. A ticker is a lookup alias. Never execute profile code or store an expected valuation as an input.
- Start with generic mappings and typed observations. A scoped profile can resolve a documented presentation or propose an adjustment. Keep reported figures visible. Reject overlapping or stale overrides and unresolved conflicts. Log each applied exception. Reuse across companies only after testing a distinct issuer and a counterexample. Keep the valuation engine issuer-independent.
- Reuse the existing [provider boundary](docs/ADR-010.md). Optional records can supply permitted normalized facts with provenance. Keep material note evidence separately. Record direct, corroborated, estimated, missing and conflicting inputs distinctly. Avoid a second full extraction by default.
- Version the evidence, profile, assumptions and method separately. A new filing or amendment revalidates affected mappings, claim, share basis and judgments. Quarantine stale exceptions. An unchanged rerun reuses the result. A quote-only update changes just the comparison. Preserve prior vintages and explain differences. Store private overrides and receipts outside Git.

### Profile files in R7

Prefer the existing JSON loader. Keep a schema and safe template in the repository, with actual profiles in a private, configurable directory. Resolve each company file by stable issuer ID and scope rules to the applicable claim, source and period. Separate reusable knowledge from per-run paths, quotes and receipts. Allow only validated mappings, parameters and named shared treatments. For example, an issuer's fiscal calendar may identify a 53-week period. A shared period rule decides whether comparisons need a warning. Show the applied rule, original observation, effect and evidence in the report. Never make an inferred exception permanent without an explicit recorded judgment.

### Learning from assisted onboarding

R8 separates **durable knowledge** from the **dated evidence** used in an assessment. Continue reading R7 profiles and replaying prior decisions. Use the existing configuration, evidence store and metric views. Avoid a second source of financial truth.

- **Record a decision.** In the versioned company file save the observed reporting pattern, scope, exception or gap, source references, rationale, selected treatment and parameters, applicability dates, exclusions, review state and revalidation triggers. Link to immutable before/after observations and the decision it supersedes. Preserve rejected matches and reasons. Record whether a person, a suggestion or an approved rule supplied the resolution. Keep private facts, quotes and receipts out of shared rules.
- **Test a reusable pattern.** Match evidence such as statement roles, concept context, dimensions, fiscal span, units and claim type. A company-specific judgment stays local. A shared candidate names a versioned treatment, positive conditions, exclusions, source decisions and tests. Demonstrate the pattern on a different issuer and demonstrate rejection of a similar but incompatible case. Keep changes to classification policy or financial assumptions under existing review rights.
- **Apply and explain.** Automatically reuse only validated, applicable rules that pass the current reconciliations. Record the rule version, matched evidence, reason and effect for each application. Withhold affected outputs on conflicts, ambiguous matches, stale evidence or scope changes. Show what needs attention. Allow an approved local exception to narrow a shared rule and support reversal and replay. No issuer branches, executable config, copied conclusions or silent promotion.
- **Refresh.** Resolve the dated alias, filing versions, actual fiscal periods and applicable rules as of the requested date. Generate a new dated assessment record. Never require the analyst to type the new cutoff or accession into the company file for a routine refresh. Bind the source, profile, rule, method and decision versions to the result. Invalidate only affected dependencies. Keep earlier results reproducible and distinguish a cache hit from a newly evaluated filing.

## Facts, dimensions and relationships

R7 adds a small read-only projection over the [existing contracts](#contracts-and-ownership). Reuse identifiers and the local store. Preserve separate business-effective and information-available dates. Document keys, cardinality and missing states. These are target grains, independent of physical table names.

| Fact | One row represents | Identity and context |
|---|---|---|
| Reported observation | One source fact in a specific filing context | Filing version, concept, period or instant, contextual dimensions, entity scope, unit, currency, scale and source locator |
| Normalized measure or adjustment | One versioned interpretation for a metric and scope | Metric definition, period, issuer or claim, mapping and judgment versions, with links to all contributing observations |
| Market observation | One permitted security quote in one source vintage | Security, session, source, currency and adjustment basis |
| Reconciliation | One named check on a dated financial snapshot | Claim or entity, test version, inputs, difference, tolerance, state and reason |
| Forward estimate | One projected measure for a forecast period | Financial snapshot, security, method, policy, scenario, horizon and forecast vintage |
| Assessment result | One measure or withheld status in one assessment scenario | Run, cutoff, claim, method, scenario, metric, unit, input snapshot and any comparison quote |
| Growth solution | One inverse outcome or refusal for a matched estimate and close | Comparison, hurdle, continuation, solution version, status and repricing error |
| Review history | One comparison of an opening snapshot with a later review | Both review IDs, comparable scope, attribution component, evidence and residual |

Use conformed dimensions for issuer, security or class, period, filing, metric, unit, currency, source, method and scenario. Keep a ticker as a dated alias. Represent issuer-to-security, filing-to-issuer, evidence-to-measure and assessment-to-input relationships with stable keys. Reuse a segment or instrument ID when disclosed and relevant. Keep a bridge for many-to-many lineage so a join cannot silently multiply dollars. A consolidated issuer fact need not belong to a single class.

Document the meaning, formula, sign, scope, time basis and valid aggregation for measures used by the watchlist. Reuse existing calculations. Never sum balances across time, combine currencies implicitly or add per-share values and rates across issuers. Preserve unavailable and withheld states. Apply the same evidence permissions to views and drill-down as to reports. The local `valuation.metric_view` projection is a starting point. Keep the local contracts portable. Carry stable keys, grains, definitions and lineage into the dimensional model. R22 uses dated relationships to explain which inputs changed an estimate and which results depend on a revoked source.

## Databricks investment review

Target a periodic batch pipeline. R19 retains authorized raw evidence in Bronze and standardized, reconciled data in Silver. R20 persists Gold facts and dimensions. Use separate grains for reconciliation checks, adjustments, forecast versions, assessment measures, comparisons, growth solutions and investment reviews. Conform fiscal and calendar dates, classification and policy versions. Store both effective and knowledge dates. Keep source lineage separate from numeric contributions.

R21 provides governed metrics. R22 connects those same keys through dated relationships. R23 presents the investor review. A local projection or staged bundle establishes design compatibility only.

The following design defines the owner's hands-on test environment. Workspace execution, storage permissions and spending require separate authorization.

| Layer | What to persist and verify |
|---|---|
| Source evidence | Retain authorized filing versions, market observations, receipts, permissions and digests. Preserve the original availability and acquisition times. If an origin forbids retention or cloud transfer, withhold the affected output and document the gap. |
| Statements | Persist contextual facts, standardized measures, mappings, reported and normalized financials, reversible judgments and reconciliation exceptions. Prove independent reuse without the valuation engine. |
| Valuation | Run the same versioned engine. Store assumptions, forward estimates, benchmarks and sensitivities separately from dated price comparisons, inverse solutions and thesis history. Persist rejected states and reasons. |
| Semantic model | Publish governed Delta facts, conformed dimensions and lineage bridges at the grains above. Define Unity Catalog metric views over reviewed measures. Retain issuer, security, cutoff, scenario, method and currency filters. Prevent duplicate joins and invalid aggregation of balances, rates and per-share results. |
| Investor report | Consume the governed measures. Trace a reported value through inputs, decisions and methodology to its filing context. Show the price receipt separately. Do not implement a second valuation formula in the reporting layer. |

**Ready for personal testing.** From a clean authorized workspace run, reproduce two cutoffs, a priced case and a refusal through the metric views. Match local record identities where portable, eligibility, amounts and explanations, independently reprice valid inversions within one cent and verify all five [investor questions](VISION.md#v1-definition-of-done). Repeat unchanged without duplicate facts. Apply a later filing, preserve the prior view and revoke a quote grant. Confirm the comparison disappears from the views and report while the permitted accounts and forecast remain unchanged. Verify that unauthorized readers cannot retrieve restricted data through drill-down or exports.

## Materiality and forecasting

Block identity, rights-to-use, time, currency, unreconciled material balances, unresolved competing claims and unreliable share basis where needed. Distinguish incomplete archival paperwork from evidence of a disputed economic claim. For plausible differences document supported bounds, propagate them jointly to dollars per share and test whether the comparison changes. If it can flip, show the sensitivity and withhold the directional classification. If a material exposure cannot be bounded, withhold the affected value. Never infer economic absence from an empty tag.

Use common book plus discounted residual earnings after charging beginning equity. Separate the profitability of existing capital from the return on new capital. Link growth to investment, margins and payouts. Show the transition to continuing earnings explicitly, including any reduction in legacy profits. Compare matched distributions under the same economics. Compute price-implied expectations only after freezing the forecast. Other engines can later share the snapshot and forecast contract without a new runtime or separate data pipeline.

## Existing verified valuation path

The first product decision is whether a verified common share trades at a sufficient discount to a defensible intrinsic value. The calculation is separable from the earnings benchmark, the market’s implied expectations and the operating cross-check. Each result carries its own evidence and status. See [ADR 007](docs/ADR-007.md) and [ADR 008](docs/ADR-008.md).

```mermaid
flowchart TD
    Sources["Pinned filings and optional readers"] --> Facts["Reported facts and candidate mappings"]
    Facts --> Scope["Select by date, scope and claim"]
    Scope --> Evidence["Reconciled evidence with unresolved items"]
    Evidence --> History["Historical and trailing earnings"]
    Evidence --> Research["Conditional earnings benchmark"]
    Evidence --> Inputs["Reviewed adjustments and ownership"]
    History --> Inputs
    Inputs --> Forecast["Explicit business scenarios"]
    Forecast --> Equity["Common equity intrinsic value"]
    Forecast --> Operating["Operating valuation and cash flow"]
    Equity --> Compare["Check comparable claims and dates"]
    Operating -.-> Compare
    Quote["Permitted dated quote"] --> Reverse["Implied expectations"]
    Quote --> Screen["Margin-of-safety screen"]
    Compare --> Screen
    Policy["Investor policy"] --> Screen
    Screen --> Output["Versioned investor report"]
    Research --> Output
    Reverse --> Output
    History --> Output
    Compare --> Output
```

The dashed edge is conditional. An unavailable operating cross-check stays visible. A genuine inconsistency in shared evidence affects both paths. Every output enforces its own required permissions, including historical replay.

## How evidence reaches a decision

1. **Reuse parsing and mappings.** Preserve the pinned filing, original tag and dimensions, source locator, scale, decimals, reporting role and vintage. Let external libraries propose candidates. Keep the original evidence alongside normalized labels and record conflicting alternatives. Support company-specific evidence through generic rules. Compare replacements against actual filings before retiring working code.
2. **Record what each method needs.** At the existing Python boundaries, declare required inputs, acceptable scope, source cutoff, exclusions and a reason for withholding. Distinguish an absent disclosure from an unsupported context or an unimplemented rule. Keep reported, derived, estimated and unknown values separate. A reviewed estimate requires explicit assumptions and must never overwrite a reported fact.
3. **Apply materiality to the affected output.** Check identity, provenance, permissions, time, sign, units and double counting first. For comparable facts preserve exact differences and evaluate documented reporting precision. Show sensitivity to uncertain amounts and combined effects. Escalate a possible reversal of the investment conclusion. Never create a balancing zero or hide an unresolved amount behind a global tolerance.
4. **Update the earnings base.** Keep the last annual statement frozen. Construct comparable trailing flows from the latest eligible interim and matching prior interim when available. Trace one-time gains, recurring expenses, tax and share-based compensation separately. Each normalization is reversible. Never substitute a reported or adjusted historical number for the forecast without an explicit scenario.
5. **Separate forward and inverse work.** Apply the [common book evidence test](docs/ADR-009.md). Keep parent equity, reported common book and economic rights distinct. Freeze eligible ownership, opening book and dated forecast assumptions before reading the quote. Isolate financial arithmetic from caller decimal settings. Compute equity residuals from opening capital. Reconcile direct movements and distribution economics. For operations, tie each asset to the corresponding income, restrictions, claims and taxes. Compare methods only on the same economic basis. Keep the flat reference, price-only hurdle and forecast-conditioned inverse distinct.
6. **Make the decision inspectable.** The [purchase policy](docs/ADR-008.md) consumes supported scenario values, a compatible quote and the investor's margin. Persist base value, range, ceiling, status, reason, price and assumption that would switch the decision, subject to access rights. HTML, JSON and future clients display the same stored calculation. Explain changes between dates without recalculating earlier results under a new policy.

Use the [normalization review](docs/reviews/2f939df/AFV-Penman-Normalization-Review.md) as evidence for these choices. Keep the public archive outside runtime dependencies. The quarterly arithmetic and sensitivity results in it are independent checks, never valuation inputs.

## Contracts and ownership

| Boundary | Minimum information and invariants | Existing code to extract from |
|---|---|---|
| Provider | Return source payload reference, digest, source version, fetch time and typed observations. No forecast or eligibility decisions. | `edgar.py`, `sec.py` |
| Observation | Issuer identity, class where applicable, accession, taxonomy/concept, context, dimensions, scope, currency, unit, scale, instant or duration, value, filing and acceptance times, available date, observed time and mapping version. Preserve raw identity and normalized value. | `edgar.py`, `interim.py` |
| Selection | Apply availability and requested vintage before resolving duplicates. Distinguish missing, explicit zero, ambiguous, unsupported and selected. Retain candidate references and rejection reasons. | `sec.py`, `sessions.py` |
| Financial snapshot | Separate reported and normalized views. Record selected fact IDs, fiscal calendar, classifications, balance and flow reconciliations, common-claim proof, warnings and decision references. | `accounting.py`, `research.py` |
| Judgment | Immutable event ID, target version, statement or forecast field, units, period, before and after, taxes, linked effects, rationale, evidence, effective and recorded times, superseded event. Distinguish dollars from per-share amounts. | `decisions.py`, `bridge.py` |
| Forecast | Opening balances and dated flows with explicit operating income, investment, taxes, financing, distributions and share assumptions where required. Missing inputs disable only affected methods. Quotes stay outside the forward path. | `research.py`, `screen.py` |
| Engine | Pure calculation from a compatible path, rate and continuation convention. Return method version, value basis, currency, date, components, tail, warnings or explicit unavailability. Separate inverse inputs and results. | `model.py`, `returns.py`, `accounting.py` |
| Assessment | Compare compatible results, quote and policy. Eligibility, forward value, inverse identifiability and price classification each carry their own status. Never average an unresolved mismatch. | `screen.py`, `attribution.py` |
| Run and output | Preserve manifest, evidence and decision IDs, forecast, methods, quote, policy, software versions, results, predecessor and warnings. Renderers consume stored results without calculating new values. | `history.py`, `review.py`, `report.py` |

The application coordinates these steps. CLI, database, file system, SDKs and clocks belong at the edges. Inject clocks and data readers for tests. Keep the core runnable from ordinary Python. Introduce a shared interface when there are two consumers or a conformance test. Avoid a plugin discovery service or a distributed runtime in the core.

## Time, identity and replay

- A fiscal period describes the economics. Availability describes when the filing may enter the analysis. Observation time records when this installation obtained a version. Preserve the conservative availability convention in [filing import](docs/FILINGS.md) until reviewed.
- Deduplicate immutable payloads by content. Record changes of selection independently with an ordered sequence, including A → B → A. A duplicate fetch has no new economic effect. Reject conflicting same-accession facts pending review.
- A historical reconstruction uses eligible supplied evidence and a named policy. A local knowledge query also restricts observation time. Exact replay uses the stored manifest and matching implementation. Explicitly withhold a vintage the installation cannot reconstruct.
- Normalize units, decimals, dates, dimensions and missing states deterministically before computing versioned IDs. Keep source provenance and economic identity distinct. A returned economic state can have a different history ID.
- Key snapshots by selected evidence and applicable decisions. Key forecasts by economic inputs, horizon, assumptions and forecast version. Include rates and terminal policy in valuation identity. A quote-only move reuses forward calculations. A cushion-only change reuses values and creates a fresh assessment. Record the ordered policy and quote lineage.
- Publish a completed batch and its current references consistently. Keep historical reports, current results, failed attempts and last successful runs distinguishable. Prevent a rejected update from advancing either a claim or ticker pointer. Stage exports so readers can detect an incomplete write.

## Financial boundaries

Start the full operating model with a single consolidated operating issuer. For a forecast-backed common equity valuation, prove the common claim and reconcile equity, OCI, issues, buybacks, distributions and other direct entries. For flows use comparable periods. Ending shares, basic weighted shares and diluted weighted shares have distinct roles. A missing preferred or minority-interest tag alone cannot establish zero.

Use residual earnings with beginning equity as the first method. Forecast taxes, reinvestment and financing explicitly for the operating path. Compare enterprise and equity values only after bridging nonoperating assets, debt, other claims and dilution to the same date. Preserve differences when assumptions do not match. The existing matched distribution calculation shares terminal assumptions and is a useful identity check. An independent second valuation requires its own implementation and terminal calculation.

## Migration and deployment

1. Keep both current stores readable. Add ordered selection and source bindings on copies of legacy fixtures. Preserve unknown historical ordering as unknown. Separate read-only inspection across upgrades from strict recomputation.
2. Exercise the same judgment semantics through both existing paths before changing storage. Test rollback, repeat migration and interrupted publication. Use explicit schema versions. Retain the previous data until parity is demonstrated.
3. Keep a single installable wheel with local DuckDB and file adapters. Use a staged synthetic input for an optional Databricks bundle with one serverless job, explicit input/output paths and parameterized catalog/schema. No workspace identifiers or secrets in code.
4. Test immutable run artifacts and a Delta/Unity Catalog adapter independently. Avoid relying on mutable local database files on shared storage. Validate environment, quota, supported dependencies and network access before any live deployment. Compare semantic IDs, statuses, diagnostics and numerical results with local execution. Record environmental differences separately.

See [architecture decision 002](docs/ADR-002.md) and [acceptance criteria](ACCEPTANCE.md). M11 adds no hosted dependency, automatic scheduling, new database or deployment requirement.

## Shared assessment for web and mobile

[Decision 004](docs/ADR-004.md) defines a versioned assessment that the CLI and offline HTML use first. A future hosted service can run the same wheel once per distinct evidence and assumption set, then serve the stored result to every authorized client. Preserve the [M9](ACCEPTANCE.md#m9-ten-industry-watchlist) local path without a server. Keep scheduling, identity, storage and delivery outside the accounting and valuation modules.
