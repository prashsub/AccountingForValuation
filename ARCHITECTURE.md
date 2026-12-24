# Target architecture

The [current system](docs/IMPLEMENTATION.md) already has a working local CLI, accounting functions and two persistence paths. This document guides incremental changes. [Status](docs/STATUS.md) records what actually runs. Preserve existing public commands while extracting the smallest independently testable interfaces.

```mermaid
flowchart TD
    SEC["SEC reader"] --> Obs["Versioned observations"]
    Alt["Optional filing reader"] --> Obs
    Obs --> Select["Cutoff and claim selection"]
    Select --> Snap["Reported financial snapshot"]
    Snap --> Normalize["Accounting adjustments"]
    Ledger["Judgment history"] --> Normalize
    Normalize --> Forecast["Economic forecast"]
    Ledger --> Forecast
    Forecast --> Equity["Residual earnings"]
    Forecast --> Cash["Operating cash flow"]
    Equity --> Check["Reconciliation"]
    Cash --> Check
    Check --> Assess["Assessment policy"]
    Quote["Dated quote"] --> Assess
    Quote --> Reverse["Inverse valuation"]
    Forecast --> Reverse
    Reverse --> Assess
    Assess --> Record["Immutable assessment"]
    Record --> Compare["Replay and change report"]
    Prior["Prior assessment"] --> Compare
```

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

Start with a single consolidated operating issuer. Prove the common claim and reconcile equity, OCI, issues, buybacks, distributions and other direct entries. For flows use comparable periods. Ending shares, basic weighted shares and diluted weighted shares have distinct roles. A missing preferred or minority-interest tag alone cannot establish zero.

Use residual earnings with beginning equity as the first method. Forecast taxes, reinvestment and financing explicitly for the operating path. Compare enterprise and equity values only after bridging nonoperating assets, debt, other claims and dilution to the same date. Preserve differences when assumptions do not match. The existing matched distribution calculation shares terminal assumptions and is a useful identity check. An independent second valuation requires its own implementation and terminal calculation.

## Migration and deployment

1. Keep both current stores readable. Add ordered selection and source bindings on copies of legacy fixtures. Preserve unknown historical ordering as unknown. Separate read-only inspection across upgrades from strict recomputation.
2. Exercise the same judgment semantics through both existing paths before changing storage. Test rollback, repeat migration and interrupted publication. Use explicit schema versions. Retain the previous data until parity is demonstrated.
3. Keep a single installable wheel with local DuckDB and file adapters. Use a staged synthetic input for an optional Databricks bundle with one serverless job, explicit input/output paths and parameterized catalog/schema. No workspace identifiers or secrets in code.
4. Test immutable run artifacts and a Delta/Unity Catalog adapter independently. Avoid relying on mutable local database files on shared storage. Validate environment, quota, supported dependencies and network access before any live deployment. Compare semantic IDs, statuses, diagnostics and numerical results with local execution. Record environmental differences separately.

See [architecture decision 002](docs/ADR-002.md) and [acceptance criteria](ACCEPTANCE.md).

## Shared assessment for web and mobile

[Decision 004](docs/ADR-004.md) defines a versioned assessment that the CLI and offline HTML use first. A future hosted service can run the same wheel once per distinct evidence and assumption set, then serve the stored result to every authorized client. Preserve the [M9](ACCEPTANCE.md#m9-ten-industry-watchlist) local path without a server. Keep scheduling, identity, storage and delivery outside the accounting and valuation modules.
