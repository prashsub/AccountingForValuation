# AccountingForValuation · Independent review and Windows handoff

**23 December 2026** · [Reviewed commit e38018f](https://github.com/prashsub/AccountingForValuation/tree/e38018fa0a6b7f53164eaaa1a50b354b54e3f8dc) · [Exact comparison with master](https://github.com/prashsub/AccountingForValuation/compare/e92a6fe809b6a3634487fd3373a4247f9a95f9ac...e38018fa0a6b7f53164eaaa1a50b354b54e3f8dc)

**Decision — retain the implementation and request changes before merging.** Keep the branch as a working research preview. Fix the four reproducible evidence and history gaps below, then review a small follow-up diff. A merge as an explicitly scoped research preview can precede full normalization, a second engine and cloud deployment. Retire the older foundation patch prepared against master. It predates this implementation.

## What users can trust today

The public package demonstrates a valuable workflow. Start with an earnings path, ask what a quoted price implies, isolate the effect of an analyst's judgment, reverse it, and replay the historical assessment. The general SEC path has conservative eligibility checks. A hand-reviewed case can go further. Broad unattended quarterly stock ranking remains a future milestone.

| Independent check | Result |
|---|---|
| GitHub comparison | Two commits ahead of master, 54 additions and one modification. Verified the 55 changed files against their Git blob IDs. |
| Linux, Python 3.12.16 | 96 tests passed from source with a host plugin warning. All 96 passed again using the installed wheel, isolated imports, and public tests and examples outside the source checkout. |
| CLI and replay | At closes of 125, 155, 155 and 125, the flat values were 150, 150, 131.818182 and 150. The opening and restored economic input IDs match. The earlier adjusted assessment replayed separately. |
| Independent arithmetic | 1,000 seeded two-year flat cases against a Decimal closed form. Largest absolute difference about $1.14 × 10⁻¹³ per share. This checks one identity only. |
| Additional acceptance cases | Four failed on the pinned wheel. The additional arithmetic control passed. Combined result was 97 passed and four failed. |
| Outside the checkout with no example files | The installed demo fails looking for examples/watchlist.csv. The documented checkout workflow works. |
| Private studies | COST, MSFT, JPM, 48 reconciliation rows and the historical prices remain implementation-team evidence. I did not receive the underlying private inputs. |

I did not independently compare the app with the complete Penman book, validate live SEC coverage, rerun upstream project evaluations or deploy anything. No GitHub writes were made.

## Findings in repair order

### 1 · High — the cache can return a different industry after restart

[edgar.py, ingestion and version selection](https://github.com/prashsub/AccountingForValuation/blob/e38018fa0a6b7f53164eaaa1a50b354b54e3f8dc/valuation/edgar.py#L168-L254) · [sec.py, eligibility](https://github.com/prashsub/AccountingForValuation/blob/e38018fa0a6b7f53164eaaa1a50b354b54e3f8dc/valuation/sec.py#L229-L241)

On the same issuer and accession, cycle SIC through 3000 → 6000 → 3000. The last import returns 3000. Close the database and reopen in cache-only mode. It returns 6000. This crosses the financial-sector exclusion rule. The original content already exists, so INSERT OR IGNORE drops the second observation of that content. Ordering unique versions by their first timestamp loses the reversion.

Keep deduplicated immutable payloads. Separately record the ordered selections of those payloads, including returns to earlier versions. Commit selection and payload together, use a deterministic sequence to break timestamp ties and make an unchanged repeat idempotent. Preserve existing databases and label any historical order that cannot be recovered. Keep the existing quarantine for conflicting facts.

### 2 · High — an older ordinary scan can displace the current result

[history.py, record](https://github.com/prashsub/AccountingForValuation/blob/e38018fa0a6b7f53164eaaa1a50b354b54e3f8dc/valuation/history.py#L38-L87) · [sec.py, ticker pointer](https://github.com/prashsub/AccountingForValuation/blob/e38018fa0a6b7f53164eaaa1a50b354b54e3f8dc/valuation/sec.py#L344-L352)

Run an ordinary synthetic scan with the configured cutoff 2025-12-31, then set the configuration to 2025-12-30 and repeat in the same directory. The second result replaces the latest DEMO assessment with “Insufficient evidence” and “First observation.” The earlier record remains recoverable by ID. Explicit --as-of already avoids advancing latest.

Reject backward ordinary runs before any current pointer or current report changes, with guidance to use --as-of. Cover both the CIK/class key and the security alias. Preflight multi-issuer runs or roll back the batch. Keep a visible record of failed attempts distinct from the last successful assessment. Never silently present an old success as current.

### 3 · High for reviewed decisions — a reused source label can carry a stale adjustment

[review.py, calculation](https://github.com/prashsub/AccountingForValuation/blob/e38018fa0a6b7f53164eaaa1a50b354b54e3f8dc/valuation/review.py#L93-L118) · [decisions.py, ledger validation](https://github.com/prashsub/AccountingForValuation/blob/e38018fa0a6b7f53164eaaa1a50b354b54e3f8dc/valuation/decisions.py#L74-L103)

With S2 and decision D1 active, double ending and diluted share counts from 1,000/1,040 to 2,000/2,080. Leave the reported year-two EPS at 16. D1 still changes it to 14. Attribution flags the changed basis after the decision has been applied. Frozen files preserve what happened, but the application never establishes that D1 remains valid for the new evidence.

**Proposed policy.** Within one ledger, reject different economic content under the same security, claim and source ID. Bind the decision to a versioned fingerprint of the normalized source row, including claim dates, period, units, per-share and share basis. Ignore CSV ordering, formatting, quote and unrelated rows. A new source version must require deliberate review. Validate against historical bindings even if a source disappears and returns. The test encodes rejection as the recommended policy. An explicit withheld result with no active stale decision could also be defensible if documented and tested.

### 4 · Medium — delayed amendment facts can stay empty

[edgar.py, refresh shortcut](https://github.com/prashsub/AccountingForValuation/blob/e38018fa0a6b7f53164eaaa1a50b354b54e3f8dc/valuation/edgar.py#L195-L217)

Simulate submissions announcing a 10-K/A before Company Facts includes its values. On the next normal refresh, the submissions metadata is unchanged and the five facts are available. The reader still returns zero. A forced refresh immediately finds all five. The amendment warning limits the demonstrated consequence to stale evidence and avoidable withholding.

Represent an empty financial amendment as pending or explicitly reviewed as nonfinancial. Retry on the next normal refresh, then use bounded retries and a visible unresolved state. Retain a force-refresh escape hatch. Keep the earlier filing available at its proper cutoff. Avoid downloading Company Facts indefinitely for amendments that never supply facts.

## Financial method and product direction

**The most useful question for the investor is “What would I have to believe to justify this price, and what changed since I last looked?”** Show the reported case, normalized case, market expectations, sensitivity and unresolved evidence together. Preserve the option to withhold a conclusion.

The [methodology](https://github.com/prashsub/AccountingForValuation/blob/e38018fa0a6b7f53164eaaa1a50b354b54e3f8dc/docs/METHODOLOGY.md) accurately documents the flat two-year simplification. With zero growth in residual earnings after year two, value equals (E₂/r + d₁)/(1+r). Opening book and E₁ cancel at fixed E₂, d₁ and r. At a 10% hurdle a $2 year-two earnings adjustment moves value by about $18.18. A book error can leave this value unchanged. Always test the opening equity roll-forward, residuals by year, expiry, nonzero growth and inverse repricing separately. Inverse repricing checks internal consistency. It cannot validate the source statement.

- **Penman fidelity.** Keep the beginning-equity charge, clean-surplus bridge, explicit continuation assumptions, reverse growth and conditional return. In the [historical path](https://github.com/prashsub/AccountingForValuation/blob/e38018fa0a6b7f53164eaaa1a50b354b54e3f8dc/valuation/research.py#L144-L201), normalized trailing earnings per ending share repeat in both forward years, dividends are annualized from one quarter and the stub uses smooth accrual. Identify each assumption and allow a reviewer to challenge it. The study gate requires a quarter-length YTD flow. Test Q2 and Q3 cumulative flows separately before extending coverage.
- **Claims.** Require affirmative support for common equity, preferred claims, noncontrolling interests and ending versus weighted shares. Missing evidence should remain unknown unless an equivalent reconciliation establishes the balance. Keep the unresolved MSFT $2 million discrepancy visible with both source references and the selected basis. Do not use a balancing entry to erase it.
- **Independent models.** The distribution check shares the terminal premium with residual income. The operating helper reuses the projection function. Both are useful consistency checks. Next independently implement a cash-flow calculation on a matched capital and reinvestment path with an explicit terminal bridge. Start with an unlevered synthetic firm. Then add debt, nonoperating assets, other claims and dilution. Compare dates, currency, taxes, discount rates and terminal economics before comparing per-share results. Explain mismatches. Never average conflicting valuations automatically.
- **Buffett-style assessment.** Add an evidence-based review of reinvestment returns, earning power, maintenance investment, leverage and capital allocation once the operating data support it. Keep qualitative judgments separate from a numeric price estimate.

## Architecture decisions to adopt

Build one small Python package with explicit boundaries. Introduce each boundary when an existing path can use it. Keep DuckDB local and use the installed wheel as the deployment unit.

| Boundary | Owned information and behavior | Acceptance test |
|---|---|---|
| Observation and selection | Issuer, class, source, accession, concept, context, dimensions, unit, scale, period, value, public availability, local observation time, mapping version and payload ID | A later restatement cannot change a frozen run. A reconstructed cutoff identifies its information vintage. |
| Financial snapshot | Selected observations, typed missing or conflicting evidence, claim checks, classification, accounting bridges and decision IDs | Every normalized item traces to evidence. Unknown is distinct from zero. |
| Judgment history | Common event format with typed adjustments for statement totals, classification and forecast per-share changes. Preserve before/after, reason, tax, dates, scope and supersession. | Reverse one choice, restore the economic ID and preserve the audit trail. No double adjustment. |
| Economic forecast | Dated opening balances, flows, reinvestment, financing, distributions, share path and scenario assumptions | Price-only changes reuse the forecast. A new judgment affecting earnings changes the forecast identity. |
| Engines and policy | Pure forward projections and optional inversions. Separate evidence eligibility, inference availability and assessment policy. | An unavailable inverse can coexist with a valid forward result. A policy-only threshold change creates a new assessment and reuses the valuation. |
| Storage and reports | Immutable manifest, schema, selected evidence, code and dependency versions, policy, quote, prior ID and engine results | Read old reports across upgrades. Strict recomputation requires the original compatible environment. Historical recalculation never advances current state. |

Unify judgment semantics before moving existing data. Retain read compatibility with both stores. Today [load_run](https://github.com/prashsub/AccountingForValuation/blob/e38018fa0a6b7f53164eaaa1a50b354b54e3f8dc/valuation/review.py#L167-L190) requires the exact code version even to load the previous assessment for a new run. Test upgrades with an old fixture before migration. Distinguish public availability, what this installation had actually observed, and exact stored replay.

### Reuse, differentiation and deployment

The branch's [reuse evaluation](https://github.com/prashsub/AccountingForValuation/blob/e38018fa0a6b7f53164eaaa1a50b354b54e3f8dc/docs/REUSE.md) documents overlapping work. Market uniqueness remains unproven. The practical differentiator to demonstrate is a two-filing comparison where a contributor can inspect a reported fact, undo a judgment, rerun two methods and account for the per-share change. Attribute new filings, price, judgment, forecasts and policy separately. Show any unexplained remainder. Current same-date bridges only cover part of that workflow.

- Retain DuckDB and tzdata, the two declared third-party runtime dependencies. Keep the direct SEC reader as a baseline. Test EdgarTools as an optional adapter on a real inline filing with consolidated and segment contexts, an extension, conflicting units, and a later amendment. Score context selection and abstention as well as numbers. Use AsOf as a historical benchmark. Reproduce upstream issues independently before proposing a small neutral fixture.
- Preserve the existing GPLv3 license text. Record provenance and permissions before any relicensing decision. For contributors, add an offline quickstart, a small example adapter, interface tests and a compatibility matrix. Package demo fixtures with importlib.resources and test from an empty working directory.
- For Databricks, first run the same wheel on one staged offline fixture using a single serverless job through a bundle. Compare canonical economic inputs, results and warnings with local execution. Exclude environment-specific timestamps from parity comparisons. Keep persistent state behind a storage adapter. Later evaluate immutable files and Delta tables in Unity Catalog. Do not depend on live SEC access until tested. Free Edition has serverless-only compute, usage limits and restricted outbound domains. No deployment has been verified. See [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) and the [wheel bundle guide](https://docs.databricks.com/aws/en/dev-tools/bundles/python-wheel).

### Delivery sequence

1. **Repair history and evidence.** Resolve the four cases, preserve previous data and rerun all tests. Review for a research-preview merge.
2. **Demonstrate a real change.** Normalize one operating company over two filing dates and one amendment or correction. Reproduce the prior result, capture a new judgment and compare the per-share change. Publish a redistributable synthetic equivalent with a complete audit trail.
3. **Prove extensibility.** Compare the alternate provider on that case. Then run a second, independently calculated engine on shared forecasts with a reconciliation report.
4. **Prove portability.** Run the identical public example locally and on Free Edition. Add periodic refresh only after observing successful replay and safe handling of missing evidence.

---

## Copy into the existing Windows Codex implementation session

Attach the companion test file. The following prompt is deliberately limited to the first sprint.

```text
Work in the existing prashsub/AccountingForValuation checkout on codex/penman-v2.
Read AGENTS.md if present, docs/HANDOFF.md and docs/REVIEW.md. The reviewed base
is e38018fa0a6b7f53164eaaa1a50b354b54e3f8dc. Confirm HEAD, upstream and local
changes. Preserve other work. If the branch has advanced, identify the relevant
diff and check whether each finding still reproduces. Do not reset or rebase.

Goal
Repair the evidence and history behavior in the attached independent review.
Keep the current valuation equations, public API and private evidence intact.
Do not apply the old foundation patch. No broad rewrite or new dependency.

First reproduce
Run the existing suite from source and from an installed wheel. Add the attached
test_afv_review.py to tests. Extract shared public fixture helpers if useful.
On the reviewed commit expect 96 original passes, one new arithmetic pass and
four new failures. Capture the actual results. Do not mark failures xfail,
weaken expectations, or silently regenerate expected values.

Implement small focused changes
1. Separate immutable SEC filing content from ordered selection history.
   Preserve A-B-A reversions, idempotence, deterministic ties, rollback and
   conflicting-fact quarantine. Support existing databases without fabricated
   vintage history. Cover reopening, offline reads and migration from old data.
2. Prevent ordinary scans and refreshes with earlier effective cutoffs from
   displacing latest. Preserve ticker and CIK/class aliases and current reports.
   Verify explicit --as-of, equal-cutoff reruns, mixed issuers and failed runs.
3. Bind reviewed decisions to a stable economic source fingerprint per claim
   within the ledger. Reject reused IDs with altered economic evidence before
   publishing any result. Allow price-only updates, equivalent CSV formatting
   and unrelated issuer edits. Test withdrawal and reappearance of a source,
   supersession, reversal, old snapshot access and strict replay.
4. Retry empty financial amendments on the next ordinary refresh, then bound
   retries. Test genuinely empty amendments, later arrivals, unchanged repeats,
   forced refresh and an earlier cutoff. Preserve existing withholding rules.

Document the choices and unresolved limitations in the existing project docs.
Keep normal history, exact replay and reconstructed --as-of semantics explicit.
Include a short architecture decision record for version identity and cutoffs.
Defer ledger migration, new engines, providers, cloud deployment and relicensing.

Verify
Run all tests from source and with an installed wheel outside the checkout using
the public fixtures. Run lint, pip check, git diff --check, offline demo, the
four-step adjustment/reversal and stored replay. Verify no current pointer
or current report moves on rejected input. Confirm the original flat values
150, 150, 131.818182 and 150. Review the staged diff for private material.
Keep private files, raw caches, credentials, contact details, reader material,
generated reports and databases out of Git. Never modify private originals.

Handoff
Follow existing publication authorization. If authorized, push only normal
fast-forward commits to the same feature branch. Otherwise stop at local
commits. No force push, PR, master update, merge, release, external contact,
deployment or license change. Return the exact commit, remote verification
status, diff from e38018f, before/after tests, migration behavior and any
remaining failures. Flag any change to financial output for independent review.
```
