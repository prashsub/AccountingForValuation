# AccountingForValuation · Research vision and architecture review

Private discussion draft · December 23, 2026 · [Reviewed revision 4f686f0](https://github.com/prashsub/AccountingForValuation/commit/4f686f041713ea36531deee16c0af431b0f2a19e) · M9-02

**Recommendation** · Keep the local Python engine. Tighten how it identifies a business, an economic input and a comparison before building explanations around the outputs. A future dimensional model can be a read-only projection of those records. No new platform is needed for the current work.

## A vision worth keeping

An investor can open any historical assessment and answer four questions.

1. What was reported, what did we adjust, what did we assume and what earnings would the dated price require?
2. What moved since the previous assessment and how much did each change contribute?
3. Which businesses were comparable at that date, and do we reach the same conclusion after allowing for differences in leverage, risk, reinvestment and accounting?
4. What evidence supports the interpretation, what contradicts it and what would change the conclusion?

A valuation is a conditional calculation. A peer comparison is a separate benchmark. A management explanation is an attributed statement. The application should label all three and let the reader challenge each on its own merits.

### A future example

Imagine an investor asking why a retailer looks inexpensive against two competitors. Show the implied operating profit at the dated price, then compare normalized margins on consistent fiscal windows, currency, lease treatment and business mix. Show the selected peer set and excluded companies. Link a management statement about temporary costs alongside contrary evidence from a later *eligible* disclosure. Run a persistent-cost scenario as a new assessment with an explicit assumption change. If the evidence cannot distinguish the explanations, say so. A relative discount alone cannot establish intrinsic undervaluation.

## What the live implementation already gives us

- [Observations](https://github.com/prashsub/AccountingForValuation/blob/4f686f041713ea36531deee16c0af431b0f2a19e/valuation/observations.py#L52-L151) preserve issuer, claim, context, dimensions, units, period, availability, receipt, source mapping and separate economic and source identities. The economic identity contains the amount, so keep a separate series key for following a metric over time.
- [Selection](https://github.com/prashsub/AccountingForValuation/blob/4f686f041713ea36531deee16c0af431b0f2a19e/valuation/selection.py#L31-L75) distinguishes public availability, local knowledge and frozen evidence. Preserve those distinctions for documents and economic releases. The current annual watchlist uses the public cutoff. [Annual scope](https://github.com/prashsub/AccountingForValuation/blob/4f686f041713ea36531deee16c0af431b0f2a19e/docs/WATCH.md) is intentionally narrow and consolidated.
- [Operating methods](https://github.com/prashsub/AccountingForValuation/blob/4f686f041713ea36531deee16c0af431b0f2a19e/valuation/cashflow.py#L74-L96) and [reconciliation](https://github.com/prashsub/AccountingForValuation/blob/4f686f041713ea36531deee16c0af431b0f2a19e/valuation/case.py#L292-L327) already share a forecast. [The annual assessment](https://github.com/prashsub/AccountingForValuation/blob/4f686f041713ea36531deee16c0af431b0f2a19e/valuation/assessment.py#L164-L178) records requests separately from [private attempts and display views](https://github.com/prashsub/AccountingForValuation/blob/4f686f041713ea36531deee16c0af431b0f2a19e/valuation/assessment.py#L256-L307). Keep the display allowlist. A private research relationship does not make its source public.

## Findings to address while the contracts are young

These are proposals for discussion. They have no assigned sprint or GitHub issue.

### 1 · Make historical comparisons safe across identifiers

[The batch reader](https://github.com/prashsub/AccountingForValuation/blob/4f686f041713ea36531deee16c0af431b0f2a19e/valuation/batch.py#L205-L224) checks issuer continuity when known. [Direct evaluation](https://github.com/prashsub/AccountingForValuation/blob/4f686f041713ea36531deee16c0af431b0f2a19e/valuation/assessment.py#L158-L176) checks the prior symbol and cutoff only. It accepted two synthetic issuers sharing a symbol and reported a filing-driven per-share change. The batch path cleared the predecessor when the issuer changed. In a separate test, relabeling the same claim and filing under a different ticker in the existing store produced a conflict, while a clean store priced it.

Use the pinned prior request to check issuer, claim, compatible share basis and comparison scope in one shared validator. Treat a ticker as a dated alias. Require documented continuity for renames, splits and reorganizations. Withhold the comparison when uncertain. Keep the standalone valuation available when independently supported. Deliberate peer comparisons need their own operation, never a historical predecessor link.

**Acceptance check** · Both entry points reject a false history on ticker reuse. A documented alias change preserves continuity without allowing a conflicting fact to replace the original. Existing views still replay.

### 2 · Separate receipt, economic inputs and explanations

[Batch selection and binding](https://github.com/prashsub/AccountingForValuation/blob/4f686f041713ea36531deee16c0af431b0f2a19e/valuation/batch.py#L121-L159) use the entire canonical document for the snapshot key, but exclude receipt time from the conflict check. [Judgments](https://github.com/prashsub/AccountingForValuation/blob/4f686f041713ea36531deee16c0af431b0f2a19e/valuation/batch.py#L48-L67) target the whole document. [Forecast and attribution](https://github.com/prashsub/AccountingForValuation/blob/4f686f041713ea36531deee16c0af431b0f2a19e/valuation/assessment.py#L123-L143) use a key that also changes with code and elapsed time. [The change label](https://github.com/prashsub/AccountingForValuation/blob/4f686f041713ea36531deee16c0af431b0f2a19e/valuation/assessment.py#L242-L255) consequently treats several distinct events as changed assumptions.

Preserve full source identity and every receipt. Separately identify the selected economic inputs, their units and scope, mapping rules, judgment basis, forecast assumptions, engine versions, time and quote. Reuse a judgment only when its reviewed evidence is demonstrably equivalent. Never discard audit identity or silently remap old judgments. For a changed source that needs review, identify exactly what changed. Keep full software revision for reproducibility even if caches eventually use narrower keys.

**Acceptance check** · Receipt alone creates an audit event with zero economic impact. Time passing is labeled explicitly. A quote-only change affects comparison. Show multiple simultaneous changes and an unexplained remainder when needed. Retain a distinction between a calculated driver and a possible business cause.

### 3 · Preserve a path from a number back to its inputs

[Annual normalization](https://github.com/prashsub/AccountingForValuation/blob/4f686f041713ea36531deee16c0af431b0f2a19e/valuation/annual_feed.py#L198-L214) emits a small economics dictionary and a separate map of fact IDs. [The display schema](https://github.com/prashsub/AccountingForValuation/blob/4f686f041713ea36531deee16c0af431b0f2a19e/valuation/assessment.py#L94-L116) fixes two methods and specific grid fields. That works for the current reader. It would be costly to have every future consumer guess what each field means.

At the next schema change, add an internal, versioned result per method and scenario with amount, unit, basis, applicability, diagnostics and input references. Keep the old reader and project the current display from the richer record. Start with one metric that has a second consumer. For operating profit, trace the reported tag, lease allocation, adjustment, assumed tax and calculation version through to after-tax operating profit. Keep market-implied operating profit separately named. Reuse tested functions for definitions and expose metadata alongside them. Do not duplicate formulas across Python, SQL and prompts.

**Acceptance check** · A contributor can trace a displayed metric back to selected facts, assumptions and a versioned calculation. A third method can report unavailable without changing older results. A restricted field cannot reappear through a derived explanation.

## A future analytical model

Build only when an actual research question needs it. Begin with small local SQL views and a versioned set of definitions. Avoid joining raw facts, peer memberships and scenarios into one wide table that multiplies financial amounts.

| Future record | What one row represents | Guardrail |
|---|---|---|
| Observation | One supplied fact in one filing context and vintage | Preserve dimensions. Unknown scope differs from verified consolidated scope. |
| Valuation result | One assessment, method, scenario and metric version | Declare currency, unit, claim, valuation date and aggregation rule. Never sum per-share values across scenarios. |
| Peer membership | One issuer or segment in one versioned comparison set for an effective interval | Preserve selection rationale, knowledge date, segment exposure and exclusions. Freeze membership for replay. |
| Economic series | One geography, observation period, series and release vintage | A revision published later cannot enter the original assessment. |
| Evidence assertion | One attributed claim linked to a permitted source location and relevant entity or metric | Keep publication, observation, access scope, interpretation and contradicting references distinct. |

Add relationships such as segment competes with segment or disclosure discusses metric as dated rows first. A dedicated graph, vector index, hosted API or Databricks adapter should earn its place against a concrete volume, latency or retrieval requirement. Keep the engine usable offline without any of them.

## When to revisit

| Trigger | Smallest useful experiment | Evidence to go further |
|---|---|---|
| M9 output review | Run the identity and receipt checks below before relying on automated explanations. | Accurate history, change labels and replay. |
| M10 audit readout | Pick one tested Penman-related metric with two real consumers. Document its meaning, applicability and references. | Users can reconcile both displays to one calculation. |
| First credible peer comparison | Freeze a dated cohort of three genuinely comparable businesses. The ten-industry test panel is a coverage exercise. | Historical replay reproduces the same cohort and explains exclusions. |
| First narrative question | Link two permitted, dated disclosures with opposing interpretations to one measured change. | Each statement has a source, all sources passed cutoff and access checks, and removing narrative data leaves the original calculation unchanged. |
| Only after the above | Let an agent query approved results and retrieve evidence. Save proposed scenario changes separately. | A reviewer can reproduce the numbers, inspect contradictory evidence and reject an unsupported explanation. |

## Verification notes

Ran `python -m pytest -q tests tools/test_check_plan.py` on the pinned source using a local environment. **284 passed**. Additional checks used temporary directories and original synthetic fixtures. These were exploratory checks outside the counted suite. No real-company data, independent book audit or hosted deployment was tested.

| Reproduction on the ORCH fixture | Observed behavior |
|---|---|
| Run [the batch fixture](https://github.com/prashsub/AccountingForValuation/blob/4f686f041713ea36531deee16c0af431b0f2a19e/tests/test_batch.py#L8-L25) twice unchanged | Second run performed selection only. |
| Change only the filing's `observed` time from February 5 to February 6, 2026 | Normalization and forecast reran. Price and value changes were both zero. Driver was `assumptions`. |
| Repeat that receipt change with the [existing adjustment fixture](https://github.com/prashsub/AccountingForValuation/blob/4f686f041713ea36531deee16c0af431b0f2a19e/tests/test_batch.py#L125-L156) | New assessment withheld for `decision`. Original adjusted view replayed exactly. |
| Advance February 3 to February 4, 2026, keeping the same filing and close amount | Carry changed the per-share value by approximately 0.00632. Driver was `assumptions`. |
| Call `assessment.evaluate` with a prior ID, same symbol, different issuer, accession, snapshot and updated economics | A cross-issuer change in value appeared. Through `batch.refresh` the prior was cleared. |
| Relabel both symbol and quote security from ORCH to PEAR for the same issuer and accession | Existing store withheld for conflict. Fresh store priced it. |

## Keeping the vision alive with little overhead

Keep this private draft through M10. At the M10 readout, decide whether to promote the vision, future example and trigger table into a short `docs/VISION.md` linked once from the roadmap. Keep verification findings separate from enduring product intent. Record an architecture decision only when a trade-off is actually settled. Move a proposal into the existing backlog only once it has a user question, acceptance example and reason to act. No duplicate tracker or recurring meeting is necessary.
