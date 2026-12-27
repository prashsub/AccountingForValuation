# From ticker to investment review

**Product charter · December 26, 2026** · [Vision](VISION.md#v1-definition-of-done) · [Roadmap](ROADMAP.md#v1-shipping-plan) · [Work queue](BACKLOG.md) · [Product issue](https://github.com/prashsub/AccountingForValuation/issues/8)

An investor enters a ticker and a review date. The system explains what existing earnings support, how much of the dated price depends on growth, what that growth demands of the business and what changed since the last review. Every material number leads back to the evidence available at the time. Review periodically and after material filings. Keep forecasts small, explicit and independent of market prices.

## What we can prove today

[R14](docs/reviews/890c1fb/README.md) established a reviewed, assisted local workflow for eligible domestic operating-company common shares. A later filing supported business analysis but lacked the evidence for a second valuation. [R13](docs/MODULE-RELIABILITY.md) preserved independent financial reads and local metric lineage. Identification, reconciliation and valuation fell short of the R12 targets. Tests establish correctness for the cases exercised. Measure breadth separately.

| Gap at the R14 baseline | Evidence needed to close it |
|---|---|
| A new ticker still needs setup | One installed workflow discovers the dated claim and original documents without per-company request lists. An ambiguous match explains how to resume. |
| The ledger accepts a missing profile | Every verified issuer has a private, versioned file even when no adjustment applies. A later filing rechecks only affected decisions. |
| Manual onboarding may repeat | Trace a decision from one issuer to a reusable rule, a second issuer and a rejected near match. Measure work saved and reverse the treatment. |
| The study selects Penman directly | Select two methods through one interface over the same stored snapshot. Removing Penman leaves intake, accounting and the other method working. |
| An earlier estimate replayed successfully | Reproduce two independently supported estimates and closes for the same claim. Explain the difference and demonstrate a separate justified refusal. |
| Local metric projections exist | Run the governed Databricks pipeline on real authorized evidence. Trace a metric through the dimensional model to a filing and test restricted access. |

## Commitments

1. **Accept any symbol as a request.** Resolve issuer, security, class, venue and validity at the cutoff. Limit the initial valuation promise to [supported claims](docs/SUPPORT.md). Keep partial financials and explain missing inputs, conflicts and recovery steps. Treat specialist cases separately.
2. **Remember the business.** Automatically provision one private profile per verified issuer. Scope alias histories and judgments to the right claim, dates and evidence. Expect assistance for roughly the first hundred companies. Record why a decision was needed, test general and industry patterns, and keep genuine exceptions local. No ticker-specific valuation code.
3. **Persist before computing.** Preserve permitted originals, observations, reported and normalized accounts, reversible judgments and reconciliation status. Keep versions, source rights, economic periods and information availability. A second method must be able to reuse financials without refetching, reparsing or importing Penman.
4. **Keep accounting separate from price.** Freeze a conditional estimate and its assumptions before joining a compatible permitted raw close. Label the no-growth benchmark, valuation, premium, implied residual earnings growth and evidence for sustainability separately. A missing or revoked quote removes dependent conclusions. Never force an investment verdict.
5. **Use one financial implementation.** The local package remains independently usable without cloud or brokerage access. The full review uses the same calculations over governed data, dimensions, metric views and dated relationships. Prove an investor can trace and challenge an answer before packaging.

## Product scorecard

Lead with **valid implied growth results divided by all in-scope security dates**. Report this fraction first without assistance and again after adjudication. A priced row with an invalid inverse stays in the denominator. Also report unique issuers and the counts below.

| Measure | Denominator | Acceptance target |
|---|---|---|
| Dated identity verified | All in-scope security dates | 100% |
| Valid private profile | All verified issuers, including partial and specialist cases | 100% |
| Eligible filing discovery | All in-scope security dates | At least 95% |
| Reconciled common claim | All in-scope security dates | At least 90% |
| Defensible valuation, assistance disclosed | All in-scope security dates | At least 80% |
| Compatible permitted close | Defensible valuations | At least 95% |
| Traceable results | All reported results | 100% |
| Repeated valid decisions, needless downloads on unchanged refresh, unexplained failures | Count each separately | Zero each |

Freeze the existing benchmark and reserve separate unseen development and evaluation samples before testing. Preserve the original R12 definitions and comparison. Apply the coverage targets to each ordinary-company cohort separately after assistance. Report price quality tiers and successful inversions separately. Show counts, rates and exclusions. Unknown identity or missing evidence cannot remove an ordinary attempt. An empty denominator is unmeasured. Retain support limitations, specialist attempts, blocked and failed cases. Never use the sealed holdout as development data.

Record first-pass, assisted and refresh runs separately, including actual analyst minutes, interventions, reused decisions, downloads, invalidations and the first unresolved reason. Use unknown for unmeasured effort. At each handoff record the largest remaining gap, its impact, the next test and who decides. Compare a fixed benchmark over time. Once a new issuer informs a fix, mark it as seen and use a fresh blind sample for future generalization claims.

## Decision rights and delivery

[Acceptance](ACCEPTANCE.md#v1-release-evidence) defines proof. [BACKLOG.md](BACKLOG.md) alone sets order, mode and status. A local module ships to the next module with versioned inputs and outputs, a positive case, a failure, recovery and independently reproducible evidence. Retain review gates for financial policy and exact revisions. A coverage miss keeps R16-04 open. Continue local correctness and coverage work. R19 and later milestones require independent coverage acceptance and an explicit owner decision to resume.

The owner's first hands-on review follows the integrated Databricks demonstration. Prior calendar targets for freeze, candidate and release are retired. Freeze the verified scope at R23 and consider distribution at R24 only after separate acceptance and explicit authorization. Keep the R14 baseline reproducible.

No grant follows from this charter. Keep actual lists, issuer profiles, research, receipts, contacts and credentials private. Obtain scoped permission for acquisition, cloud transfer, workspace use, spending and publication. Preserve existing holds. No brokerage integration, continuous monitoring, trading, broad forecasting program or mandatory paid service.
