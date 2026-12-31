# Unified Penman Investment Assessment

**Product charter · December 30, 2026** · [Implementation queue](BACKLOG.md) · [Assessment guide](docs/INDEX-ASSESSMENT.md)

An investor should be able to select a company and a date and understand what existing earnings support, what part of the price depends on growth, how demanding those expectations are and what changed since the prior review. Use reported facts first. Preserve every defensible answer when another question cannot be answered.

The first deliverable is one local, repeatable assessment per issuer across a dated S&P 500 roster, with source references and recoverable limitations. Show up to five reported years, distinguish actual earnings from historical proxies and supported normalization, and compare a compatible price with flat earnings at 8%, 10% and 12%. Separate the price-independent calculation from the historical extensions. Label unresolved claims, assumptions, measurement dates, sensitivity and price quality. Keep data and company results private.

## Product scorecard

Lead with the number of distinct issuers for which each investor question can be answered. Show where the same company has enough evidence for multiple answers. At 10%, assign one evidence category per issuer. A has a point growth estimate, B a conditional interval only, C an earnings benchmark without supported growth, D reported diagnostics only and E insufficient evidence or a policy hold. Categories describe answer availability. They carry no investment recommendation. Report optional median cases, price matches, standalone book calculations, sensitivity to hurdles and verified reviews separately. Preserve original holds and disclose when the model cannot invert a price.

Track historical growth consistency separately from a claim of future sustainability. Report the comparable population, evidence for and against the required pace, and every reason for withholding a comparison. The two-date experiment isolates price only. Attribution across changed financial statements remains unmeasured. No new numerical quota applies to consolidation. Keep the following original breadth targets and the detailed acceptance gates intact.

| Outcome | Target per 500 companies |
|---|---:|
| Attempted with identity and reason for missing data | 500 |
| Usable five-year financial history | 450 |
| Preliminary no-growth benchmarks | 400 |
| Valid market comparisons with implied growth, after price integration | 375 |

Count each CIK once and report listing counts separately. Publish the basic EPS capitalization count separately from the count with a valid common book and residual earnings calculation. Report the number of missing and specialist cases and the three most frequent barriers. Record additions and losses between snapshots. Never count repeated dates, rates, classes or limited EPS-only indications as additional book-based screens. Preserve the roster vintage. Current membership cannot establish historical index membership.

The [first full run](docs/INDEX-SCREEN.md#december-30-2026-workstation-run) identified a ceiling of 393 issuers under the current specialist and class exclusions. Retain the 400 target. Expand coverage through separately assessed specialist or share-class methods. A target cannot justify promoting earnings-only estimates.

## Delivery plan

1. **Public statements.** Start with bulk SEC Company Facts and dated filing metadata. Persist the originals and standardized annual observations locally. Refresh changed evidence, preserve prior snapshots and trace each selected field back to its filing.
2. **Preliminary screening.** Calculate only what the inputs support. Show the flat earnings assumption and the 8%, 10% and 12% sensitivities. A missing cash flow line cannot prevent an otherwise supported earnings calculation. Uncertain ownership, units, splits or periods limit dependent outputs.
3. **Price comparison.** Freeze price-independent results before matching a permitted close to a specific security and review date. Explain the premium and implied perpetual growth in residual earnings. Preserve standalone outputs without prices.
4. **Deeper research.** Use the existing assisted workflow for selected companies, complex claims and accounting judgments. Keep its original ledger and acceptance targets. The index screen grants no rights to a purchase recommendation or promotion to an approved valuation.

Use local Python and existing dependencies first. Keep the screening path optional. Require independent method review before adopting a financial policy. Record uncertainty, avoid invented zeroes, and retain evidence for failures. No expanded forecasting, UI, deployment, scheduled collection or paid service in the bulk sprint. The 400-company target measures book-based benchmarks. The older roadmap's platform and release conditions continue to govern those later activities.

## Detailed research commitments

The following December 26 baseline and acceptance criteria continue to apply to the detailed research workflow. They do not determine which financial fields the index screen may display.

### What we can prove today

[R14](docs/reviews/890c1fb/README.md) established a reviewed, assisted local workflow for eligible domestic operating-company common shares. A later filing supported business analysis but lacked the evidence for a second valuation. [R13](docs/MODULE-RELIABILITY.md) preserved independent financial reads and local metric lineage. Identification, reconciliation and valuation fell short of the R12 targets. Tests establish correctness for the cases exercised. Measure breadth separately.

| Gap at the R14 baseline | Evidence needed to close it |
|---|---|
| A new ticker still needs setup | One installed workflow discovers the dated claim and original documents without per-company request lists. An ambiguous match explains how to resume. |
| The ledger accepts a missing profile | Every verified issuer has a private, versioned file even when no adjustment applies. A later filing rechecks only affected decisions. |
| Manual onboarding may repeat | Trace a decision from one issuer to a reusable rule, a second issuer and a rejected near match. Measure work saved and reverse the treatment. |
| The study selects Penman directly | Select two methods through one interface over the same stored snapshot. Removing Penman leaves intake, accounting and the other method working. |
| An earlier estimate replayed successfully | Reproduce two independently supported estimates and closes for the same claim. Explain the difference and demonstrate a separate justified refusal. |
| Local metric projections exist | Run the governed Databricks pipeline on real authorized evidence. Trace a metric through the dimensional model to a filing and test restricted access. |

### Commitments

1. **Accept any symbol as a request.** Resolve issuer, security, class, venue and validity at the cutoff. Limit the initial valuation promise to [supported claims](docs/SUPPORT.md). Keep partial financials and explain missing inputs, conflicts and recovery steps. Treat specialist cases separately.
2. **Remember the business.** Automatically provision one private profile per verified issuer. Scope alias histories and judgments to the right claim, dates and evidence. Expect assistance for roughly the first hundred companies. Record why a decision was needed, test general and industry patterns, and keep genuine exceptions local. No ticker-specific valuation code.
3. **Persist before computing.** Preserve permitted originals, observations, reported and normalized accounts, reversible judgments and reconciliation status. Keep versions, source rights, economic periods and information availability. A second method must be able to reuse financials without refetching, reparsing or importing Penman.
4. **Keep accounting separate from price.** Freeze a conditional estimate and its assumptions before joining a compatible permitted raw close. Label the no-growth benchmark, valuation, premium, implied residual earnings growth and evidence for sustainability separately. A missing or revoked quote removes dependent conclusions. Never force an investment verdict.
5. **Use one financial implementation.** The local package remains independently usable without cloud or brokerage access. The full review uses the same calculations over governed data, dimensions, metric views and dated relationships. Prove an investor can trace and challenge an answer before packaging.

### Detailed assisted scorecard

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

### Decision rights and delivery

[Acceptance](ACCEPTANCE.md#v1-release-evidence) defines proof. [BACKLOG.md](BACKLOG.md) alone sets order, mode and status. A local module ships to the next module with versioned inputs and outputs, a positive case, a failure, recovery and independently reproducible evidence. Retain review gates for financial policy and exact revisions. A coverage miss keeps R16-04 open. Continue local correctness and coverage work. R19 and later milestones require independent coverage acceptance and an explicit owner decision to resume.

The owner's first hands-on review follows the integrated Databricks demonstration. Prior calendar targets for freeze, candidate and release are retired. Freeze the verified scope at R23 and consider distribution at R24 only after separate acceptance and explicit authorization. Keep the R14 baseline reproducible.

No grant follows from this charter. Keep actual lists, issuer profiles, research, receipts, contacts and credentials private. Obtain scoped permission for acquisition, cloud transfer, workspace use, spending and publication. Preserve existing holds. No brokerage integration, continuous monitoring, trading, broad forecasting program or mandatory paid service.
