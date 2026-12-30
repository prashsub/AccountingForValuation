# Financials on the historical screen

The [decision](ADR-020.md) covers an optional private screen. The default annual screen, reviewed comparisons and all REIT holds remain unchanged. Use only the approved settlement files and original Company Facts ZIP. The roster was selected after the session. This is a retrospective comparison, unsuitable for a historical trading simulation.

## Reading a result

Start with issuers.csv for one row per CIK. companies.csv preserves every listing. financials.csv isolates the new cohort. growth.csv and bounds.csv are disjoint at 10%. Read growth_10 as an annual fraction of residual earnings growth required by the observed price under the model. Negative values are possible. A range has no selected midpoint. Use hold_10 and next_step for exclusions. A company can pass at one rate and fail at another. Never add results across rates.

The [recovery inputs](INDEX-RECOVERY.md) and [inverse checks](INDEX-IMPLIED.md) still apply. In the financial cohort the calculation uses the last eligible annual filed before the session, reported positive basic EPS, the settlement close and common book per share. It solves `g = (r × price − EPS) / (price − book)`. Reprice the central solution within a cent and check every corner with half-cent EPS and price perturbations and 1% book stress (5% for cover proxies). Withhold unstable or inadmissible solutions. No extrapolation of earnings or forecast is stored.

- Prefer parent book. Use consolidated equity less separately reported minority interest when supported. Preserve the existing exact-component and conditional ceiling paths for ordinary allocations.
- For distinct preferred claims use positive, unambiguous fiscal USD carrying values, including paid-in capital when disclosed. Reject conflicting amounts. Do not substitute par per share, redemption price or liquidation value. The private review checks that any positive preferred line used represents carrying value. Deduct it once. Keep the parent and deduction alongside the net amount. Require positive common income and average shares. A difference over half a cent from reported EPS requires specific annual EPS evidence, such as a participating securities allocation. Retain the difference and use filed EPS. The older bounded method is unchanged.
- Reviewed equal economic units require positive class counts within 5% in aggregate of average basic shares. Participating securities require separate evidence of equivalent participation. Voting, liquidation and conversion rights can differ. These are conditional proxies. Where the reported count actually labels issued shares, require the matching issued fact, an explicit treasury deduction, zero preferred shares and independent cover agreement within 1%.
- A format or control-date correction needs a pinned amendment, reviewed explanation and no conflicting matching financial observations. Require the same instant balance and share observations in the original and amendment. Retain other flags. Never use a later annual to supply earlier earnings. Check earlier accessions separately. Hold known basis changes and unresolved identities. A share-count check alone cannot exclude every corporate action.
- price_to_book and eps_to_closing_book are descriptive ratios using the selected book. The latter uses a closing or proxy denominator and differs from return on opening equity. The common hurdle is a scenario. It cannot establish capital adequacy or sustainable growth.

## Replay on the workstation

Use an approved private review and grant. Keep both outside the distribution.

```text
python -m valuation.index_financial --run ANNUAL_RUN --facts FACTS_ZIP --archives FIRST_ZIP SECOND_ZIP --session 2026-11-12 --review PRICE_REVIEW --grant PRICE_GRANT --consent GROWTH_CONSENT --approval RECOVERY_APPROVAL --sector-review SECTOR_REVIEW --sector-grant SECTOR_GRANT --out NEW_PRIVATE_DIRECTORY
```

The sector review records run (annual directory ID), session and entries keyed by every eligible symbol. Each entry pins company, padded cik, frozen accession, session-selected annual accession in annual, description, cusip, decision (match or hold) and reason. Check issuer and security identity and known events before matching. A hold may have no clearing identity. Only exact symbols are eligible.

Optional note fields include end, eps, sources (issuer SEC archive URLs), available_by (a documented pre-session upper bound on availability) and reason. Use preferred in whole USD for a carrying supplement, eps_reviewed for a documented allocation, classes and rights (equal common or equal participation) for equivalent units, issued_label for the issued-share correction, and amendment plus correction (format or control date) for a reviewed amendment. Use only literal true for affirmative flags. The availability bound must cover the original filing and any amendment. Verify the notes manually against filings. A URL check cannot authenticate their content.

The sector grant pins scope financial-screen-1, session, review_sha256 of the sector review and approval_sha256 of the recovery approval. Hash canonical index_sources.encoded bytes. Preserve every upstream permission and file check. Missing authorization suppresses the combined screen. Mismatched pins fail closed. Never continue using an earlier export after withdrawal. The manifest, coverage and five CSVs are content-addressed. Compare the ID after an authorized replay.

## November 12 financial results

The private installed run matched 386 prices on a roster of 500 companies and 503 listings. Financials supplied 64 prices among 77 issuers. At 10%, 43 gained points, three gained ranges and 31 remained held. Of the added points, 19 use a preferred deduction, five use a cover count and 15 rely on supplemental filing notes. These groups overlap. Without those 15 notes the remaining screen would have 185 points and 51 ranges if those issuers were withheld entirely.

| Equity hurdle | Points | Ranges only | Companies with either | Held |
|---|---:|---:|---:|---:|
| 8% | 225 | 60 | 285 | 215 |
| 10% | 200 | 51 | 251 | 249 |
| 12% | 180 | 40 | 220 | 280 |

All 157 prior points, 48 prior ranges and other prior-sector calculations were preserved. Of the 200 points, 180 have a point at all three rates. At 10%, 13 inherited ranges still assume a ceiling despite senior exposure. Excluding just those leaves 238 companies with a point or range. No adjudication of the economic rights of every class or completeness of corporate action history is implied.

Use the [coverage roadmap](../ROADMAP.md#sp-500-coverage-roadmap) to distinguish recoverable evidence from failures of the model itself. The 27 REITs remain held. This experiment does not advance the reviewed growth count.
