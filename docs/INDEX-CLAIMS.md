# Recovering previously priced holds

This [optional extension](ADR-021.md) uses the [financial comparison](INDEX-FINANCIAL.md) unchanged as its starting point. The roster was selected later than the comparison. The output cannot establish historical index membership or investment suitability.

## Private replay

```text
python -m valuation.index_claims --run ANNUAL_RUN --facts FACTS_ZIP --archives FIRST_ZIP SECOND_ZIP --session 2026-11-12 --review PRICE_REVIEW --grant PRICE_GRANT --consent GROWTH_CONSENT --approval RECOVERY_APPROVAL --sector-review SECTOR_REVIEW --sector-grant SECTOR_GRANT --claims-review CLAIMS_REVIEW --claims-grant CLAIMS_GRANT --out NEW_PRIVATE_DIRECTORY
```

The review pins run (annual directory ID), session and entries for exactly the eligible symbols. Each entry includes padded cik, annual accession, end, eps, reason, sources (issuer SEC archive URLs), available_by (pre-session availability bound), route and proof. A hold leaves the prior exclusion in place. Recovery requires basis_reviewed set to true after checking the original statements, participation, intervening events and applicability of the chosen route. A reviewer must determine whether a different exhibit describes the same fiscal claims. Use whole shares and USD. The separate grant binds scope priced-claims-1, session, review_sha256 and upstream_sha256 (sector grant) over index_sources.encoded bytes. No grant is created by the CLI.

Read issuers.csv for one row per issuer. The claim and original_hold columns identify the cohort and prior issue. A recovered share count can still lead to a model refusal. Use hold_10 to distinguish these cases. Growth and bounds files remain exclusive at 10%. All upstream withdrawal rules apply.

## Calculations

- The fiscal, reported and arithmetic routes use an independently reviewed fiscal count, a direct count or issued less treasury shares respectively. Check against the weighted average within 5% and against a comparable cover within 5% when available. Never use the mean as the denominator. The arithmetic route needs a cover and explicit evidence for the issued label. The issued net route avoids deducting treasury twice.
- Classes require positive counts and equal economic participation. Sum outstanding units, deducting treasury only for gross counts. Where the primary outstanding count and combined treasury are both available, check both issuance lines. Accept a one-thousand difference only on separately rounded thousand-share lines with explicit precision evidence. Use the directly disclosed class sum. A paired-issuer unification needs evidence of one-for-one continuity. Its single-issuer cover is partial. Require aggregate agreement with average shares within 1%.
- For cross holdings, subtract the documented subsidiary shares from the gross cover only. For trust shares excluded from earnings, adjust both issued and cover counts. Use rounded cover only when the issued line is rounded to 100 million shares and the cover plus treasury lies within its rounding interval. Apply the original 5% cover stress and preserve the later date. Other fiscal bases retain 1% stress.
- Use parent equity or consolidated equity less reported minority interests. An exact common component tie to consolidated equity is separately labeled. Check preferred claims before using any balance. Unissued or separately presented preferred shares require filing evidence. For preferred carrying deductions use a positive amount and common income. Refuse explicit zero preferred shares. Require distinct source paths for unifications and preferred roll-forwards. A roll-forward uses dated issuance proceeds tied to the preferred capital entries in statements of equity, less the carrying redemption confirmed by cash plus gain. Require a manual check of intervening statements and all surviving series. Missing lines do not prove zero movements.
- A ceiling requires reviewed common EPS and conditions on positive common book no greater than parent equity before stress. Never turn a rounded preferred line into an assumed zero. A range has no midpoint estimate. Keep all nonconvergent outcomes and known event holds.

## November 12 results

On the unchanged November 12, 2026 session the 36 previously priced holds contributed 20 points (18 fiscal, two cover) and one cover-based range at 10%. Nine additional cases had sufficient inputs but no convergent solution. Three of these solved at 8% only. Six retained an evidence or corporate event hold. No prior estimate or close changed. The 220-point objective was reached. The 275 combined objective was missed by three.

| Hurdle | Points | Ranges only | Issuers with either | Held |
|---|---:|---:|---:|---:|
| 8% | 246 | 61 | 307 | 193 |
| 10% | 220 | 52 | 272 | 228 |
| 12% | 197 | 41 | 238 | 262 |

Three preferred allocations have filed basic EPS differing from common income divided by reported average shares by more than half a cent (roughly 1.2 to 1.5 cents). Two contribute 10% points and one solves only at 8%. The filing checks corroborated the selected basic EPS. The claims reader relies on the manual basis review and does not automatically explain the differences. Retain them as a caution on economic attribution.

There are 195 points supported at all three rates. Do not pool rates. These are conditional estimates on a later-selected roster. Manual decisions include class equivalence, rounded counts, participation and preferred carrying amounts. The 13 inherited senior-exposure ranges still depend on a common equity ceiling. The addition of one further ceiling range brings the count with that limitation to 14. Excluding those ranges leaves 258 insights. Reviewed growth remains separate.
