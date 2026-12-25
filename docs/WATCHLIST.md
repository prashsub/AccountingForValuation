# Local watchlist research

## First transfer at 1feb654

After a clean fast-forward, before any application changes, used the installed R6 wheel outside the checkout with a fresh output directory and the original private business profile. Both `valuation evaluate COST --as-of 2025-12-19 --growth` and `valuation evaluate COST --as-of 2026-12-18 --growth` exited 2 with “Check active profile and filing permissions.” Times were 1.92 and 1.17 seconds. No COST profile matched. The histories, forward estimate, anchor and price comparison were withheld. Both logs and the original JSON and HTML are retained privately. The existing annual path expects a fixed year end, interim inventory, confirmed security, annual mapping, calibrated cases and dated persistence decision. The legacy lease controls reproduce on both dates but cannot supply a new valuation.

| Decision | 52-week annual end / available | 12-week Q1 end / available | Prior Q1 end | Days to decision |
|---|---|---|---|---|
| 2025-12-19 | 2025-08-31 / 2025-10-09 | 2025-11-23 / 2025-12-18 | 2024-11-24 | 26 |
| 2026-12-18 | 2026-08-30 / 2026-10-08 | 2026-11-22 / 2026-12-17 | 2025-11-23 | 26 |

Existing issuer-only facts and submissions identify annual accessions 0000909832-25-000101 and 0000909832-26-000093, and Q1 accessions 0000909832-25-000169 and 0000909832-26-000185. The earlier Q1 cash dividend agrees with declarations. The later declaration exceeds cash paid by the disclosed current payable. Book already reflects the declaration. Do not roll that exceptional balance into recurring payout or subtract it twice. The later entitlement timing needs separate evidence before any price comparison. Neither date has a permitted matching quote in the development manifest. The legacy observation is a different session.

Smallest transfer requires binding the source pair to a dated profile, follow contiguous fiscal weeks and distinguish the equity and cash roles. Preserve the R6 one-year economics, withhold any comparison without the correct session and keep special treatments reversible.

## Reusable knowledge

Use the existing private `--config` JSON or `AFV_PROFILE`. Add `company_files` pointing to a private directory and `issuers` keyed by ten-digit CIK. Each runtime entry supplies `symbol`, explicit `metrics_allowed` and `price_allowed` booleans. For original issuer-only exports provide absolute `facts` and `submissions` paths plus `hashes` in that order (SHA-256 of each original file). Keep paths, capture receipts and quotes outside company files. Never include restricted issuers in an export.

One `<CIK>.json` per issuer follows [the real reporting example](../examples/company.json) and the closed [company-1 schema](../valuation/company.py). Unknown fields and treatment names fail. A profile version is a positive integer. Preserve the previous file privately before editing and increment the version. Include the historical listing ID, nonoverlapping ordered alias intervals, fiscal convention, shared mapping, explicit review status, trigger list and one evidence scope per cutoff. `assisted` means analyst intervention, without independent approval. Revalidate against accession, availability, period, claim, source and amendments. A later filing outside a decision date cannot become that decision's input.

For the annual business and quarterly mappings, inspect `valuation.company.load_decision(config, issuer, cutoff)`. It reopens original exports and stores content-addressed decisions under `knowledge` in the configured output. The named rule `separate-payable-1` is confined to the referenced quarter. It requires declared less paid to equal the positive reported payable. It reduces only the recurring payout assumption by that amount. The reported liability and original book stay unchanged. With `enabled` false, a mismatch remains unresolved and blocks extrapolation. Restore the old file and its original exports to reopen that vintage.

## Weekly transfer

With both dated scopes and the existing private inputs configured, run `valuation evaluate COST --as-of 2025-12-19 --growth` and repeat for 2026-12-18. Use the same commands for MSFT. The opt-in company path writes `company` HTML and JSON. Without `company_files` the existing R6 commands retain their original schema and exports.

`weekly.py` follows contiguous weeks, including 53-week years in three-year calibration. Require matched interim lengths and a 52-week annual base. Tie assets less liabilities to disclosed parent equity and the sum of common par, paid-in capital, retained earnings and accumulated OCI. Check affirmative zero preferred shares, both weighted EPS ratios at cent precision and the equity roll. Parent is an indicative common proxy. The calculation does not certify legal priority, event history or future dilution.

For each original fiscal and interim period reconcile comprehensive income plus the equity compensation credit less withholding, retirement debits and declarations to book movement. Reconcile trailing flows by removing the prior like quarter and adding current Q1. Infer net deliveries from the change in ending shares plus retired shares. Estimate annual replacement at the equity retirement cost per share. The tied direct movement already nets withholding. Use it once, separately from the cash repurchase timing difference. Gross award terms, retirement cost as a proxy for future issuance and sustained capacity need review.

The shared `one_year` estimate holds trailing operations, median annual nonoperating income and pooled tax over three fiscal years. Scale net settlement by trailing sales relative to the annual base. Use the common `anchor.freeze` and payout check. The conditional ex-declaration claim carries 26 days from fiscal Q1 end with no further change assumed. The payable treatment changes distribution and retained book. It cannot change level E/r when E is held fixed. For the later date verify the actual post-quarter special entitlement, financing and income consequences before drawing a price conclusion. No weekly price join is admitted without this evidence and supported split history.
