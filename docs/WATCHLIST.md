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

## Local dimensional view

`valuation.metric_view` projects the current authorized result. `metrics-1` provides definitions, units and a relationship map inside the view. Treat the source and all private exports as restricted. Rebuild after a permissions change. A saved export cannot revoke itself.

| Grain | Key and scope | Comparison rule |
|---|---|---|
| Source fact | Issuer, source vintage, accession, concept, instant or interval, axes or aggregate scope, native unit, scale and locator | Facts use the original accession available by cutoff. Company Facts reports base units at the consolidated scope, without an inline context ID. Preserve the separate inline locators where available. |
| Interpretation | Snapshot, decision version, issuer, security, cutoff, metric version and period | Keep declaration, payment and payable observations separate from the signed recurring adjustment. One decision references the applicable claim and filing scope. |
| Quote | Digest including security, source vintage, split basis, session, currency and raw close | Only the exact dated common close is admissible. Revocation removes quote edges and derived values. |
| Assessment | Interpretation key plus method, hurdle scenario and applicable quote | Compare one metric and scenario per issuer, security and decision. Withheld measures have no numeric value. Missing evidence can withhold the entire view. |

Issuer to security is one-to-many with dated aliases. A filing has one issuer. Many measures can reference the same snapshot. The sorted measure-to-observation bridge retains unique edges. Calculated outputs link to supporting evidence sets, including reconciliation inputs, rather than additive component weights. Never sum the expanded join. Compare like units and the same fiscal basis. Do not add ratios, balances across time, amounts in different currencies or per-share measures across issuers. TTM and fiscal income are distinct. Method changes require separate review. There is no graph service.

From the private output directory with the installed package, query the two installed pairs as follows.

```python
from pathlib import Path
from valuation.annual_screen import read
from valuation.metric_view import comparison, trace

views = [read(p)["view"] for p in Path("company").glob("*.json") if "view" in read(p)]
books = comparison([m for v in views for m in v["measures"].values()], "book")
for v in views:
    for key, m in v["measures"].items():
        if m["metric"] == "distribution" and m["value"]:
            evidence = trace(v, key)
            print(evidence["judgment"]["rule"]["name"], len(evidence["observations"]))
```

## Annual transfer and recovery

For a company with only annual primary evidence use `annual-ledger-1`, the original `annual` feed, `manifest`, `inventory` and `reviews` paths for the development set only. The issuer entry supplies ticker and permission flags. Use the annual accession and actual end in the profile with `interim` null. Require the calendar convention to match the filed duration. Never relabel the annual balance as a newer quarter. The submissions receipt exposes later interim periods without providing their financial inputs. Annual-only reports list the missing work and remain outside the anchor count.

The installed command is `valuation evaluate TXN --as-of 2025-12-19 --growth` with the configured private profile. Repeat with the second cutoff and another active alias. The command returns 2 on a partial report and 0 for an anchor. The annual path reopens the verified primary and complete inventory via `earnings.restore` in statement mode. Compare direct parent equity to assets less liabilities and any disclosed outside share. A separate consolidated total and disclosed minority amount can identify parent equity by subtraction. Reject competing amounts or an unsupported inference from a blank component. Preserve conditional EPS evidence and any participation allocation separately.

| Added business | First unchanged pair | Reused inputs and manual work | Remaining evidence |
|---|---|---|---|
| Texas Instruments | 0.67 / 0.84 s | One assisted file and two fiscal scopes. Existing claim review, no new numeric overrides. | Participating rights, comparable interim statements and share economics. |
| Chevron | 0.89 / 0.94 s | Same annual path. Confirm direct parent and minority reconciliation. | Verify common numerator, shares, interim distributions and treatment of noncontrolling interests. |
| Caterpillar | 0.71 / 0.68 s | Same annual path. Reconcile parent from consolidated less disclosed minority. | Resolve share count conflicts, financing scope and interim distributions. |

All six initial R7A wheel calls returned 2 with “Check private configuration and output directory” before an issuer was registered. No assumed zero or invented market comparison. One shared annual adapter change covers these presentations. Machine times include process startup and vary with concurrent checks. No reliable analyst wall-time measurement exists. Revisit the company file after changed evidence. Use a new output directory for a new study.

## Ten-company transfer

The next five had no registered issuer in the five-company setup. All first installed calls exited 2 at the same configuration boundary. Each required one assisted company file with two dated scopes, plus a private runtime entry. No hand-entered amounts. Annual estimates are withheld until the missing ownership and forward inputs are reconciled.

| Company | Unchanged seconds in date order | Financial coverage and recovery |
|---|---|---|
| Union Pacific | 0.65 / 0.84 | Annual parent presentation. Verify common numerator, payout and the later interim filing. |
| Chipotle | 1.14 / 0.77 | Annual parent presentation. Check share history, repurchases and the later interim filing. |
| Johnson & Johnson | 0.79 / 0.93 | Actual weekly year ends. Consolidated equity reconciles. Obtain parent-only equity or a separate minority amount. Never infer zero. |
| D.R. Horton | 0.68 / 0.99 | September year ends already available at each cutoff. Validate direct equity movements, outside claims and common allocation. |
| Waste Management | 0.86 / 0.92 | Annual parent presentation. Resolve opening and closing count discrepancies and subsequent distribution evidence. |

Only the consolidated-only presentation required a shared change in this group. The common income allocation, period-end equity and share count have separate evidence thresholds. A tied balance does not certify an allocation. Keep fiscal labels visible when comparing year-end observations to more recent interim periods. A missing quote or valuation remains unavailable in all coverage totals.
