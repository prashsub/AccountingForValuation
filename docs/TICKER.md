# Single-ticker research

[ADR 011](ADR-011.md) permits a conditional annual estimate for local research. This is a narrow, analyst-assisted presentation. The filing must show common capital, retained earnings and OCI, fully traced movements including awards, and an attributable common numerator. A separate participating allocation stops the per-share calculation. Positive evidence supports the reported presentation only. Open charter, event and plan history prevents verification.

## Private setup

Install the wheel per [README](../README.md) and the existing optional inline dependency (`python -m pip install --no-index --find-links $wheelhouse lxml==6.2.1` in the tested Python 3.12 environment). No acquisition command runs. Use a private folder outside the checkout. Restrict access to the operator and keep it out of synchronization and publication.

Set `$env:AFV_PROFILE` to an absolute JSON file path or use `--config FILE`. In the same environment run

```powershell
valuation evaluate MSFT --as-of 2025-12-19
valuation evaluate MSFT --as-of 2026-12-18
```

The private JSON object has these keys. Resolve absolute paths once on the local machine.

- `annual` points to the permission-bearing annual feed with no quotes. `manifest` points to the matching digest-named development manifest beside the source objects. `inventory` points to the inline inventory directory. `reviews` points to the scope map. `terms` points to the pinned instrument review beside its source objects. Use the same annual inputs as [the evidence workflow](IMPLEMENTATION.md). Keep each original document, manifest and observation time. Instrument citations are rechecked against the linked charter and securities description. No use of the affected amendment search or an earlier assessment's eligibility.
- `output` names a dedicated directory for private reports and the local history store. `profiles` is an array. For each reviewed filing copy `symbol`, `issuer`, `security` (security_id), `accession` and `source` (normalization.proof.source) from the annual row. Set `year_end` to MM-DD, `since` to first availability and `through` to the covered cutoff. A matching manifest and feed row at exactly the requested cutoff are still required. Reject overlapping windows at selection.
- Set `mapping` to the verified local concept names for `book`, `income` and `shares`. These assertions can narrow the native reader. They cannot override conflicting facts. Describe assistance and thesis in `assistance` and `rationale`. Use `version` annual-screen-1 and `basis` reported. The three `cases` named bear, base and bull each require numeric `rate`, `retention` and `incremental` as fractions. No assumed price, target value or investment rule.
- Revalidate any new accession. Revert by restoring the previous private profile and receipts. Stop using evaluate to return to earlier workflows. No conversion of earlier records or change to their methods.

## Economics

The first experiment anchors at fiscal close. Begin with reported common earnings after compensation. Each year retain the chosen share of earnings and add the incremental return on those funds to next year's earnings. Net distributions equal earnings less investment. Share count stays fixed assuming replacement at expense. After five years pay the hurdle on final book plus the last residual each year. The shared kernel discounts annual residuals and that flat residual perpetuity, then adds opening book. Distribution parity uses the same terminal economics. This simple stress does not establish sustainable growth, verified class economics or a decision-date value.

## Inherited controls

Both installations at ec3dd0e reproduced 410 application passes and 25 planner tests passed. The nine independent files passed 50 cases and failed three in `docs/reviews/a3d1fcf/acceptance_cases.py`, as at 793145e.

- `test_incorporated_accession_is_independent_of_page_partition[2025-12-19]` and `test_incorporated_accession_is_independent_of_page_partition[2026-11-07]` lose the July 2024 filing date when the linked accession falls outside the recent block.
- `test_unreviewed_amendment_cannot_disappear_on_spacing_change[ 5.03 ,9.01]` misses the required FilingGap because the spaced token escapes the amendment filter.

M16 remains paused. The original cases are unchanged. The indicative route cannot establish completeness of amendments or events.

## Reuse and uncertainty

Request `--level screening`, `fundamental` or `deep`. Only screening is currently achievable on this route. Unverified economics, amendments and intervening events remain explicit. The purchase consumer rejects the provisional schema, including after JSON round trips.

For the dated bridge supply `facts` and `submissions` for this issuer, `interim` for the pinned quarterly primaries and `market` for the private, terms-controlled market manifest. In each dated profile enter the reviewed Q1 accession as `quarter` and the decision date as `distribution_scope` only for the regular calendar verified through that date. Both filed payable schedules and the current quarter must validate. Use the sixth month after fiscal close only. The model values a continuing share, with repurchases included in economic net payout. The first payment settles a liability outside the opening book. Carry the annual ex-payable value at each nominal hurdle using actual days over 365, less the payment on the new declaration carried from its payment date. This is a constant-thesis roll, conditional on no other entitlement change. Leave out the market path for a quote-free run.

Quantify the declaration difference within reported precision and purchases versus cash and withholding using the note's displayed precision. Charge their absolute differences jointly to value once in either direction alongside book rounding. Stress the reported share precision and every outstanding nonvested award settling without proceeds, avoiding overlap with the EPS increment. These are conditional accounting stresses, not outer limits on legal risk or business performance. The entire price comparison must survive the intervals. At a possible crossover withhold direction.

For a reversible forecast exception, add `revision` to the selected profile with `replaces` equal to `valuation.history.digest(original_profile)`, matching `accession` and `through`, a new `rationale` and replacement `cases`. Remove that member to reverse. Keep versioned copies privately. On every run recheck original evidence, permissions, scope and affected assumptions. Only the selected profile enters the forward key. DuckDB caches projections separately from comparisons. Rerun the command to refresh a local report after any change. Static files are private snapshots and cannot revoke copies already exported.

## Read the report

Open the same-date HTML in the configured output directory. The adjacent JSON is its source. The CLI shows the effective date, range, market context and both paths. With no permitted quote the comparison is absent. With no eligible bridge the headline falls back to the fiscal date. With no defensible proxy the command writes the gap and returns 2. A failed configuration or write is a command error. Check the exit code before using the files.

The isolated effect changes one input across the profile's bear and bull settings with other inputs at base. Effects need not add to the scenario spread. Expand the fiscal paths for the residuals and distributions and the last panel for exact values and locators. The changes section compares the last distinct successful snapshot at this date or the closest earlier available date. An unchanged rerun preserves that original comparison. Later filings cannot become the prior for an earlier run. No private quote, source path, extracted evidence or report ships with the package.

## Two original information sets

The research inputs use the original annual accession, statement period, filing date, acceptance, conservative first usable date and exact USD or share unit from locally retained SEC Companyfacts and submissions. The private profile binds both source hashes in `export_hashes` (facts first). New filings require review against the corresponding vintage. Primary receipt observation times are distinct from public availability. The exports are retrospective. The original import time of the combined historical series is unknown. These are public-as-known reconstructions and cannot represent what an earlier installation actually held.

| Decision and target session | Annual close | Filed | Usable | Q1 end | Q1 usable | Original years |
|---|---|---|---|---|---|---|
| 2025-12-19 | 2025-06-30 | 2025-07-30 | 2025-07-31 | 2025-09-30 | 2025-10-30 | FY21–25 |
| 2026-12-18 | 2026-06-30 | 2026-07-29 | 2026-07-30 | 2026-09-30 | 2026-10-29 | FY21–26 |

[First annual filing](https://www.sec.gov/Archives/edgar/data/789019/000095017025100235/msft-20250630.htm) · [Second annual index](https://www.sec.gov/Archives/edgar/data/789019/000119312526323660/0001193125-26-323660-index.htm). Earlier original filing acceptances are outside the available recent block. No subsequent comparative substitutes for an absent original. The earlier five original rows reproduce unchanged. Annual flows require matching full-year endpoints. Both accounting identities and current annual ledger overlap are checked. The fiscal forecast starts at June close. The Q1 observation and price are distinct later records.

## Why the frozen path falls

Use `valuation.operating_history.diagnose` on the private frozen intrinsic object for each date. It calls the legacy reproduction function before separating explicit and continuing earnings. The [control](reviews/10310c9/README.md) is historical only. Neither result sets a target.

The earlier experiment started with interim book, an 80-day stub and trailing income of USD 104.912 billion. After the stub, one year's modeled income of 109.107 billion plus the compensation credit, proceeds and direct movements less withholding and repurchase cost left 104.423 billion of economic earnings. Dividing by 7.4324 billion constant shares gives 14.05. This is owner economics under a specific award replacement assumption, distinct from reported basic and diluted EPS. Retaining 74.68% at an incremental 18.83% compounded that figure at about 14.06% to 23.78 in year five.

Year five closes at 121.1584 of book per share. At 10%, the next charge is 12.1158. Full payout holds this book fixed. Each year removes one fifth of year five's 13.4397 residual per share. Years six through ten therefore earn 22.87, 20.18, 17.49, 14.80 and 12.12. The first step also reflects the higher charge on year five's reinvestment. The implied advantage on **all** installed capital expires. The residual earnings identity does not require that loss. For the same explicit economics, expiry, five-year fade and flat persistence gave 92.64, 106.49 and 176.09.

The later control used a 79-day stub and adjusted annual and interim evidence. Year five earned 29.47. Fixed book of 159.74 implies a 15.97 hurdle charge, with separate financing runoff leaving 15.96 in year ten. Expiry, fade and persistence gave 117.17, 133.52 and 215.60. None resolves the open historical rights review. The new experiment should test the erosion of returns on incremental funds separately from any loss of the existing franchise.

## Evidence behind the challenge

During the three years ending at each cutoff's annual close, compound sales growth was 12.42% and 16.12% respectively. Net plant increased by 1.56 and 1.81 dollars per added dollar of annual revenue, compared with equity increases of 2.12 and 1.97. Acquisitions, working capital, leases and timing affect those ratios. Neither is a physical estimate of data-center productivity. Cash capex less reported depreciation absorbed about 40% and 65% of after-tax operating profit using the respective effective tax rate. Cash from operations less cash capex, dividends paid and total repurchase payments still left positive amounts before acquisitions, financing and other uses. No free cash flow entitlement follows.

The original annual MD&A reported cloud revenue growth of 23% and 27% with gross margins of 69% and 66%. These refer to the disclosed cloud measure. A lower cloud gross margin can coexist with a higher consolidated operating margin. Rising capital per incremental sale challenges an assumption of unchanged incremental profitability. The first vintage uses only its own cloud disclosure. The later investment gains and later comparative loss amounts cannot enter the earlier model.
