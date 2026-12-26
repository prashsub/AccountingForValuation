# R14-02 independent review

**Accepted for the local feature freeze.** I independently reviewed `890c1fb53b557fc5d0775a19a09a21cbe92fa72a` on `codex/penman-v2`, including the changes since `7c9559f`. The [assisted operating-company workflow](../../SUPPORT.md) retains all five [investor questions](../../../VISION.md#v1-definition-of-done). I found no unresolved material blocker in that scope. This is conditional research. Purchase eligibility, release verification and owner approval remain separate.

## Evidence for each question

| Question | What I independently verified | Limit |
|---|---|---|
| What is a common share worth? | I rebuilt the price-free estimate from the stored statements and approved assumptions. I checked signed pooled tax, financing expense, after-tax income, share replacement and the bridge from reported income. Opening common equity plus capitalized residual earnings matched earnings divided by the hurdle. Dated per-share anchors matched after the time adjustment. | The one-year forecast and level continuation are explicit judgments. The result remains indicative. |
| What am I paying? | I matched the retained raw USD observation to its source, trading session, claim, split and distribution basis. I checked the signed difference from the dated anchor in dollars and as a fraction of price. | The session matches the cutoff. The later observation time stays visible. A single Tier B origin can involve discretionary pricing. |
| What growth is implied? | I solved for growth independently at each displayed hurdle, holding first-year residual earnings fixed. Substitution of each stored growth rate reproduced the raw close within one cent. | Perpetual growth applies to residual dollars after the first year. It does not measure sales growth. |
| Can the business sustain it? | I recomputed required retained investment, incremental return and funding gaps. I checked the value immediately before and after finite crossings, the ceiling for impossible paths and the search limit. I compared the requirements with reported margins, cash investment, funding and returns. The report shows contrary cash evidence. | Historical periods overlap. A parent equity ratio cannot establish the return on new operating projects or future persistence. |
| What changed? | I reopened the original without the later financial record, restored that record and linked the later filing. I traced signed, scaled facts and comparative periods, recomputed trailing flows, shares, equity movements and returns, and checked the matched operating variances. The opening review reproduced unchanged. | The later observations support reported changes. Missing claim evidence withholds the new estimate, price comparison, value attribution and unexplained remainder. No owner earnings error is inferred. |

## Support and omissions

The [support table](../../SUPPORT.md) defines the boundary. Retain reviewed US GAAP domestic common shares in USD, with assistance for claim reconciliation, loss history and policy selection. Changed financing or ownership requires renewed support. I reproduced refusals for regulatory capital, holding structures, depositary rights, unsupported accounting standards, currency differences and unverified class rights. Adding restrictions before a cache hit prevented reuse. Restoring eligibility recovered the original estimate. Specialist models and broader coverage remain outside V1.

I checked the [history contract](../../INVESTMENT-HISTORY.md) against the [financial separation rule](../../ADR-013.md). An amendment or broken mapping withheld the affected comparison. A missing paired close, changed split or incompatible entitlement prevented per-share attribution. Disjoint hurdles gave no matched valuation rows. Existing same-session sensitivities exercised nonzero earnings attribution in both directions. A distinct pair of eligible repriced forecasts remains unverified. The supported revisit answers the change question from comparable filings and explicitly withholds unsupported revisions. No paired repricing demonstration or coverage gain is claimed.

## Reproduction and risks

I matched the installed modules to the reviewed source and inspected the wheel and public changes for private material. On disposable copies with networking denied, I independently reran installed history verification, sensitivity controls and the tests below. I compared the reproduced HTML and JSON with the retained outputs and checked embedded data. Withdrawal of market rights removed the comparison without changing the estimate. Loss of filing access stopped replay. Restoration reproduced the same reports. Previously exported pages remain sensitive.

```text
python tools/check_plan.py
python -I -B -m pytest -q --import-mode=importlib -p no:cacheprovider tests
python -I -B -m pytest -q --import-mode=importlib -p no:cacheprovider reviews -o python_files=acceptance_cases.py
```

Use the reviewed installed environment and copies of the public tests, examples and review archive outside the checkout for the test commands. Private replay requires authorized originals. The application suite passed 601 tests. The archive returned 62 passes, three inherited failures and one warning. The [incorporated-accession pagination and amendment-spacing findings](../a3d1fcf/README.md) remain open. Do not rely on the affected helpers to clear ownership or amendment review. Identity, reconciliation and valuation coverage remain below target. Preserve R10 holds, M11-08, the sealed holdout, M13 freeze, M16 pause and all other independent, owner and issue gates.

**February 19, 2027 remains the calendar freeze regardless of task status.** Apply the [post-freeze rule](../../../ACCEPTANCE.md#r14-02-feature-freeze) only to blockers in financial correctness, evidence integrity, privacy, source rights, security, installation, reproducibility or completion of the agreed workflow. Document the failure, affected scope, smallest repair, regression proof and reviewer disposition for each. Defer enhancements to V1.x or later. This review authorizes no trial, acquisition, deployment or release.
