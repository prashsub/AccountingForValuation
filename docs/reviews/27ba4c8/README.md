# R12-09 independent review

**Accepted for R12.** I independently reviewed `27ba4c8888e745088721c42a29db6ebeb1a6b5d9` against `a3a17aa360ddb63dfbe9d29aff1f6532871c22db`. The final change after `201457b0499116f6c04f0295ae6e44aae590d1bc` is documentation only. I found no remaining material regression. This local Codex review grants no permission for acquisition, deployment, release or changes to financial defaults.

## Findings and verification

My pre-review of `f0aefe1` found that the earnings attribution omitted the trailing after-tax investee result and that selected event amendments could disappear from economic review. I reproduced both repairs at `201457b`. The versioned forecast separates pretax carry, tax, after-tax investee change and replacement. Its bridge closes while preserving the original accounts and benchmark economics. Selected amendments now withhold dependent results and preserve available evidence. The prior estimate remains readable.

I checked the private freeze against the original queue, exclusions, distinct issuers and dated attempts. I recounted automatic, assisted and matched outcomes and verified the dashboard against its JSON. Identity, reconciliation and valuation fell short of their targets. Fiscal selections alone do not establish claims or complete original packages. The bounded filing pass left gaps. Matched-input coverage was unchanged. Earlier manual effort remains unknown.

I verified the empty-store evidence, request sequence including the unresolved interrupted attempt, source hashes, rights, dated listing, claim, original statement contexts, equity and share movements. I reproduced the separate reconciliation, justified refusal, scoped profile transfer, changed-context rejection, reversal and later filing isolation. I independently rebuilt the signed tax pool, debt expense, replacement adjustment, earnings and dated level benchmark.

Both estimates preceded the direct historical acquisition. I matched the retained raw settlement row to the prior trading session, security, currency, split and distribution basis. I traced the same receipt to the original comparison and the explicit revised comparison. I recomputed premiums, residual growth, funding and finite duration. Every valid inverse repriced within one cent. Tier B remains indicative. A discretionary fallback cannot be excluded from the individual row.

Network-denied replay reproduced the revised estimate from original sources and matched the single and batch reports and embedded JSON. Revocation restored the unpriced result with unchanged financial and forecast IDs. Restoring access recovered the identical priced result. No new download was made. I checked the public changes and wheel for private material.

## Reproduction

I used an empty environment and the retained wheel, with tests and examples copied outside the source tree. I added the local filings parser after the clean suite. Paths below stand for private locations.

```text
python -m pip --python <fresh-python> install --no-compile --no-index --find-links <wheelhouse> "<wheel>[test]"
<fresh-python> -I -B -m pytest -q --import-mode=importlib -p no:cacheprovider tests
<fresh-python> -I -B -m pytest -q --import-mode=importlib -p no:cacheprovider <archive> -o python_files=acceptance_cases.py
python tools/check_plan.py
python tools/check_plan.py --next
```

On authorized private copies I ran the receipt and amendment checks, profile transfer and provider controls, source-only reconstruction, and both market verifiers. Use separate unused output directories for the replay commands. The original verifier uses the original installed build. The revised verifier uses the reviewed build.

```text
<fresh-python> -I -B check_resumed.py
<fresh-python> -I -B amendments.py
<fresh-python> -I -B prove2.py --quick
<fresh-python> -I -B refreeze.py <new-source-copy> --verify
<original-python> -I -B verify_market.py <new-original-replay>
<fresh-python> -I -B verify_market2.py <new-revised-replay>
```

The isolated suite passed. I checked the public gate logs for source, boundary, planner, historical controls and sensitivities. The archive rerun reproduced only the inherited pagination and amendment-spacing failures and warning in `a3d1fcf`. Existing R10 holds remain.
