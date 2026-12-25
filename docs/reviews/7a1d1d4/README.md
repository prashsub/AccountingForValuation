# R11-09 independent review

**Acceptance withheld.** I reviewed `7a1d1d40be0ea9082c90698e36aee1a1875042b7` against `2da13d153518f3f180613e03971409c5906a44d8` as a separate local Codex reviewer. Keep R11 and issue #6 open for repair and independent re-review. This decision grants no financial, release or data permissions.

## Blocking finding

R11-03 requires identity and completeness checks before a document earns verified status. I reproduced two false positives in `valuation/ledger_intake.py` using fresh temporary stores, genuine discovery pages and matching filing indexes with a recording transport.

1. For a requested 8-K/A, return another issuer’s 10-K as the primary. The store retains the substituted bytes and labels the amendment verified. `validate_primary` checks the cover only for unamended annual and quarterly forms.
2. Request an annual report with `components=True`. Return the genuine primary HTML for every indexed schema and XML member as well. The manifest labels the entire set verified. An ending angle bracket cannot establish a complete, correctly identified component.

Validate each supported primary and component against its expected role and filing. Withhold verification where the match cannot be established. Test both substitutions, valid inputs, cache replay and recovery without replacing prior valid evidence. Repeat the affected gates and review the repaired SHA.

## Evidence reproduced

- I checked the private empty-store chronology, scoped grants, installed builds, request and response pairs, receipt hashes and comparison ancestry. The 31 distinct successful requests include a separate price capture after freeze. Five original statements and their indexes feed the same non-control assessment. The logs and timestamps are local evidence. I made no new acquisitions.
- I read the original inline facts, checked context, units and scaling, reconciled common equity and shares, and reversed the scoped comparative repair. I independently calculated earnings, capital charges, residuals, dated level values, funding and inverses. All three hurdles repriced within one cent. I checked the prior session, class, raw basis, split and detached payment. Tier B remains indicative because the single source cannot exclude exceptional pricing at row level.
- Offline copies reproduced the engine-disabled partial and complete reads, interrupted intake recovery, version rollback, price isolation, withdrawal and restoration, and matching HTML and JSON. Backfill and the later filing each used two recorded responses. Repeating required none. The initial assessment survived the later filing.
- The fixed 10 attempts covered five securities and five issuers. Matched coverage and economics held at eight reconciliations, seven estimates and three inversions. Refresh reused eight snapshots. I reproduced the recorded file activity. Earlier manual setup time remains unknown. The source-only batch had two financial records and went from zero estimates to one priced estimate after assistance. Repeat required no new decision.
- Source and isolated installed suites each passed 537 tests. Planner tests passed 25. I checked the wheel modules against source and reviewed the baseline and boundary logs. The archive rerun returned 62 passes, one warning and three inherited failures in `a3d1fcf` covering pagination and amendment spacing. These are separate from the new admission defect.
