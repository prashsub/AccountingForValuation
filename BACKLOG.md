# Implementation queue

Run `python tools/check_plan.py` from the root. This table is authoritative. Row order breaks ties. Only `auto` tasks with all dependencies `done` are eligible for the implementation agent. A single `active` auto task takes priority. Review and owner rows always require the named decision maker.

Use `todo`, `active`, `blocked` or `done`. Use a dash for no dependencies or no evidence. Separate dependency IDs with commas. For blocked or done rows link a specific [progress entry](docs/PROGRESS.md) or a commit with the required evidence. Keep each row on one line, without embedded vertical bars. Preserve IDs and existing decision rights.

[Independent review of a2b4d59](docs/reviews/a2b4d59/README.md) · Run the additional acceptance cases explicitly during this repair sprint.

<!-- plan:start -->
| ID | Requires | Mode | State | Outcome and proof | Evidence |
|---|---|---|---|---|---|
| M0-01 | - | auto | done | Persist ordered selection independently of deduplicated filing content. Test 3000 → 6000 → 3000 after reopen, unchanged retry, timestamp ties and migration from an old database. | [proof](docs/PROGRESS.md#m0-repair-review) |
| M0-02 | - | auto | done | Prevent older configured cutoffs advancing ordinary scan or refresh. Exercise mixed issuers, ticker and claim aliases, equal dates, explicit historical runs and current exports after rejection. | [proof](docs/PROGRESS.md#m0-repair-review) |
| M0-03 | - | auto | done | Bind decisions to versioned normalized evidence per security, claim and source. Reject changed shares under S2, preserve price moves and equivalent formatting, and test disappearing and returning sources. | [proof](docs/PROGRESS.md#m0-repair-review) |
| M0-04 | - | auto | done | Recover delayed amendment facts on the next refresh. Test a genuinely empty amendment, bounded retries, force refresh, earlier cutoff and five later facts using a stub transport. | [proof](docs/PROGRESS.md#m0-repair-review) |
| M0-05 | M0-01, M0-02, M0-03, M0-04 | auto | done | Carry the five archived checks into the maintained suite without duplicate collection. Verify old data, fault recovery, installed package, unchanged economics and the complete M0 gate. | [proof](docs/PROGRESS.md#m0-repair-review) |
| M0-06 | M0-05 | review | done | Independently rerun the repairs against the published SHA. Record unresolved findings or explicit clearance for the history design. | [proof](docs/PROGRESS.md#m0-repair-review) |
| M1-01 | M0-05 | auto | done | Define a versioned observation and provenance record. Convert the direct reader and one original fixture. Test distinct contexts, units, scales, unknowns and stable ordering. | [proof](docs/PROGRESS.md#m1-01-attempt-1) |
| M1-02 | M1-01 | auto | done | Select eligible versions before deduplication. Prove public cutoff, local knowledge and frozen replay diverge correctly for a correction that arrived late. | [proof](docs/PROGRESS.md#m1-02-attempt-1) |
| M1-03 | M1-01 | auto | done | Reconcile consolidated common equity and share bases. Cover preferred, minority interests, prior-year zero, split, buyback and missing claim proof with explicit reasons. | [proof](docs/PROGRESS.md#m1-03-attempt-1) |
| M1-04 | M1-02, M1-03 | auto | done | Deliver an opt-in normalized snapshot. Test Q1, Q2 and Q3 YTD flows, 52/53-week years and incompatible comparatives. Preserve the current study gate until reviewed. | [proof](docs/PROGRESS.md#m1-04-attempt-1) |
| M1-06 | M1-04 | auto | todo | [Review](docs/reviews/a2b4d59/README.md) · Make exact claims and roll-forwards independent of caller Decimal precision. Test the one-dollar imbalance, scales, share math and caller context preservation. | - |
| M1-07 | M1-02 | auto | todo | Use one conservative effective availability date for filtering and ordering. Cover provider same-day timestamps, UTC rollover, embargo, real ties, local and frozen selection. | - |
| M1-05 | M1-04, M0-06, M1-06, M1-07 | review | todo | Trace source to normalized claim on two dates and review calendar, classification and availability assumptions before accepting defaults. | - |
| M2-01 | M1-04 | auto | done | Adapt synthetic and historical judgments to typed events. Test supersession, reversal, tax basis, mixed dollar and per-share adjustments and prevention of double counting. | [proof](docs/PROGRESS.md#m2-01-attempt-1) |
| M2-02 | M2-01 | auto | done | Read both stores through versioned manifests. Exercise an older schema, unsupported versions, tampering, strict replay, read-only inspection and migration rollback on copies. | [proof](docs/PROGRESS.md#m2-02-attempt-1) |
| M2-03 | M2-02 | auto | done | Demonstrate two filings and an amendment with a reversible decision. Publish a synthetic fixture and tests for quote, evidence, shares, assumptions, time and unexplained differences. | [proof](docs/PROGRESS.md#m2-03-attempt-1) |
| M2-05 | M2-03 | auto | todo | [Review](docs/reviews/a2b4d59/README.md) · Prevent E1 decisions from changing E2 in the two-date example. Exercise equal earnings, different earnings, reversal and attribution. | - |
| M2-04 | M1-05, M2-03, M2-05 | review | todo | Independently reconstruct the two-date comparison. Check no future data, no false attribution and no silent change to previous reports. | - |
| M3-01 | M1-02 | auto | done | Define offline provider conformance cases. Compare direct SEC mapping with a fixture adapter on segments, extensions, units, amendments and deliberate abstentions. | [proof](docs/PROGRESS.md#m3-01-attempt-1) |
| M3-04 | M3-01 | auto | todo | Build an offline pair-checking harness from the [SEC trial plan](docs/reviews/a2b4d59/provider-trial.md). Test with original synthetic controls. Resume M3-02 only with permitted complete original and amended bundles. | - |
| M3-02 | M3-01, M3-04 | auto | blocked | Evaluate an isolated optional EdgarTools reader using permitted inputs. Compare real contexts and eligibility, capture version, terms and discrepancies. Mark blocked if real evidence is unavailable. | [proof](docs/PROGRESS.md#m3-02-attempt-1) |
| M3-03 | M3-02 | review | todo | Decide whether to adopt, defer or propose an upstream fixture. Document evidence and rights. No upstream communication follows automatically. | - |
| M4-01 | M1-04 | auto | done | Extract a shared forecast and pure forward, inverse and policy interfaces. Preserve current CLI behavior and prove quote and threshold invalidation independently. | [proof](docs/PROGRESS.md#m4-01-attempt-1) |
| M4-02 | M4-01 | auto | done | Implement an opt-in independent cash-flow calculation on matched unlevered assumptions. Derive the terminal value separately and reconcile to residual earnings using an independent numerical fixture. | [proof](docs/PROGRESS.md#m4-02-attempt-1) |
| M4-03 | M4-02 | auto | done | Add an explicit enterprise-to-common bridge and one mismatch report. Test debt, cash, competing claims, dilution, taxes and an intentionally inconsistent tail. | [proof](docs/PROGRESS.md#m4-03-attempt-1) |
| M4-04 | M4-03, M2-04 | review | todo | Review method fidelity, discount and terminal conventions, claim alignment, forecast assumptions and unresolved evidence before accepting production classifications. | - |
| M5-01 | M2-03, M4-01 | auto | done | Run an offline incremental watchlist with a new filing, unchanged issuer, missing quote, revised fact, unsupported bank and provider failure. Verify idempotent retries and isolated per-issuer outcomes. | [proof](docs/PROGRESS.md#m5-01-attempt-1) |
| M5-02 | M5-01, M4-03 | auto | done | Produce traceable HTML and JSON comparisons across dates and methods. Verify thresholds, withheld reasons, matched identifiers, sensitivities and sorting of incomplete cases. | [proof](docs/PROGRESS.md#m5-02-attempt-1) |
| M5-04 | M5-01 | auto | todo | [Review](docs/reviews/a2b4d59/README.md) · Validate quote metadata types and isolate a malformed provider without aborting healthy issuers. Test both input orders. | - |
| M5-05 | M5-01 | auto | todo | Separate rejected inputs from accepted evidence bindings. Allow a first valid retry after zero shares and retain conflict protection after a valid observation, including missing quotes. | - |
| M5-03 | M5-02, M4-04, M3-03, M5-04, M5-05 | review | todo | Review an evidence-to-report example, unsupported cases and incremental reruns. Record actual coverage and readiness for periodic use. | - |
| M6-01 | M5-02 | auto | done | Prepare an optional serverless wheel bundle and offline parity harness with staged fixtures, parameterized paths and no live defaults. Test packaging, local entry point and repeatable run IDs. | [proof](docs/PROGRESS.md#m6-01-attempt-1) |
| M6-02 | M6-01, M5-03 | owner | todo | Authorize and verify a bounded Free Edition trial. Record bundle validation, dependency and access constraints, parity, usage and cleanup. Remain open without an actual run. | - |
| M7-01 | M0-05 | auto | done | Make the installed demo self-contained with public package resources. Test in an empty directory, verify fixture rights, inspect the wheel and preserve explicit input overrides. | [proof](docs/PROGRESS.md#m7-01-attempt-1) |
| M7-02 | M7-01, M3-01, M4-01 | auto | done | Write a small contributor example and extension guide. Test the sample adapter, document supported environments, licenses, reproducible failures and security reporting. | [proof](docs/PROGRESS.md#m7-02-attempt-1) |
| M7-03 | M7-02, M5-03 | auto | todo | Assemble a local release candidate checklist with exact SHA, evidence, privacy audit, compatibility results, limitations and reversibility. Exclude unverified cloud claims. | - |
| M7-04 | M7-03 | owner | todo | Decide release scope, repository visibility, merge and distribution terms explicitly. Preserve the existing license unless separately authorized and rights are established. | - |
<!-- plan:end -->

The first six rows reflect the [verified repairs](docs/PROGRESS.md#m0-repair-review) following the [independent review](docs/reviews/e38018f/AFV-Independent-Review.md). Reconcile any newer Windows work before editing. A live deployment is independent of local release readiness. A public fixture cannot substitute for a claimed real-filing trial.
